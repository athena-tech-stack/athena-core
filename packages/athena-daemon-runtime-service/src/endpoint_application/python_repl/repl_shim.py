"""Pure-stdlib persistent CPython REPL shim speaking NDJSON over stdio.

Embedded into the Rust daemon binary (`include_str!("repl_shim.py")`) so the
wire protocol never drifts from repository SDK versions. Cells execute with
top-level `await` in one persistent `__main__` namespace on a single asyncio
event loop.
"""

from __future__ import annotations

import ast
import asyncio
import codecs
import contextlib
import contextvars
import io
import json
import linecache
import os
import signal
import sys
import threading
import time
import traceback
import types
import uuid
from typing import Any

PROTOCOL_VERSION = 1
_STREAM_FRAME_TEXT_CAP = 64 * 1024
_RESULT_TEXT_CAP = 256 * 1024
_DISPLAY_PAYLOAD_BYTES = 16 * 1024 * 1024

_protocol_fd: int = -1
_stdin_fd: int = -1
_write_lock = threading.Lock()
_loop: asyncio.AbstractEventLoop | None = None
_main_thread_ident: int = threading.get_ident()

_current_cell: contextvars.ContextVar[str | None] = contextvars.ContextVar(
    "_athena_repl_cell", default=None
)

_interrupt_lock = threading.Lock()
_active: dict[str, Any] = {"task": None, "rid": None, "interrupted": False}
_pending_interrupts: dict[str, Any] = {"ids": set(), "any": False}
_cell_counter = 0
_client: Any = None
_receipt_scope: Any = None

_stdout_fence_event: threading.Event | None = None
_stderr_fence_event: threading.Event | None = None
_stdout_fence_token: bytes = b""
_stderr_fence_token: bytes = b""
_fence_lock = threading.Lock()


def _send(event: dict[str, Any]) -> None:
    """Write one atomic NDJSON frame to the private protocol fd."""
    data = (json.dumps(event, separators=(",", ":"), ensure_ascii=False) + "\n").encode(
        "utf-8", errors="replace"
    )
    with _write_lock:
        view = memoryview(data)
        while view:
            written = os.write(_protocol_fd, view)
            if written <= 0:
                break
            view = view[written:]


def _truncate(text: str, cap: int) -> str:
    if len(text) <= cap:
        return text
    omitted = len(text) - cap
    return f"{text[:cap]}\n[... truncated {omitted} characters ...]"


class _TaggedStream(io.TextIOBase):
    """Intercepts Python-level sys.stdout/sys.stderr writes tagged by cell id."""

    def __init__(self, stream_name: str) -> None:
        self._stream_name = stream_name

    encoding = "utf-8"

    def writable(self) -> bool:
        return True

    def isatty(self) -> bool:
        return False

    def write(self, s: str) -> int:
        if not isinstance(s, str):
            raise TypeError(f"write() argument must be str, not {type(s).__name__}")
        if not s:
            return 0
        cell_id = _current_cell.get()
        for start in range(0, len(s), _STREAM_FRAME_TEXT_CAP):
            _send(
                {
                    "event": self._stream_name,
                    "id": cell_id,
                    "text": s[start : start + _STREAM_FRAME_TEXT_CAP],
                }
            )
        return len(s)

    def flush(self) -> None:
        return None


def _fd_pump(read_fd: int, stream_name: str) -> None:
    """Reads raw fd 1/2 pipe bytes (C extensions, subprocesses, os.write)."""
    global _stdout_fence_event, _stderr_fence_event
    global _stdout_fence_token, _stderr_fence_token

    decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")

    def forward(data: bytes, *, final: bool = False) -> None:
        text = decoder.decode(data, final=final)
        if text:
            _send({"event": stream_name, "id": None, "text": text})

    buf = b""
    while True:
        try:
            chunk = os.read(read_fd, 65536)
        except OSError:
            break
        if not chunk:
            break
        buf += chunk
        while True:
            with _fence_lock:
                token = _stdout_fence_token if stream_name == "stdout" else _stderr_fence_token
                ev = _stdout_fence_event if stream_name == "stdout" else _stderr_fence_event
            if token and token in buf:
                before, _, after = buf.partition(token)
                forward(before, final=True)
                decoder.reset()
                buf = after
                with _fence_lock:
                    if stream_name == "stdout":
                        _stdout_fence_token = b""
                        _stdout_fence_event = None
                    else:
                        _stderr_fence_token = b""
                        _stderr_fence_event = None
                if ev is not None:
                    ev.set()
                continue
            # Keep a small tail if a fence token is active so we don't split it across frames.
            if token and len(buf) < len(token):
                break
            emit_len = len(buf) - (len(token) - 1 if token else 0)
            if emit_len <= 0:
                break
            out = buf[:emit_len]
            buf = buf[emit_len:]
            forward(out)
            break
    forward(buf, final=True)
    with contextlib.suppress(OSError):
        os.close(read_fd)


def _drain_raw_fd(fd: int, stream_name: str) -> None:
    """Write a unique fence marker through the raw fd pipe and await the pump."""
    global _stdout_fence_event, _stderr_fence_event
    global _stdout_fence_token, _stderr_fence_token

    token = f"\x00__ATHENA_FENCE_{uuid.uuid4().hex}__\x00".encode("ascii")
    ev = threading.Event()
    with _fence_lock:
        if stream_name == "stdout":
            _stdout_fence_token = token
            _stdout_fence_event = ev
        else:
            _stderr_fence_token = token
            _stderr_fence_event = ev
    try:
        os.write(fd, token)
    except OSError:
        return
    ev.wait(timeout=2.0)


def _setup_fds() -> None:
    """Isolate protocol framing from user/C-extension stdio."""
    global _protocol_fd, _stdin_fd

    _protocol_fd = os.dup(1)
    os.set_inheritable(_protocol_fd, False)

    _stdin_fd = os.dup(0)
    os.set_inheritable(_stdin_fd, False)

    # Rebind fd 0 to /dev/null so user input() gets EOF instead of eating frames.
    devnull_fd = os.open(os.devnull, os.O_RDONLY)
    try:
        os.dup2(devnull_fd, 0)
    finally:
        os.close(devnull_fd)

    # Redirect raw fd 1 and fd 2 into pipes pumped as id=None stdout/stderr frames.
    for target_fd, name in ((1, "stdout"), (2, "stderr")):
        r_fd, w_fd = os.pipe()
        os.set_inheritable(r_fd, False)
        os.dup2(w_fd, target_fd)
        os.close(w_fd)
        t = threading.Thread(target=_fd_pump, args=(r_fd, name), daemon=True)
        t.start()

    sys.stdout = _TaggedStream("stdout")
    sys.stderr = _TaggedStream("stderr")


def emit(data: dict[str, Any]) -> None:
    """Emit a structured MIME-keyed display payload (reserved for charts/tables/images)."""
    if not isinstance(data, dict) or not data or not all(isinstance(k, str) for k in data):
        raise ValueError("emit(data) requires a non-empty dict keyed by MIME type strings")
    encoded = json.dumps(data, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    if len(encoded.encode("utf-8")) > _DISPLAY_PAYLOAD_BYTES:
        raise ValueError(f"display payload exceeds {_DISPLAY_PAYLOAD_BYTES} bytes")
    _send({"event": "display", "id": _current_cell.get(), "data": data})


def _compile_cell(code: str, filename: str) -> tuple[types.CodeType | None, types.CodeType | None]:
    """Compile cell source with top-level await, splitting a trailing expression."""
    tree = ast.parse(code, filename=filename, mode="exec")
    flags = ast.PyCF_ALLOW_TOP_LEVEL_AWAIT
    if not tree.body:
        return None, None
    last = tree.body[-1]
    if isinstance(last, ast.Expr):
        body_mod = ast.Module(body=tree.body[:-1], type_ignores=[])
        expr_assign = ast.Assign(
            targets=[ast.Name(id="__athena_repl_last__", ctx=ast.Store())],
            value=last.value,
        )
        ast.copy_location(expr_assign, last)
        ast.fix_missing_locations(expr_assign)
        expr_mod = ast.Module(body=[expr_assign], type_ignores=[])
        body_code = compile(body_mod, filename, "exec", flags=flags) if body_mod.body else None
        expr_code = compile(expr_mod, filename, "exec", flags=flags)
        return body_code, expr_code
    return compile(tree, filename, "exec", flags=flags), None


async def _run_compiled(code_obj: types.CodeType, ns: dict[str, Any]) -> None:
    val = eval(code_obj, ns, ns)
    if inspect_is_awaitable(val):
        await val


def inspect_is_awaitable(obj: Any) -> bool:
    return isinstance(obj, types.CoroutineType) or hasattr(obj, "__await__")


_SHIM_FILENAME = globals().get("__file__", "<string>")


def _format_user_traceback(exc: BaseException) -> list[str]:
    tb = exc.__traceback__
    # Strip internal repl_shim frames at the top of the traceback.
    while tb is not None and tb.tb_frame.f_code.co_filename == _SHIM_FILENAME:
        tb = tb.tb_next
    lines = traceback.format_exception(type(exc), exc, tb)
    return [_truncate(line, _RESULT_TEXT_CAP) for line in lines]


def _install_sigint_handler() -> None:
    if not hasattr(signal, "SIGINT"):
        return

    def _handle_sigint(_signum: int, _frame: Any) -> None:
        loop = _loop
        current = asyncio.current_task(loop) if loop is not None and loop.is_running() else None
        with _interrupt_lock:
            active_task = _active["task"]
            if active_task is None:
                return
            _active["interrupted"] = True
        if current is active_task:
            raise KeyboardInterrupt()
        if loop is not None:
            loop.call_soon_threadsafe(active_task.cancel)

    signal.signal(signal.SIGINT, _handle_sigint)


def _trigger_interrupt(target_id: str | None) -> None:
    with _interrupt_lock:
        active_task = _active["task"]
        active_rid = _active["rid"]
        if active_task is not None and (target_id is None or target_id == active_rid):
            _active["interrupted"] = True
        else:
            if target_id is None:
                _pending_interrupts["any"] = True
            else:
                _pending_interrupts["ids"].add(target_id)
            return
    if hasattr(signal, "pthread_kill"):
        try:
            signal.pthread_kill(_main_thread_ident, signal.SIGINT)
            return
        except OSError:
            pass
    if _loop is not None:
        _loop.call_soon_threadsafe(active_task.cancel)


async def _close_client() -> None:
    global _client
    client, _client = _client, None
    if client is not None:
        with contextlib.suppress(Exception):
            await client.aclose()


async def _handle_bootstrap(req: dict[str, Any], ns: dict[str, Any]) -> None:
    req_id = req["id"]
    global _client, _receipt_scope
    base_url = req["base_url"]
    lab_id = req["lab_id"]
    token = req["token"]
    try:
        await _close_client()
        from athena import AthenaClient
        from athena.session_resources import collect_cell_receipts

        _client = await AthenaClient.connect(
            api_key=token,
            base_url=base_url,
            lab_id=lab_id,
            _repl=True,
        )
        _receipt_scope = collect_cell_receipts
        ns["athena"] = _client
        ns["emit"] = emit
        _send({"event": "done", "id": req_id, "status": "ok"})
    except BaseException as exc:
        _send(
            {
                "event": "error",
                "id": req_id,
                "ename": type(exc).__name__,
                "evalue": _truncate(str(exc), _RESULT_TEXT_CAP),
                "traceback": _format_user_traceback(exc),
            }
        )
        _send({"event": "done", "id": req_id, "status": "error"})


async def _handle_update_token(req: dict[str, Any]) -> None:
    req_id = req["id"]
    token = req["token"]
    try:
        if _client is not None:
            _client.set_token(token)
    except Exception as exc:
        _send({"event": "done", "id": req_id, "status": "error", "error": str(exc)})
        return
    _send({"event": "done", "id": req_id, "status": "ok"})


async def _handle_execute(req: dict[str, Any], ns: dict[str, Any]) -> None:
    global _cell_counter
    req_id = req["id"]
    code = req.get("code", "")
    _cell_counter += 1
    filename = f"<cell-{_cell_counter}>"
    linecache.cache[filename] = (
        len(code),
        None,
        code.splitlines(keepends=True),
        filename,
    )

    observed: set[str] = set()
    token = _current_cell.set(req_id)
    status = "ok"
    try:
        body_code, expr_code = _compile_cell(code, filename)

        async def _cell_coro() -> None:
            with _receipt_scope(observed) if _receipt_scope else contextlib.nullcontext():
                await _execute_code()

        async def _execute_code() -> None:
            if body_code is not None:
                await _run_compiled(body_code, ns)
            if expr_code is not None:
                ns.pop("__athena_repl_last__", None)
                await _run_compiled(expr_code, ns)
                if "__athena_repl_last__" in ns:
                    val = ns.pop("__athena_repl_last__")
                    if val is not None:
                        ns["_"] = val
                        _send(
                            {
                                "event": "result",
                                "id": req_id,
                                "text": _truncate(repr(val), _RESULT_TEXT_CAP),
                            }
                        )

        async def run_cell() -> BaseException | None:
            # asyncio re-raises these out of Task.step even if the parent awaits it.
            try:
                await _cell_coro()
            except (KeyboardInterrupt, SystemExit) as exc:
                return exc
            return None

        task = asyncio.create_task(run_cell())
        with _interrupt_lock:
            _active["task"] = task
            _active["rid"] = req_id
            _active["interrupted"] = False
            parked = _pending_interrupts["any"] or (req_id in _pending_interrupts["ids"])
            _pending_interrupts["any"] = False
            _pending_interrupts["ids"].discard(req_id)
        if parked:
            _trigger_interrupt(req_id)

        try:
            failure = await task
            if failure is not None:
                raise failure
        except asyncio.CancelledError:
            with _interrupt_lock:
                was_interrupted = _active["interrupted"]
            if was_interrupted:
                raise KeyboardInterrupt("Cell interrupted") from None
            raise
        finally:
            with _interrupt_lock:
                _active["task"] = None
                _active["rid"] = None
                _active["interrupted"] = False
    except BaseException as exc:
        status = "error"
        _send(
            {
                "event": "error",
                "id": req_id,
                "ename": type(exc).__name__,
                "evalue": _truncate(str(exc), _RESULT_TEXT_CAP),
                "traceback": _format_user_traceback(exc),
            }
        )
    finally:
        _drain_raw_fd(1, "stdout")
        _drain_raw_fd(2, "stderr")
        _current_cell.reset(token)
        _send(
            {
                "event": "done",
                "id": req_id,
                "status": status,
                "waited_receipt_ids": sorted(observed) if status == "ok" else [],
            }
        )


async def _serve(queue: asyncio.Queue[dict[str, Any] | None]) -> None:
    module = types.ModuleType("__main__")
    sys.modules["__main__"] = module
    ns = vars(module)
    ns.update(__builtins__=__builtins__, asyncio=asyncio, emit=emit)
    while True:
        req = await queue.get()
        if req is None:
            await _close_client()
            break
        req_type = req.get("type")
        if req_type == "execute":
            await _handle_execute(req, ns)
        elif req_type == "bootstrap":
            await _handle_bootstrap(req, ns)
        elif req_type == "update_token":
            await _handle_update_token(req)
        elif req_type == "shutdown":
            await _close_client()
            if req.get("id") is not None:
                _send({"event": "done", "id": req["id"], "status": "ok"})
            break
        else:
            _send(
                {
                    "event": "error",
                    "id": req.get("id"),
                    "ename": "ProtocolError",
                    "evalue": f"Unknown request type: {req_type!r}",
                    "traceback": [],
                }
            )
            if req.get("id") is not None:
                _send({"event": "done", "id": req["id"], "status": "error"})


def _reap_after_parent_eof() -> None:
    """Terminate an orphaned kernel (and its process group) when stdin closes unexpectedly."""
    _trigger_interrupt(None)
    # Give an idle or cooperative kernel a short window to exit cleanly before forcing termination.
    time.sleep(0.25)
    if hasattr(os, "killpg") and hasattr(os, "getpgrp"):
        try:
            pid = os.getpid()
            if os.getpgrp() == pid:
                os.killpg(pid, signal.SIGKILL)
        except OSError:
            pass
    os._exit(1)


def _reader_thread(
    loop: asyncio.AbstractEventLoop,
    queue: asyncio.Queue[dict[str, Any] | None],
) -> None:
    shutdown_requested = False
    with os.fdopen(_stdin_fd, "rb", buffering=0) as raw:
        buf = b""
        while True:
            chunk = raw.read(65536)
            if not chunk:
                break
            buf += chunk
            while b"\n" in buf:
                line, _, buf = buf.partition(b"\n")
                line = line.strip()
                if not line:
                    continue
                try:
                    req = json.loads(line.decode("utf-8"))
                except Exception as exc:
                    _send(
                        {
                            "event": "error",
                            "id": None,
                            "ename": "ProtocolError",
                            "evalue": str(exc),
                            "traceback": [],
                        }
                    )
                    continue
                if not isinstance(req, dict):
                    _send(
                        {
                            "event": "error",
                            "id": None,
                            "ename": "ProtocolError",
                            "evalue": "Request must be a JSON object",
                            "traceback": [],
                        }
                    )
                    continue
                if req.get("type") == "interrupt":
                    _trigger_interrupt(req.get("id"))
                    continue
                if req.get("type") == "shutdown":
                    shutdown_requested = True
                loop.call_soon_threadsafe(queue.put_nowait, req)
    if shutdown_requested:
        loop.call_soon_threadsafe(queue.put_nowait, None)
    else:
        _reap_after_parent_eof()


def main() -> int:
    global _loop, _main_thread_ident
    _main_thread_ident = threading.get_ident()
    _setup_fds()
    _install_sigint_handler()

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    _loop = loop
    queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    reader = threading.Thread(target=_reader_thread, args=(loop, queue), daemon=True)
    reader.start()

    _send(
        {
            "event": "ready",
            "protocol": PROTOCOL_VERSION,
            "python": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
        }
    )

    try:
        loop.run_until_complete(_serve(queue))
    finally:
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        for t in pending:
            t.cancel()
        if pending:
            loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        loop.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
