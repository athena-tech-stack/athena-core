"""Unit tests for the daemon-embedded pure-stdlib CPython REPL shim."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SHIM_PATH = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "endpoint_application"
    / "python_repl"
    / "repl_shim.py"
)


class _ShimClient:
    def __init__(self) -> None:
        self.proc = subprocess.Popen(
            [sys.executable, "-u", str(SHIM_PATH)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )
        ready = self.read_event()
        assert ready["event"] == "ready"
        assert ready["protocol"] == 1

    def send(self, payload: dict[str, Any]) -> None:
        assert self.proc.stdin is not None
        self.proc.stdin.write(json.dumps(payload) + "\n")
        self.proc.stdin.flush()

    def read_event(self) -> dict[str, Any]:
        assert self.proc.stdout is not None
        line = self.proc.stdout.readline()
        assert line, "REPL shim closed stdout unexpectedly"
        return json.loads(line)

    def execute(self, req_id: str, code: str) -> list[dict[str, Any]]:
        self.send({"type": "execute", "id": req_id, "code": code})
        events: list[dict[str, Any]] = []
        while True:
            ev = self.read_event()
            events.append(ev)
            if ev.get("event") == "done" and ev.get("id") == req_id:
                return events

    def close(self) -> None:
        try:
            self.send({"type": "shutdown", "id": "shutdown"})
            self.proc.wait(timeout=5)
        finally:
            if self.proc.poll() is None:
                self.proc.kill()
                self.proc.wait(timeout=5)


def test_only_successful_bound_cells_report_waited_receipts() -> None:
    client = _ShimClient()
    try:
        setup = client.execute(
            "setup",
            "import athena as sdk\n"
            "from athena.session_resources import _cell_receipts\n"
            "async def connect(**kwargs): return object()\n"
            "sdk.AthenaClient.connect = connect",
        )
        assert setup[-1]["status"] == "ok"
        client.send(
            {
                "type": "bootstrap",
                "id": "bind",
                "token": "test",
                "lab_id": "lab",
                "base_url": "test",
            }
        )
        assert client.read_event()["status"] == "ok"
        waited = "_cell_receipts.get().add('receipt')"
        assert (
            client.execute("failed", waited + "\nraise ValueError()")[-1]["waited_receipt_ids"]
            == []
        )
        assert client.execute("next", "pass")[-1]["waited_receipt_ids"] == []
        result = client.execute("ok", waited + "\n" + waited)
        assert result[-1]["waited_receipt_ids"] == ["receipt"]
    finally:
        client.close()


def test_state_persistence_and_trailing_expression() -> None:
    client = _ShimClient()
    try:
        ev1 = client.execute("c1", "x = 21\nx * 2")
        assert any(e["event"] == "result" and e["text"] == "42" for e in ev1)
        assert ev1[-1]["status"] == "ok"

        ev2 = client.execute("c2", "print('sum:', x + _)\n_ + 1")
        stdout_c2 = "".join(e["text"] for e in ev2 if e["event"] == "stdout" and e["id"] == "c2")
        assert "sum: 63" in stdout_c2
        assert any(e["event"] == "result" and e["text"] == "43" for e in ev2)
        assert ev2[-1]["status"] == "ok"
    finally:
        client.close()


def test_top_level_await_and_emit_hook() -> None:
    client = _ShimClient()
    try:
        events = client.execute(
            "c1",
            "await asyncio.sleep(0.01)\nemit({'application/json': {'k': 1}})\n'done'",
        )
        assert any(
            e["event"] == "display"
            and e["id"] == "c1"
            and e["data"] == {"application/json": {"k": 1}}
            for e in events
        )
        assert any(e["event"] == "result" and e["text"] == "'done'" for e in events)
        assert events[-1]["status"] == "ok"
    finally:
        client.close()


def test_emit_limit_counts_utf8_bytes_per_payload() -> None:
    client = _ShimClient()
    try:
        limit = 16 * 1024 * 1024
        padding = limit - len('{"text/plain":"é"}'.encode())
        accepted = client.execute(
            "at-limit",
            f"text = 'é' + 'x' * {padding}\nemit({{'text/plain': text}})",
        )
        assert accepted[-1]["status"] == "ok"
        assert any(event["event"] == "display" for event in accepted)

        rejected = client.execute("over-limit", "emit({'text/plain': text + 'x'})")
        assert rejected[-1]["status"] == "error"
        assert not any(event["event"] == "display" for event in rejected)
        assert any(
            event["event"] == "error"
            and event["ename"] == "ValueError"
            and event["evalue"] == f"display payload exceeds {limit} bytes"
            for event in rejected
        )
    finally:
        client.close()


def test_raw_fd_writes_do_not_corrupt_protocol_framing() -> None:
    client = _ShimClient()
    try:
        events = client.execute(
            "c1",
            "import os\nos.write(1, b'raw-stdout\\n')\nos.write(2, b'raw-stderr\\n')\n'ok'",
        )
        assert any(
            e["event"] == "stdout" and e["id"] is None and "raw-stdout" in e["text"] for e in events
        )
        assert any(
            e["event"] == "stderr" and e["id"] is None and "raw-stderr" in e["text"] for e in events
        )
        assert any(e["event"] == "result" and e["text"] == "'ok'" for e in events)
        assert events[-1]["status"] == "ok"
    finally:
        client.close()


def test_interrupt_aborts_sync_and_async_cells_preserving_variables() -> None:
    client = _ShimClient()
    try:
        client.execute("setup", "kept = 'still-here'")

        # Interrupt a sync sleep loop
        client.send({"type": "execute", "id": "sync-hang", "code": "import time\ntime.sleep(30)"})
        time.sleep(0.15)
        client.send({"type": "interrupt", "id": "sync-hang"})
        sync_events: list[dict[str, Any]] = []
        while True:
            ev = client.read_event()
            sync_events.append(ev)
            if ev.get("event") == "done" and ev.get("id") == "sync-hang":
                break
        assert any(e["event"] == "error" and e["ename"] == "KeyboardInterrupt" for e in sync_events)
        assert sync_events[-1]["status"] == "error"

        # Interrupt an awaited coroutine
        client.send({"type": "execute", "id": "async-hang", "code": "await asyncio.sleep(30)"})
        time.sleep(0.15)
        client.send({"type": "interrupt", "id": "async-hang"})
        async_events: list[dict[str, Any]] = []
        while True:
            ev = client.read_event()
            async_events.append(ev)
            if ev.get("event") == "done" and ev.get("id") == "async-hang":
                break
        assert any(
            e["event"] == "error" and e["ename"] == "KeyboardInterrupt" for e in async_events
        )
        assert async_events[-1]["status"] == "error"

        # Variables must still be alive after both interrupts!
        check = client.execute("verify", "kept")
        assert any(e["event"] == "result" and e["text"] == "'still-here'" for e in check)
        assert check[-1]["status"] == "ok"
    finally:
        client.close()


def test_update_token_swaps_client_headers_in_place() -> None:
    client = _ShimClient()
    try:
        client.send(
            {
                "type": "bootstrap",
                "id": "setup",
                "base_url": "http://localhost:8000",
                "lab_id": "00000000-0000-0000-0000-000000000001",
                "token": "old",
            }
        )
        assert client.read_event() == {"event": "done", "id": "setup", "status": "ok"}
        setup = client.execute("save", "saved = athena\nkept = 42\nimport athena")
        assert setup[-1]["status"] == "ok"
        client.send({"type": "update_token", "id": "tok1", "token": "fresh-jwt"})
        assert client.read_event() == {"event": "done", "id": "tok1", "status": "ok"}
        check = client.execute(
            "check",
            "assert kept == 42 and saved is not athena\n"
            "assert saved._run_transport._metadata == saved._session_transport._metadata\n"
            "assert saved._run_transport._metadata == (('authorization', 'Bearer fresh-jwt'),)\n"
            "assert saved._http_client is None and saved.labs is None",
        )
        assert check[-1]["status"] == "ok", check
    finally:
        client.close()


def test_pickle_across_cells() -> None:
    client = _ShimClient()
    try:
        assert client.execute("class", "import pickle\nclass Sample: pass")[-1]["status"] == "ok"
        assert client.execute("dump", "data = pickle.dumps(Sample())")[-1]["status"] == "ok"
        assert (
            client.execute("load", "assert isinstance(pickle.loads(data), Sample)")[-1]["status"]
            == "ok"
        )
    finally:
        client.close()


def test_split_raw_utf8_and_incomplete_fence() -> None:
    client = _ShimClient()
    try:
        for fd, stream in [(1, "stdout"), (2, "stderr")]:
            events = client.execute(
                stream,
                f"import os, time\nos.write({fd}, b'\\xc3')\ntime.sleep(.05)\nos.write({fd}, b'\\xa9\\xc3')",
            )
            assert "".join(e["text"] for e in events if e["event"] == stream) == "é�"
    finally:
        client.close()


def test_stdin_eof_reaps_running_cell() -> None:
    client = _ShimClient()
    try:
        client.send({"type": "execute", "id": "hang", "code": "import time\ntime.sleep(30)"})
        time.sleep(0.1)
        assert client.proc.stdin is not None
        client.proc.stdin.close()
        client.proc.wait(timeout=3.0)
        assert client.proc.returncode is not None
    finally:
        if client.proc.poll() is None:
            client.proc.kill()
            client.proc.wait(timeout=3.0)


def test_stdin_eof_reaps_background_subprocess_when_idle() -> None:
    import contextlib
    import os
    import subprocess
    import sys

    proc = subprocess.Popen(
        [sys.executable, str(SHIM_PATH)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    child_pid: int | None = None
    try:
        assert proc.stdout is not None and proc.stdin is not None
        ready = json.loads(proc.stdout.readline().decode("utf-8"))
        assert ready["event"] == "ready"
        proc.stdin.write(
            (
                json.dumps(
                    {
                        "type": "execute",
                        "id": "spawn",
                        "code": "import subprocess, sys\np = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\np.pid",
                    }
                )
                + "\n"
            ).encode("utf-8")
        )
        proc.stdin.flush()
        while True:
            ev = json.loads(proc.stdout.readline().decode("utf-8"))
            if ev.get("event") == "result":
                child_pid = int(ev["text"])
            if ev.get("event") == "done" and ev.get("id") == "spawn":
                break
        assert child_pid is not None
        # Kernel is now idle; close stdin to simulate abrupt daemon crash.
        proc.stdin.close()
        proc.wait(timeout=3.0)
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            try:
                os.kill(child_pid, 0)
                time.sleep(0.05)
            except ProcessLookupError:
                break
        else:
            raise AssertionError(f"background subprocess {child_pid} survived stdin EOF")
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3.0)
        if child_pid is not None:
            with contextlib.suppress(ProcessLookupError):
                os.kill(child_pid, 9)
