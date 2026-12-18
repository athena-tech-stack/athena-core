"""Tests for SDK block decorators."""

import pytest

from athena import (
    BlockContext,
    BlockEnvironment,
    ConfigRef,
    block,
)
from athena.decorators import block_target, get_block_spec
from athena.workflows import WorkflowCompileError


@block(
    name="TestBlock",
    description="A test block",
    outputs=["output"],
    config=ConfigRef(search_path="conf/blocks", config_name="train"),
)
async def sample_block_func(ctx: BlockContext, data: str) -> dict:  # noqa: ARG001
    """A test block function."""
    return {"output": data}


class TestBlockDecorator:
    def test_block_decorator_attaches_spec(self) -> None:
        spec = get_block_spec(sample_block_func)

        assert spec is not None
        assert spec.name == "TestBlock"
        assert spec.description == "A test block"
        assert not hasattr(sample_block_func, "__athena_config_class__")

    def test_block_decorator_infers_inputs(self) -> None:
        spec = get_block_spec(sample_block_func)

        assert spec is not None
        assert [item.name for item in spec.inputs] == ["data"]
        assert spec.inputs[0].source_type == "str"

    def test_block_decorator_captures_outputs(self) -> None:
        spec = get_block_spec(sample_block_func)

        assert spec is not None
        assert spec.outputs == ["output"]

    def test_block_decorator_captures_config_ref(self) -> None:
        spec = get_block_spec(sample_block_func)

        assert spec is not None
        assert spec.HasField("config_ref")
        assert spec.config_ref.search_path == "conf/blocks"
        assert spec.config_ref.config_name == "train"

    def test_decorated_function_requires_an_athena_context(self) -> None:
        from unittest.mock import MagicMock

        ctx = MagicMock(spec=BlockContext)
        with pytest.raises(WorkflowCompileError, match=r"\.run\(\)"):
            sample_block_func(ctx, "value")

    def test_block_decorator_with_defaults(self) -> None:
        @block(name="MinimalBlock")
        async def minimal_block(ctx: BlockContext) -> dict:  # noqa: ARG001
            return {}

        spec = get_block_spec(minimal_block)

        assert spec is not None
        assert spec.name == "MinimalBlock"
        assert spec.inputs == []
        assert spec.outputs == []
        assert not spec.HasField("config_ref")
        assert spec.secrets == []

    def test_block_decorator_captures_block_environment(self) -> None:
        @block(
            name="ConfiguredBlock",
            environment=BlockEnvironment(executable=["uv", "run", "python"]),
        )
        async def configured_block(ctx: BlockContext) -> dict:  # noqa: ARG001
            return {}

        spec = get_block_spec(configured_block)

        assert spec is not None
        assert spec.environment.executable == ["uv", "run", "python"]

    def test_block_decorator_rejects_raw_config_dict(self) -> None:
        with pytest.raises(TypeError, match="@block config must be a ConfigRef or None; got dict"):

            @block(
                name="JsonConfiguredBlock",
                config={"loader": "json", "search_path": "conf", "config_name": "blocks/train"},
            )
            async def json_configured_block(_ctx: BlockContext) -> dict:
                return {}

    def test_block_decorator_rejects_raw_environment_dict(self) -> None:
        with pytest.raises(
            TypeError,
            match="@block environment must be a BlockEnvironment or None; got dict",
        ):

            @block(name="DockerBlock", environment={"backends": ["docker"]})
            async def docker_block(_ctx: BlockContext) -> dict:
                return {}

    def test_block_decorator_with_secrets(self) -> None:
        @block(
            name="SecretBlock",
            secrets=["OPENAI_API_KEY", "AWS_ACCESS_KEY_ID"],
        )
        async def secret_block(ctx: BlockContext) -> dict:  # noqa: ARG001
            return {}

        spec = get_block_spec(secret_block)

        assert spec is not None
        assert spec.secrets == ["OPENAI_API_KEY", "AWS_ACCESS_KEY_ID"]

    def test_block_decorator_without_name(self) -> None:
        @block()
        async def auto_named_block(ctx: BlockContext) -> dict:  # noqa: ARG001
            """Auto-named block."""
            return {}

        spec = get_block_spec(auto_named_block)

        assert spec is not None
        assert spec.name == "auto_named_block"
        assert spec.description == "Auto-named block."

    def test_block_decorator_requires_ctx_first(self) -> None:
        with pytest.raises(TypeError, match="declare ctx as the first parameter"):

            @block(name="NoCtx")
            async def no_ctx(data: str) -> None:
                return None

    def test_block_decorator_rejects_defaulted_inputs(self) -> None:
        with pytest.raises(TypeError, match="cannot declare Python defaults"):

            @block(name="Defaulted")
            async def defaulted(ctx: BlockContext, data: str = "value") -> None:
                return None

    def test_block_decorator_rejects_varargs(self) -> None:
        with pytest.raises(TypeError, match="cannot declare \\*args or \\*\\*kwargs"):

            @block(name="VarArgs")
            async def varargs(ctx: BlockContext, *items: str) -> None:
                return None

    def test_sync_block_target_remains_callable_by_the_harness(self) -> None:
        from unittest.mock import MagicMock

        @block(name="SyncBlock", outputs=["result"])
        def sync_block(
            ctx: BlockContext,  # noqa: ARG001
            value: int,
        ) -> dict:
            return {"result": value + 1}

        spec = get_block_spec(sync_block)
        assert spec is not None
        assert spec.name == "SyncBlock"

        ctx = MagicMock(spec=BlockContext)
        result = block_target(sync_block)(ctx, 41)
        assert result == {"result": 42}

    @pytest.mark.asyncio
    async def test_async_block_target_remains_callable_by_the_harness(self) -> None:
        from unittest.mock import MagicMock

        @block(name="AsyncBlock", outputs=["result"])
        async def async_block(
            ctx: BlockContext,  # noqa: ARG001
            value: int,
        ) -> dict:
            return {"result": value}

        ctx = MagicMock(spec=BlockContext)
        result = await block_target(async_block)(ctx, 99)
        assert result == {"result": 99}
