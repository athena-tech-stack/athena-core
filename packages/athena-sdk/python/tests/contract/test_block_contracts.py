"""Contract tests for SDK blocks.

These tests verify that blocks comply with their runtime contracts per CLAUDE.md Section 8.3:
- Emit required events (metrics, progress)
- Register expected artifacts
- Return the expected output payloads
- Handle missing inputs gracefully
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from athena import BlockContext, block
from athena.decorators import block_target

if TYPE_CHECKING:
    from .conftest import ContractTestRecorder


# =============================================================================
# Sample blocks for contract testing
# =============================================================================


def _set_config(ctx: BlockContext, **config: Any) -> dict[str, Any]:
    ctx.config = config
    return config


@block(
    name="SampleTrainBlock",
    description="A sample training block for contract testing",
    outputs=["model", "samples"],
)
async def sample_train_block(ctx: BlockContext) -> dict[str, Any]:
    """Sample block that emits metrics and produces outputs."""
    epochs = int(ctx.config.get("epochs", 10))
    emit_metrics = bool(ctx.config.get("emit_metrics", True))

    # Emit progress
    await ctx.emit_progress(0, epochs, message="Starting training")

    # Simulate training epochs
    for epoch in range(epochs):
        if emit_metrics:
            await ctx.emit_metrics(
                {"loss": 1.0 / (epoch + 1), "accuracy": epoch * 0.1},
                step=epoch,
            )

        await ctx.emit_progress(epoch + 1, epochs)

    # Produce outputs as plain dicts (harness wraps in OutputHandle internally)
    model_data = {"weights": [1.0, 2.0, 3.0], "epoch": epochs}
    samples_data = [[0.1, 0.2], [0.3, 0.4]]

    return {
        "model": model_data,
        "samples": samples_data,
    }


@block(name="NoOpBlock", outputs=["done"])
async def noop_block(
    ctx: BlockContext,  # noqa: ARG001
) -> dict[str, Any]:
    """Block that does nothing - for testing minimal contract."""
    return {"done": True}


@block(name="FailingBlock", outputs=["result"])
async def failing_block(ctx: BlockContext) -> dict[str, Any]:
    """Block that fails mid-execution - for testing error handling."""
    fail_on_epoch = int(ctx.config.get("fail_on_epoch", 5))

    for epoch in range(10):
        await ctx.emit_metric("progress", float(epoch))
        if epoch == fail_on_epoch:
            raise RuntimeError(f"Simulated failure at epoch {epoch}")
    return {"result": True}


# =============================================================================
# Contract tests
# =============================================================================


class TestSampleTrainBlockContract:
    """Contract tests for SampleTrainBlock."""

    @pytest.mark.asyncio
    async def test_emits_required_metrics(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: block emits required metric events (loss, accuracy)."""
        config = _set_config(contract_context, epochs=3, emit_metrics=True)

        await block_target(sample_train_block)(contract_context)

        # Verify loss and accuracy metrics were emitted
        loss_metrics = contract_recorder.get_metrics("loss")
        accuracy_metrics = contract_recorder.get_metrics("accuracy")

        assert len(loss_metrics) == config["epochs"], (
            f"Expected {config['epochs']} loss metrics, got {len(loss_metrics)}"
        )
        assert len(accuracy_metrics) == config["epochs"], (
            f"Expected {config['epochs']} accuracy metrics, got {len(accuracy_metrics)}"
        )

    @pytest.mark.asyncio
    async def test_emits_progress_events(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: block emits progress events from 0 to epochs."""
        config = _set_config(contract_context, epochs=3, emit_metrics=False)

        await block_target(sample_train_block)(contract_context)

        # Should have epochs+1 progress events (0, 1, 2, 3 for 3 epochs)
        progress_events = [e for e in contract_recorder.events if e.event_type == "progress"]
        assert len(progress_events) == config["epochs"] + 1, (
            f"Expected {config['epochs'] + 1} progress events, got {len(progress_events)}"
        )

        # Verify first and last
        assert progress_events[0].payload["current"] == 0
        assert progress_events[-1].payload["current"] == config["epochs"]

    @pytest.mark.asyncio
    async def test_returns_expected_outputs(
        self,
        contract_context: BlockContext,
        contract_recorder: ContractTestRecorder,  # noqa: ARG002
    ) -> None:
        """Test: block returns the expected output keys."""
        _set_config(contract_context, epochs=1)

        result = await block_target(sample_train_block)(contract_context)

        expected_outputs = {"model", "samples"}
        assert set(result.keys()) == expected_outputs, (
            f"Expected outputs {expected_outputs}, got {set(result.keys())}"
        )

    @pytest.mark.asyncio
    async def test_outputs_have_data(
        self,
        contract_context: BlockContext,
        contract_recorder: ContractTestRecorder,  # noqa: ARG002
    ) -> None:
        """Test: block outputs contain actual data (non-None values)."""
        _set_config(contract_context, epochs=1)

        result = await block_target(sample_train_block)(contract_context)

        for name, value in result.items():
            assert value is not None, f"Output {name!r} is None"

    @pytest.mark.asyncio
    async def test_can_skip_metrics(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: block respects emit_metrics=False config."""
        _set_config(contract_context, epochs=3, emit_metrics=False)

        await block_target(sample_train_block)(contract_context)

        # Should have no loss/accuracy metrics
        loss_metrics = contract_recorder.get_metrics("loss")
        accuracy_metrics = contract_recorder.get_metrics("accuracy")

        assert len(loss_metrics) == 0, "Should not emit loss metrics when emit_metrics=False"
        assert len(accuracy_metrics) == 0, (
            "Should not emit accuracy metrics when emit_metrics=False"
        )


class TestNoOpBlockContract:
    """Contract tests for NoOpBlock (minimal contract)."""

    @pytest.mark.asyncio
    async def test_returns_expected_output(
        self,
        contract_context: BlockContext,
        contract_recorder: ContractTestRecorder,  # noqa: ARG002
    ) -> None:
        """Test: minimal block returns the expected output."""
        _set_config(contract_context)

        result = await block_target(noop_block)(contract_context)

        assert "done" in result
        assert result["done"] is True

    @pytest.mark.asyncio
    async def test_no_unexpected_events(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: minimal block emits no unexpected events."""
        _set_config(contract_context)

        await block_target(noop_block)(contract_context)

        # NoOp should emit no events
        assert len(contract_recorder.events) == 0, (
            f"NoOp block should emit no events, got {contract_recorder.events}"
        )


class TestFailingBlockContract:
    """Contract tests for error handling."""

    @pytest.mark.asyncio
    async def test_partial_metrics_on_failure(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: block emits metrics before failure."""
        _set_config(contract_context, fail_on_epoch=3)

        with pytest.raises(RuntimeError) as exc_info:
            await block_target(failing_block)(contract_context)

        assert "epoch 3" in str(exc_info.value)

        # Should have emitted metrics for epochs 0, 1, 2, 3 (up to and including failure)
        metric_events = [e for e in contract_recorder.events if e.event_type == "metric"]
        assert len(metric_events) == 4, (  # 0, 1, 2, 3
            f"Expected 4 metrics before failure, got {len(metric_events)}"
        )

    @pytest.mark.asyncio
    async def test_early_failure_emits_less(
        self, contract_context: BlockContext, contract_recorder: ContractTestRecorder
    ) -> None:
        """Test: block emits fewer metrics when failing earlier."""
        _set_config(contract_context, fail_on_epoch=0)

        with pytest.raises(RuntimeError):
            await block_target(failing_block)(contract_context)

        # Should have emitted only 1 metric (for epoch 0 before failure)
        metric_events = [e for e in contract_recorder.events if e.event_type == "metric"]
        assert len(metric_events) == 1, (
            f"Expected 1 metric before early failure, got {len(metric_events)}"
        )


class TestContractTestRecorder:
    """Tests for the ContractTestRecorder itself."""

    def test_record_event(self, contract_recorder: ContractTestRecorder) -> None:
        """Test recording events."""
        contract_recorder.record_event("metric", "loss", {"value": 0.5})

        assert len(contract_recorder.events) == 1
        assert contract_recorder.events[0].event_type == "metric"
        assert contract_recorder.events[0].event_name == "loss"
        assert contract_recorder.events[0].payload == {"value": 0.5}

    def test_assert_event_emitted_success(self, contract_recorder: ContractTestRecorder) -> None:
        """Test successful event assertion."""
        contract_recorder.record_event("metric", "loss", {"value": 0.5, "step": 1})

        event = contract_recorder.assert_event_emitted("metric", "loss", value=0.5)

        assert event.event_name == "loss"

    def test_assert_event_emitted_failure(self, contract_recorder: ContractTestRecorder) -> None:
        """Test failed event assertion."""
        contract_recorder.record_event("metric", "loss", {"value": 0.5})

        with pytest.raises(AssertionError) as exc_info:
            contract_recorder.assert_event_emitted("metric", "accuracy")

        assert "No event found" in str(exc_info.value)

    def test_assert_metric_emitted(self, contract_recorder: ContractTestRecorder) -> None:
        """Test metric-specific assertion."""
        contract_recorder.record_event("metric", "loss", {"value": 0.25})

        event = contract_recorder.assert_metric_emitted("loss", value=0.25)

        assert event.payload["value"] == 0.25

    def test_get_metrics_filters_correctly(self, contract_recorder: ContractTestRecorder) -> None:
        """Test filtering metrics by name."""
        contract_recorder.record_event("metric", "loss", {"value": 0.1})
        contract_recorder.record_event("metric", "loss", {"value": 0.2})
        contract_recorder.record_event("metric", "accuracy", {"value": 0.9})

        loss_metrics = contract_recorder.get_metrics("loss")

        assert len(loss_metrics) == 2
        assert all(e.event_name == "loss" for e in loss_metrics)
