# Control Flow

Compose structural workflow nodes—parallel fan-out, conditional branching, and stateful loops—directly inside `@workflow` functions using `map_each`, `choose`, and `loop_until`.

Within a Run, `map_each` handles independent items, `choose` selects a branch, and `loop_until` carries state between iterations. A [separate Run](/docs/sdk/evolutionary) can be useful when work needs its own lifecycle or launch policy.

Every structural node compiles into the workflow's durable DAG and exposes its named outputs via `.output(name)`.

## Parallel Fan-Out (`map_each`)

Expand a sub-graph once per item in a collection. Each item runs as an independent branch in the DAG and collects named outputs into aligned lists.

```python
from athena import map_each, workflow

@workflow(name="HyperparamSweep")
def sweep(dataset: str, learning_rates: list[float]):
    trials = map_each(
        collection=learning_rates,
        body=lambda lr: {
            "score": train_and_eval(dataset=dataset, lr=lr).output("score"),
        },
        max_items=32,
        name="sweep",
    )
    best = select_best(scores=trials.output("score"))
    return {"best": best.output("best")}
```

- `body` takes exactly one item parameter (no `*args`/`**kwargs`) and returns a mapping of named outputs.
- `max_items` optionally caps the collection size; omit it for no item limit. Concurrent dispatch is governed separately by your compute pool and team concurrency policy.

## Conditional Branching (`choose`)

Compile an `if / else` branch into the workflow DAG. Both `then` and `else_` compile in builder mode and return the same set of named outputs.

```python
from athena import choose, workflow

@workflow(name="TrainOrSkip")
def train_or_skip(dataset: str, baseline_score: float):
    candidate = train(dataset=dataset)
    decision = choose(
        condition=candidate.output("score") > baseline_score,
        then=lambda: {"deployed": deploy(checkpoint=candidate.output("checkpoint")).output("status")},
        else_=lambda: {"deployed": skip_deploy(reason="below_baseline").output("status")},
        name="deploy_gate",
    )
    return {"deployed": decision.output("deployed")}
```

- `then` and `else_` are zero-argument callables that must return the exact same output key names.
- Only the selected branch executes at runtime; downstream nodes consume `decision.output(...)` uniformly.

## Stateful Loops (`loop_until`)

Run an iterative sub-graph that threads named state bindings across iterations until `continue_if` evaluates to false.

```python
from athena import loop_until, workflow

@workflow(name="IterativeRefine")
def iterative_refine(initial_checkpoint: str, target_score: float = 0.95):
    result = loop_until(
        state={"checkpoint": initial_checkpoint, "score": 0.0, "step": 0},
        body=lambda checkpoint, score, step: (
            (next_run := refine_step(checkpoint=checkpoint, step=step)),
            {
                "checkpoint": next_run.output("checkpoint"),
                "score": next_run.output("score"),
                "step": step + 1,
            },
        )[1],
        continue_if=lambda checkpoint, score, step: score < target_score,
        max_iterations=10,
        name="refine_loop",
    )
    return {
        "checkpoint": result.output("checkpoint"),
        "score": result.output("score"),
    }
```

- `state` declares the initial named bindings (at least one). Any state key omitted from `body`'s return mapping carries forward unchanged.
- `continue_if` receives the same named state bindings and returns a boolean expression.
- `max_iterations` optionally bounds the loop; if `continue_if` still requests another iteration after `max_iterations`, the loop node fails cleanly.

## Failure Tolerance (`.with_options`)

Chain `.with_options(...)` on block/sub-workflow calls or `map_each` nodes during workflow construction to tolerate partial or optional failures without failing the entire Run:

```python
from athena import map_each, workflow

@workflow(name="FaultTolerantSweep")
def fault_tolerant_sweep(dataset: str, learning_rates: list[float]):
    # Allow individual trials to fail as long as at least 75% succeed
    trials = map_each(
        collection=learning_rates,
        body=lambda lr: {"score": train_and_eval(dataset=dataset, lr=lr).output("score")},
        name="sweep",
    ).with_options(min_success_ratio=0.75)

    # Optional diagnostic step: failure resolves its outputs to None instead of failing the Run
    report = generate_report(scores=trials.output("score")).with_options(allow_failure=True)

    return {"scores": trials.output("score"), "report": report.output("summary")}
```

- **Block or sub-workflow call:** `allow_failure=True` resolves a terminal failure's outputs to `None` so downstream nodes still run and the workflow can succeed.
- **`map_each` node:** `min_success_ratio` accepts a float in `[0.0, 1.0]` specifying the minimum fraction of items that must succeed. Setting `allow_failure=True` without `min_success_ratio` defaults `min_success_ratio` to `0.0`; `allow_failure=False` restores strict fail-fast semantics.

## Deferred Calls Inside Blocks

Inside an executing `@block`, you can also expand dynamic sub-graphs by returning an unawaited `child.output("x")` reference instead of awaiting the child call—Athena splices the deferred child call directly into the current Run's DAG.

## Human-in-the-Loop Pause and Resume

For runtime checkpoints that require human or Agent approval before continuing:
- Inside a `@block`, call `await ctx.pause(reason=..., input_schema=...)` (see [BlockContext](/docs/sdk/block-context#pause)) to suspend the Run mid-execution and receive a typed resolution payload directly back when resumed.
- At the DAG level, attach a `pause` or `hold` gate with an optional `input_schema` (see [Gates](/docs/features/gates)) to suspend execution reactively on status or metric events.
