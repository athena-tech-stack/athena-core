# Decorators

Define workflows and blocks with signature-declared inputs. Blocks also declare outputs, Hydra config references, and execution environment metadata.

## @workflow

The workflow function signature declares the workflow's public inputs in parameter order. Athena uses those names, annotations, and defaults for discovery and the run input form. The decorator accepts optional `name` and `description`; declare inputs only in the function signature.

```python
from athena import workflow

@workflow(name="TrainModel")
def train_model(data_folder: str, epochs: int = 100):
    trained = train(data_folder=data_folder, epochs=epochs)
    return {"checkpoint": trained.output("checkpoint")}
```

The returned mapping declares the workflow's outputs. Blocks called inside the workflow declare their own inputs through their signatures and outputs through `@block(outputs=[...])`.

Use `.output(name)` to select outputs from both block and workflow calls, including
structural nodes such as `map_each`, `choose`, and `loop_until`. The same selector
works inside executing blocks and on independent Run handles.

## @block

The `@block` decorator transforms a function into an Athena block. Discovery records the block metadata, resolves its Hydra `ConfigRef`, and passes the exact composed mapping through `ctx.config`. Dataflow inputs come from the Python signature after `ctx`, and returned keys match the declared outputs.

athenalabs/blocks/train_vae.py

```python
from athena import BlockContext, BlockEnvironment, ConfigRef, ResourceSpec, block

@block(
    name="TrainVAE",
    description="Train a VAE on image data",
    outputs=["checkpoint", "samples"],
    config=ConfigRef(
        search_path="athenalabs/configs/train_vae",
        config_name="default",
    ),
    environment=BlockEnvironment(
        backends=["process", "docker", "kubernetes"],
        executable=["uv", "run", "python"],
        image="us-docker.pkg.dev/acme/athena/train-vae:sha",
        resources=ResourceSpec(
            cpu="2", memory="8Gi", gpu=1,
            gpu_memory="16Gi", accelerator_class="nvidia-l4",
        ),
    ),
)
async def train_vae(ctx: BlockContext, data):
    epochs = int(ctx.config.get("epochs", 100))

    for epoch in range(epochs):
        loss = train_epoch(model, data)
        await ctx.emit_metric("loss", loss, step=epoch)
        await ctx.emit_progress(epoch + 1, epochs)

    return {
        "checkpoint": model.state_dict(),
        "samples": samples,
    }
```

## Parameters

`def @block(name, description, outputs, config, environment, secrets)`

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `name` | `str` | Block name. Defaults to the function name. |
| `description` | `str` | Block description. Defaults to the function docstring. |
| `outputs` | `list[str]` | Declared output names; the returned mapping must match exactly. |
| `config` | `ConfigRef \| None` | Hydra reference whose exact composed mapping becomes `ctx.config`. |
| `environment` | `BlockEnvironment` | Allowed backends, executable prefix, image, resources, and env. |
| `secrets` | `list[str]` | Required secret names resolved at execution time. |

## ConfigRef

A ConfigRef points at one Hydra config tree. Athena composes it during discovery and stores the exact mapping in the compiled execution plan. The config name is relative to the search path; directory components in the name retain Hydra package semantics.

```python
from athena import ConfigRef

ConfigRef(
    search_path="athenalabs/configs/train_vae",
    config_name="default",
    overrides=["optimizer=adam"],
)
```

## Environment

Environment metadata declares where and how a block can run. Omitting `backends` defaults to `["process"]` (an explicit empty list is rejected), `executable` defaults to `["python"]`, and omitted `ImageSpec` fields default to `Dockerfile`, `.`, `linux/amd64`, and `context_digest`. The scheduler matches ready nodes to an eligible backend on a live endpoint in the requested compute pool.

```python
environment=BlockEnvironment(
    backends=["process", "docker", "kubernetes"],
    executable=["uv", "run", "python"],
    image="us-docker.pkg.dev/acme/athena/train:sha",
    resources=ResourceSpec(
        cpu="4", memory="16Gi", gpu=1,
        gpu_memory="16Gi", accelerator_class="nvidia-l4",
    ),
)
```

Docker and Kubernetes enforce `resources`; Process ignores them. Container backends run code from `ATHENA_WORKSPACE=/athena/workspace`.

## Inputs

Inputs come from the function signature after `ctx`. Athena discovery records those parameter names and the workflow compiler wires them to upstream outputs.

```python
@block(outputs=["score"])
async def evaluate(ctx, data, checkpoint):
    score = run_eval(data, checkpoint)
    return {"score": score}
```

## Outputs

Outputs are declared on the decorator, and Athena validates that the returned mapping matches them exactly.

```python
@block(outputs=["model", "metrics"])
async def train(ctx):
    return {
        "model": model.state_dict(),
        "metrics": {"loss": 0.01, "acc": 0.99},
    }
```
