# Getting Started

Set up Athena in your project in under 5 minutes.

## Prerequisites

- An AthenaLabs account
- A git repository for your project

## 1. Install Athena

Install the Athena CLI, which starts compute endpoint processes for authoring and execution.

```bash
curl -fsSL https://buildathena.dev/releases/install.sh | bash
```

## 2. Connect Your Lab

Run `athena sync` from a git repo to authenticate, bind the workspace to a lab, and start an interactive compute endpoint process.

```bash
cd your-project
athena sync
```

### Advanced: multiple repos & machines

One `athena sync` process can serve several repos. More endpoints can join the lab; each appears once, with its process, Docker, or Kubernetes backends nested beneath it.

```bash
# One interactive endpoint, two repos, one personal compute pool
athena sync ~/training-repo ~/eval-repo \
  --pool default \
  --limit 2

# Another interactive endpoint joining the same lab
cd ~/metrics-repo
athena sync --lab my-lab --pool metrics --limit 1

# Headless Docker endpoint; the compute token determines lab and pool
athena runner start --compute-token "$ATHENA_COMPUTE_TOKEN" --backend docker=none --limit none
```

The connected lab keeps repositories and compute backends grouped by endpoint:

- `personal/default` serves `training-repo`, `eval-repo`, and a process backend.
- `personal/metrics` serves `metrics-repo` and a process backend.
- `lab/gpu` provides a Docker backend.

<!-- slot:setup-topology -->

## 3. Build Your Workflow

You can work with an agent of your choice to build workflows. For example:

> **Example request**
>
> Download the CelebA dataset, train a convolutional VAE for 100 epochs with a latent dim of 256, then evaluate reconstruction loss and FID on the test split.

The workflow connects three blocks:

```python
from athena import workflow

@workflow(name="TrainAndEvaluate")
def train_and_evaluate():
    data = download_data()
    trained = train_vae(data=data.output("data"))
    evaluated = evaluate(checkpoint=trained.output("checkpoint"))
    return {"report": evaluated.output("report")}
```

<!-- slot:setup-dag -->

Each node is defined by a Python block:

```python
from athena import BlockContext, BlockEnvironment, ConfigRef, ResourceSpec, block

@block(
    name="TrainVAE",
    outputs=["checkpoint", "samples"],
    config=ConfigRef(
        search_path="athenalabs/configs/train_vae",
        config_name="default",
    ),
    environment=BlockEnvironment(
        backends=["docker"],
        image="us-docker.pkg.dev/acme/athena/train-vae:sha",
        resources=ResourceSpec(cpu="4", memory="16Gi", gpu=1),
    ),
)
async def train_vae(ctx: BlockContext, data) -> dict:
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

## 4. Run Your Workflow

Workflows can be launched and managed from the web UI or by an agent.
