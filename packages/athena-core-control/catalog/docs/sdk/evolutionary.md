# Agents and Runs

Use the Python client to launch a workflow, direct an agent in a Session, and read a Run's outputs. Inside a block, the runtime supplies the client as `ctx.athena`. Scripts and notebooks can use `AthenaClient.connect()`.

## Launch a published workflow

Set `ATHENA_API_KEY` to a Lab API key for the study. In this example, `study_session_id` identifies an existing Session whose first attached repository contains the study workflow.

```python
from athena import AthenaClient

async with await AthenaClient.connect() as client:
    session = await client.sessions.get(study_session_id)
    study = session.repos[0].workflow("segmentation.py:segmentation_rd")
    run = await study.run(raw_s3="s3://mri/cohort-08/", cohort_name="cohort-08")
    report = await run.output("report")
```

`.run()` launches an independent Run from the attachment's published revision. Awaiting a named output waits for success and loads its value. Inside a block, calling a workflow directly adds a child to the current Run. [Block and workflow outputs](/docs/sdk#waiting-and-forwarding-outputs)

## Ask an agent to change the next run

In the same client context, create an agent on the study Session using a model key available in your lab. `agent.send()` returns a receipt. Wait for the turn to complete before launching the published workflow again.

```python
from athena import AgentTurnStatus

agent = await session.agents.create(model_key=model_key)
receipt = await agent.send("Add a boundary-loss candidate. Commit and publish.")
if (await receipt.wait()).status == AgentTurnStatus.COMPLETED:
    rerun = await study.run(raw_s3="s3://mri/cohort-08/", cohort_name="cohort-08")
```

The new Run records the revision it used. The earlier Run retains its original revision. [Run provenance](/docs/features/provenance)

## Evolutionary search

A research workflow can repeat the selection step across generations. Agents edit candidate branches, an evaluator scores the published revisions, and your code chooses which branches seed the next round. Hill climbing keeps one incumbent. A population search can retain or combine several parents. Set a generation budget and archive finished Sessions before retiring their branches. [Evolutionary workflows](/docs/features/evolutionary)

## Reinforcement learning

A rollout can also produce training data for an external trainer. Register a lab inference connection for the sampler, create the agent with its `model_route_id`, and route its calls through a trajectory-specific capture URL. The rollout emits a reward with `await ctx.emit_metric("reward", score)`. After the Run succeeds, the trainer reads `await run.metric("reward")` and pairs it with the captured trajectory to update the model. [Python API reference](/docs/sdk/api)

Prime RL can launch a Run per task through a Verifiers harness. With Tinker, the training script gives each rollout its own capture URL and joins recorded tokens and log probabilities to the Run's reward. [Verifiers harness setup](https://github.com/PrimeIntellect-ai/verifiers/blob/ed70053b6a7a4079d6976e03bdcd7d420356d594/docs/harnesses.md) · [Tinker capture proxy setup](https://github.com/thinking-machines-lab/tinker-cookbook/blob/8bf7dd6192a3f1fa64640a04ec54a7f6866bbd83/tinker_cookbook/capture/proxy/README.md)
