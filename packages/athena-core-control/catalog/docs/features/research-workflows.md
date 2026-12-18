# Research Workflows

In Athena, a **meta-workflow** is a workflow that gives an Agent work to do during a Run. A block creates or selects an Agent in a Session, sends it a task, and uses the result to decide what happens next. The workflow sets the rules for evaluating the Agent's work.

For example, launching three packing algorithms in parallel and comparing their scores is Run orchestration. To turn that experiment into a meta-workflow, have an Agent revise the packing algorithm, evaluate its revision, and send the score back to the Agent for another attempt. An Agent that only launches the experiment from chat is outside that loop.

## An MRI study

A new cohort of brain MRI scans arrives. The lab needs a segmentation model that works on patients the model has never seen. One Athena workflow can run that study for every cohort, with agents writing the workflows that depend on the incoming data.

## Change the research plan in code

In the video, one agent prepares the data and ten agents each test one training idea. You set the team size and the number of trials per idea in Python.

- **Run five data-engineering agents in parallel.** In `prepare_dataset`, start one agent per site. Each writes an importer for its site's scans on a separate branch. Wait for all five imports, combine the datasets, and check that each patient appears in only one split.
- **Give the strongest ideas two more rounds.** In `develop_model`, keep the three branches with the lowest validation error. Each round, give the agents their last validation results, run their revised training workflows, and score the new models on the same validation set. Combine the best revision from each branch. The combined model still needs less than 2% validation error to reach blind review.

For established ways to choose what to try next, including hill climbing and OpenEvolve, see [Evolutionary Workflows](/docs/features/evolutionary).
