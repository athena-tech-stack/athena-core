# Evolutionary Workflows

Explore candidate branches in parallel, evaluate exact published revisions, and preserve reproducible lineage across generations.

## Choose a search strategy

In hill climbing, each trial starts from the best branch so far. Keep the new revision if its score improves, then start the next trial from the winner.

OpenEvolve maintains several populations of candidate programs. Agents propose edits, an evaluator scores them, and promising programs periodically move between populations so other branches can build on them. [OpenEvolve implementation](https://github.com/algorithmicsuperintelligence/openevolve)

## Ownership & Lifecycle

Athena supplies durable resources and replay identity. Population scheduling, selection, merge, promotion, and cleanup remain controller logic.

- **Bounds & records:** Keep population size, generations, concurrency, and waits bounded. Record failed or blocked candidates alongside scores before selecting the next parent (`seed → branch candidates → edit + publish → evaluate → select survivors`).
- **Controller recovery:** Controllers can manage Runs and controller-created Agents across the lab, so a replacement controller can resume saved IDs; ordinary human Agent chats and attachment selections remain user-private.
- **Batch cleanup:** At completed batch boundaries, archive finished candidate Sessions (`await session.archive()`) and retire abandoned branches (`await repo.retire_branch(name=...)`) so managed worktrees don't accumulate on daemons. Keep the seed, winners, promoted branches, and active work.

Run proxy-based reinforcement-learning rollouts, pairing captured Agent trajectories with Athena rewards for training in your own framework.

[Use Agents and Runs from Python →](/docs/sdk/evolutionary)
