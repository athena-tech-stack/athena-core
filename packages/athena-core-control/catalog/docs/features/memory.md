# Memory

Persistent lab notes, revision history, and reference graphs linking experimental findings directly to runs and artifacts.

## Shared Lab Notes

Lab notes live at the lab level so humans and agents share one durable research log across sessions and runs. Use notes to record substantive findings, design decisions, failure analyses, and open questions—skip routine bookkeeping or raw tool logs.

- Agents read, write, and query notes through `athena_note` (`list`, `get`, `save`, `delete`, `history`, `namespaces`) and the HTTP API under `/api/v1/labs/{lab_id}/notes/*`.
- Every save records a new revision, so you can inspect prior versions through note history without losing earlier conclusions.

## Memory Namespaces

Each Note belongs to one namespace (1–100 characters). Note links stay within that namespace, including `default`.

- Use `athena_note(action="namespaces")` to discover accessible namespaces. Filter list and graph requests with `namespaces`, an array of exact names. An omitted or empty filter searches all accessible namespaces.
- Save with `namespace`. Omission preserves the namespace on edit. New Notes default to `default` for humans and unrestricted Agents, or the sole granted namespace for a scoped Agent. Agents with several grants must choose one. Null and blank names are invalid.
- Grant Agents access through `memory_namespaces`. Children inherit omitted grants within the parent's authority. An empty grant disables memory.

A shared namespace lets reviewers build on the same findings. Separate namespaces can keep independent experiments from influencing each other. An Agent comparing both experiments can be scoped to both namespaces.

## Reference Graph

Notes link directly to the runs, artifacts, and other notes they cite. Querying the note graph in the UI or via `POST /api/v1/labs/{lab_id}/notes/graph` lets humans trace why a decision was made and jump straight back to the producing run or artifact (agents navigate links via `athena_note` `list`/`get`).

> **Directive:** Summarize what changed between the baseline and candidate runs in a lab note, linking the evaluation artifacts and noting the remaining failure cases.

## Controlling Agent Memory Access

Each user can toggle whether their agents are allowed to read and write lab memory for a lab via the Notes panel toggle or `PUT /api/v1/labs/{lab_id}/notes/memory-access` (per user, per lab; requires `ManageNotes`):

```json
{"memory_access_disabled": true}
```

Disabling agent memory access keeps existing notes intact for human review while preventing agents from reading or mutating lab notes.
