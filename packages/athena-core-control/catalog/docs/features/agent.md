# Event-Driven Coding Agents

Athena's built-in session turns research directives into runnable workflows, tracks live run state, and verifies execution constraints before launching.

Sessions are shared within a lab; each member owns private Agents, runtime state, and an ordered attachment list.

## How Sync Connects Your Repository

Running `athena sync` enrolls each checked-out Git repository in a lab and makes its checked-out branch available as a live authoring context—the files, Git state, blocks, workflows, config, and inspectors a Session can inspect and edit.

- Each member selects one branch context through each of their attachments.
- Keep `athena sync` running while you author; use `--limit 0` when the machine should provide authoring without local Process execution.
- When ready to run elsewhere, commit and publish—Athena pins execution to that exact published commit while your synced checkout stays live for the next edit. See [Provenance](/docs/features/provenance).

## What It Sees

Each Agent works from its owner's ordered attachment selections, the selected workflow, live run state, and any node, run, artifact, gate, or inspector context attached from the UI.

| Attachment | Why it matters |
| --- | --- |
| **Node** | Targets an edit, retry, or review step at one point in the DAG. |
| **Run** | Carries status, failure context, commit pinning, and live output history. |
| **Artifact** | Narrows the task to one output, lineage chain, or inspector view. |
| **Gate / Inspector** | Lets the session change overlays without changing the structural workflow. |

## Governance and Scoping

Each Agent carries explicit, server-enforced controls:

- **Execution authority (`authority`):** Defaults to `Owner` (live-resolved from the owning user's Lab Role for humans) or a pinned built-in (`admin`, `editor`, `viewer`) or custom Lab Role (default for scoped API credentials and narrowed-launcher blocks; updated via `SetAgentRole`). Role assignment enforces strict subset attenuation—a caller can never grant actions outside its own effective role.
- **Approval mode (`approval_mode`):** `ask` (reads auto-allow; mutations and destructive calls confirm), `edits` (default; reads and mutations auto-allow; destructive calls confirm), or `skip` (all trusted valid calls auto-allow).
- **Memory namespaces (`memory_namespaces`):** An absent restriction allows all namespaces within the Agent's authority. An empty list disables memory. A non-empty list restricts reads and writes to those namespaces (updated via `SetAgentMemoryNamespaces`).
- **Role discovery vs. management:** In-session Agents cannot manage Lab Roles; they can inspect assignable roles via read-only `athena_assignable_roles` bounded by the intersection of the owner's live role and the Agent's pinned authority.
- **Controller Agent visibility:** Ordinary Agents remain owner-private; controller-created Agents additionally permit read-only lab observation by Run viewers and lab-scoped block-controller management.

> **Tip:** Shift+click the most specific node, artifact, gate, or inspector you can to attach it as context—targeted attachments produce smaller, safer edits than a broad “fix the workflow” directive.
