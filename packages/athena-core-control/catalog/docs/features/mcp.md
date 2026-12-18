# Sessions & MCP

Connect your coding agent (Claude Code, Codex, Cursor, or any MCP client) to Athena to inspect runs, edit synced repositories, manage workflows, or delegate long-running work to Athena's managed agents.

<!-- slot:mcp-flow -->

## Connect

Add a remote Streamable HTTP MCP server named `athenalabs`:

```text
https://buildathena.dev/mcp
```

- **Personal access:** Follow browser sign-in to authorize the client. Manage or revoke credentials under **Settings → MCP**.
- **Lab-scoped automation:** Issue a role-bound bearer token under **Lab Settings → MCP connections** targeting `/mcp/labs/{lab_id}`.
- **Self-hosted:** Append `/mcp` to your deployment's public control API URL.

## First Steps

Once connected, ask your coding agent to load Athena's skills and discover your workspace:

> **Prompt**
>
> Load `athena:external-documentation` and `athena:operating-guide` via `athena_skill`, then find my lab and active Session.

From there, your agent has two modes:

| Mode | Tools | Best for |
| --- | --- | --- |
| **Direct tools** | `athena_run_plan`, `athena_repo`, `athena_artifact`, `athena_python`, `exec_command`, `athena_inspector` | Immediate edits, Python SDK/analysis cells, run launches, log/metric queries, and repo ops — invokes **no Athena model**. |
| **Managed Agents** | `athena_agent_control`, `athena_agent_get` | Event-driven work that sleeps while runs execute, wakes on [Gates](/docs/features/gates), and scales across candidate branches. |

## Common Workflows

### Plan and launch runs

- **Immediate launch:** `athena_run_plan(action="prepare_and_start", ...)` checkpoints dirty edits, discovers, publishes, validates, and starts the Run in one step.
- **Staged / gated launch:** `athena_run_plan(action="create", ...)` keeps downstream Runs in `created` so a [gate control](/docs/features/gates) can start them automatically once prerequisites pass.
- **Cleanup:** `athena_run_control(action="kill", ...)` stops a running job; `action="delete"` removes a completed or failed Run once policies settle.

### Branches, sessions, and compute

- **Branch from any published commit:** `athena_repo(action="create_branch", ...)` creates a candidate branch from a Run's exact commit or published branch without touching origin until you publish.
- **Prepare before editing:** After `athena_session(action="create", ...)` or `athena_session_repo(action="add", ...)`, run `athena_session(action="prepare", ...)` so checkouts are ready on your authoring pool.
- **Abandon finished branches:** Archive the finished candidate Session (`athena_session(action="archive", ...)`), then call `athena_repo(action="retire_branch", ...)` to clean up managed worktrees safely.
- **Compute** — Inspect endpoints with `athena_compute` (`daemons` / `summary`) and manage pools with `athena_compute_pool`.

### Notes, lab roles, and samplers

- **Shared lab notes:** Use `athena_note` to record substantive findings, decisions, and open questions linked to runs and artifacts — skip routine bookkeeping or raw tool logs.
- **Custom lab roles (external MCP only):** Use `athena_lab_role` (`list`, `get`, `create`, `update`, `delete`) to inspect or manage custom Lab Roles through the same RBAC store and audit log as Lab Settings. On `/mcp/labs/{lab_id}`, `athena_lab_role` is advertised only to credentials granting `lab.roles.view` / `lab.roles.manage`. Mutations enforce strict subset attenuation (a caller can never grant actions outside its own effective role) and forbid a scoped credential from modifying or deleting its own bound custom role.
- **Experiment inference endpoints:** Register a custom sampler for a lab with `athena_model_connection(action="register", ...)` and retire it with `action="disable"`.
