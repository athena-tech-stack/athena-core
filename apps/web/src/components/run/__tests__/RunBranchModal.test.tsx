import { defaultExecutionPolicies } from '@/test/runPolicies'
import { beforeEach, describe, expect, it, vi } from "vitest";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";

import RunBranchModal from "../RunBranchModal";
import { repoBranchesQueryOptions } from "@/api/repoBranches";
import type { RunInspect } from "@/types";

const { mockRead } = vi.hoisted(() => ({
  mockRead: vi.fn(),
}));

vi.mock("@/api/client", () => ({
  api: {
    get: mockRead,
  },
  apiFailure: (error: { failure?: unknown }) => error?.failure,
}));

// Component tests mock the query boundary; repoBranches.test.ts covers RPC sources.
vi.mock('@/api/repoBranches', () => ({
  repoBranchesQueryOptions: (labId: string, canonicalRef: string) => ({
    queryKey: ['repo-branches', labId, canonicalRef],
    queryFn: async () => {
      const result = await mockRead(`branches:${canonicalRef}`)
      return {
        branches: result.branches,
        availability: [{ source: 'origin', error: null }],
      }
    },
  }),
}))

const RUN_LABEL: Record<RunInspect["status"], string> = {
  created: "Created",
  running: "Running",
  paused: "Paused",
  killing: "Killing",
  succeeded: "Succeeded",
  failed: "Failed",
  killed: "Killed",
};

const TEST_WORKFLOW_KEY = "workflows/train.py:run";

function buildRunLifecycle(
  status: RunInspect["status"],
): RunInspect["lifecycle"] {
  return {
    display_status: status,
    display_label: RUN_LABEL[status],
    display_tone:
      status === "running"
        ? "active"
        : status === "paused" || status === "killing"
          ? "attention"
          : status === "succeeded"
            ? "success"
            : status === "failed"
              ? "error"
              : "muted",
    capabilities: {
      can_start: status === "created",
      can_pause: status === "running",
      can_resume: status === "paused",
      can_kill: status === "running" || status === "paused",
    },
    blocked_reason: null,
  };
}

function buildWorkspace(repoUrl: string, repoId: string) {
  return {
    id: "workspace-1",
    lab_id: "lab-1",
    name: "Athena Repo",
    repo_url: repoUrl,
    repo_id: repoId,
    last_seen_at: "2026-03-20T00:00:00Z",
    last_commit_sha: "maincmt-1111",
    is_dirty: false,
    current_branch: "main",
    status: "connected" as const,
    connected_daemon_count: 1,
    connected_daemons: [],
    readiness: {
      has_active_host: true,
      status_label: "Connected",
    },
    created_at: "2026-03-20T00:00:00Z",
  };
}

function buildWorkspaceWithId(
  repoUrl: string,
  workspaceId: string,
  repoId: string,
) {
  return {
    ...buildWorkspace(repoUrl, repoId),
    id: workspaceId,
  };
}

function mockWorkspaceAndBranchApis(repoUrl: string, repoId: string) {
  mockRead.mockImplementation((path: string) => {
    if (path === "/v1/workspaces") {
      return Promise.resolve({
        workspaces: [buildWorkspace(repoUrl, repoId)],
        total: 1,
      });
    }
    if (path === `branches:${repoId}`) {
      return Promise.resolve({
        branches: [
          { name: "main", heads: [{ source: "published", commit_sha: "maincmt-1111" }] },
          { name: "release/2026", heads: [{ source: "published", commit_sha: "relcmt-2222" }] },
        ],
      });
    }
    throw new Error(`Unexpected api.get call for ${path}`);
  });
}

function buildRun(repoUrl: string): RunInspect {
  const graphNodes = [
    { block_key: "pipeline.prepare:prepare",
      id: "prepare",
      label: "Prepare",
      file_path: "pipeline.prepare",
      entrypoint: "prepare",
    },
    { block_key: "pipeline.train:train",
      id: "train",
      label: "Train",
      file_path: "pipeline.train",
      entrypoint: "train",
    },
    { block_key: "pipeline.eval:eval",
      id: "eval",
      label: "Evaluate",
      file_path: "pipeline.eval",
      entrypoint: "eval",
    },
  ];
  return {
    id: "run-1",
    lab_id: "lab-1",
    launch_source: {
      kind: "attachment",
      attachment_id: "attachment-1",
      workspace_id: "workspace-1",
      authoring_context_id: "context-1",
      repo_id: repoUrl,
      repo_url: repoUrl,
      branch_name: "feature/train",
      revision: {
        state: "published",
        commit_sha: "basecmt-1234",
      },
    },
    source_branch_seed_name: null,
    principal_user_id: "user-1",
    principal_display_name: null,
    name: "Training run",
    run_number: 1,
    execution_plan_id: "run-spec-1",
    workflow_key: TEST_WORKFLOW_KEY,
    execution_plan_payload: {
      input_values: {},
      root_code_ref: {
        repo_url: repoUrl,
        commit_sha: "basecmt-1234",
      },
      execution_policies: defaultExecutionPolicies,
      execution: {
        prepare: { block_key: "pipeline.prepare:prepare",
          role: "leaf",
          label: "Prepare",
          file_path: "pipeline.prepare",
          entrypoint: "prepare",
          code_ref: {
            repo_url: repoUrl,
            commit_sha: "basecmt-1234",
          },
          environment: {},
          config: {},
          secrets: [],
          policy: {},
        },
        train: { block_key: "pipeline.train:train",
          role: "leaf",
          label: "Train",
          file_path: "pipeline.train",
          entrypoint: "train",
          code_ref: {
            repo_url: repoUrl,
            commit_sha: "traincmt-5678",
          },
          environment: {},
          config: {},
          secrets: [],
          policy: {},
        },
        eval: { block_key: "pipeline.eval:eval",
          role: "leaf",
          label: "Evaluate",
          file_path: "pipeline.eval",
          entrypoint: "eval",
          code_ref: {
            repo_url: repoUrl,
            commit_sha: "basecmt-1234",
          },
          environment: {},
          config: {},
          secrets: [],
          policy: {},
        },
      },
    },
    node_count: graphNodes.length,
    graph: {
      nodes: graphNodes,
      edges: [],
    },
    placement: null,
    status: "created",
    is_terminal: false,
    started_at: null,
    completed_at: null,
    failure: null,
    created_at: "2026-03-20T00:00:00Z",
    attempts: [],
    execution_attempts: [],
    held_nodes: null,
    pause_gate: null,
    lifecycle: buildRunLifecycle("created"),
  };
}

function buildMultiRepoRun(): RunInspect {
  const run = buildRun("github.com/test/athena");
  return {
    ...run,
    execution_plan_payload: {
      ...run.execution_plan_payload,
      execution: {
        ...run.execution_plan_payload.execution,
        lint: { block_key: "pipeline.lint:lint",
          role: "leaf",
          label: "Lint",
          file_path: "pipeline.lint",
          entrypoint: "lint",
          code_ref: {
            repo_url: "github.com/test/lib",
            commit_sha: "libcmt-9999",
          },
          environment: {},
          config: {},
          secrets: [],
          policy: {},
        },
      },
    },
  };
}

function renderModal(run: RunInspect) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
      },
    },
  });

  const view = render(
    <QueryClientProvider client={queryClient}>
      <RunBranchModal open run={run} onClose={vi.fn()} />
    </QueryClientProvider>,
  );
  return { ...view, queryClient };
}

describe("RunBranchModal", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockWorkspaceAndBranchApis(
      "https://github.com/test/athena",
      "github.com/test/athena",
    );
    vi.spyOn(window, "open").mockImplementation(() => null);
  });

  it("groups node provenance by exact commit and opens a GitHub compare URL for the selected target branch", async () => {
    const user = userEvent.setup();
    renderModal(buildRun("github.com/test/athena"));

    expect(
      await screen.findByText("github.com/test/athena"),
    ).toBeInTheDocument();
    expect(mockRead.mock.calls).toContainEqual([
      "/v1/workspaces",
      { lab_id: "lab-1" },
    ]);
    await waitFor(() => {
      expect(mockRead.mock.calls).toContainEqual([
        "branches:github.com/test/athena",
      ]);
    });
    expect(screen.getByText("Prepare")).toBeInTheDocument();
    expect(screen.getByText("(prepare)")).toBeInTheDocument();
    expect(screen.getByText("Evaluate")).toBeInTheDocument();
    expect(screen.getByText("(eval)")).toBeInTheDocument();
    expect(screen.getByText("Train")).toBeInTheDocument();
    expect(screen.getByText("(train)")).toBeInTheDocument();
    expect(screen.queryByText(/^Exact commits$/i)).not.toBeInTheDocument();

    const targetBranchButton = await screen.findByRole("button", {
      name: "Target branch for github.com/test/athena",
    });
    await user.click(targetBranchButton);
    expect(screen.getByText("Choose target branch")).toBeInTheDocument();
    expect(screen.getByRole("option", { name: /main/i })).toHaveAttribute("aria-selected", "false");
    expect(screen.queryByRole("link", { name: /Create pull request/i })).not.toBeInTheDocument();
    expect(screen.queryByText(/Checked out/i)).not.toBeInTheDocument();
    expect(screen.queryByText(/^Current$/i)).not.toBeInTheDocument();
    await user.click(screen.getByRole("option", { name: /release\/2026/i }));

    await waitFor(() => {
      expect(
        screen.getByRole("button", {
          name: "Compare commit traincm against target commit relcmt-",
        }),
      ).toBeEnabled();
    });

    await user.click(
      screen.getByRole("button", {
        name: "Compare commit traincm against target commit relcmt-",
      }),
    );

    expect(window.open).toHaveBeenCalledWith(
      "https://github.com/test/athena/compare/relcmt-2222...traincmt-5678",
      "_blank",
      "noopener,noreferrer",
    );
  });

  it("defaults a created branch to its recorded seed instead of main", async () => {
    const run = buildRun("github.com/test/athena");
    run.source_branch_seed_name = "release/2026";
    renderModal(run);

    expect(
      await screen.findByRole("link", {
        name: "Create pull request from feature/train into release/2026",
      }),
    ).toHaveAttribute(
      "href",
      "https://github.com/test/athena/compare/release%2F2026...feature%2Ftrain?expand=1",
    );
  });

  it("requires an explicit target when the recorded seed is absent from the remote", async () => {
    const run = buildRun("github.com/test/athena");
    run.source_branch_seed_name = "release/deleted";
    renderModal(run);

    const picker = await screen.findByRole("button", {
      name: "Target branch for github.com/test/athena",
    });
    expect(picker).toHaveTextContent("Choose target branch");
    expect(screen.queryByRole("link", { name: /Create pull request/i })).not.toBeInTheDocument();
  });

  it("does not treat a dirty current workspace as persisted Run provenance", async () => {
    mockRead.mockImplementation((path: string) => {
      if (path === "/v1/workspaces") {
        return Promise.resolve({
          workspaces: [
            {
              ...buildWorkspace(
                "https://github.com/test/athena",
                "github.com/test/athena",
              ),
              is_dirty: true,
            },
          ],
          total: 1,
        });
      }
      if (path === "branches:github.com/test/athena") {
        return Promise.resolve({
          branches: [
            { name: "main", heads: [{ source: "published", commit_sha: "maincmt-1111" }] },
          ],
        });
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });

    renderModal(buildRun("github.com/test/athena"));

    expect(
      await screen.findByRole("button", {
        name: "Target branch for github.com/test/athena",
      }),
    ).toBeInTheDocument();
    expect(screen.queryByText(/^dirty$/i)).not.toBeInTheDocument();
    expect(
      screen.getByTestId("repo-indicator-github.com/test/athena"),
    ).not.toHaveClass("bg-warning");
  });

  it("keeps compare disabled for unsupported repo hosts", async () => {
    mockWorkspaceAndBranchApis(
      "https://gitlab.com/test/athena",
      "gitlab.com/test/athena",
    );
    const run = buildRun("gitlab.com/test/athena");
    run.source_branch_seed_name = "main";
    renderModal(run);

    const compareButton = await screen.findByRole("button", {
      name: "Compare commit basecmt against target commit maincmt",
    });

    await waitFor(() => {
      expect(compareButton).toBeDisabled();
    });
    expect(
      screen.getByText("External compare unavailable"),
    ).toBeInTheDocument();
  });

  it("disables comparison when a run node matches the selected target", async () => {
    const run = buildRun("github.com/test/athena");
    run.source_branch_seed_name = "main";
    const execution = run.execution_plan_payload.execution;
    Object.values(execution).forEach((node) => {
      node.code_ref.commit_sha = "maincmt-1111";
    });
    run.execution_plan_payload.root_code_ref.commit_sha = "maincmt-1111";

    renderModal(run);

    expect(
      await screen.findByRole("button", {
        name: "Compare commit maincmt against target commit maincmt",
      }),
    ).toBeDisabled();
    expect(screen.queryByText(/No code diff/i)).not.toBeInTheDocument();
  });

  it("does not guess a target from the last known workspace branch when disconnected", async () => {
    mockRead.mockImplementation((path: string) => {
      if (path === "/v1/workspaces") {
        return Promise.resolve({
          workspaces: [
            {
              ...buildWorkspace(
                "https://github.com/test/athena",
                "github.com/test/athena",
              ),
              status: "disconnected" as const,
              connected_daemon_count: 0,
              connected_daemons: [],
              readiness: {
                has_active_host: false,
                status_label: "Disconnected",
              },
            },
          ],
          total: 1,
        });
      }
      if (path === "branches:github.com/test/athena") {
        return Promise.reject({
          failure: {
            kind: "unavailable",
            code: "daemon_unavailable",
            message: "Workspace daemon is not connected",
            retryable: true,
            certainty: "known",
          },
        });
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });

    renderModal(buildRun("github.com/test/athena"));

    expect(await screen.findByText(
      "Branches could not be loaded.",
    )).toBeInTheDocument();
    expect(
      screen.queryByRole("button", { name: "Retry" }),
    ).toBeInTheDocument();
    expect(screen.queryByText("@ maincmt")).not.toBeInTheDocument();
    expect(
      screen.getByTestId("repo-indicator-github.com/test/athena"),
    ).toHaveClass("bg-fg-subtle");
    expect(screen.getByRole("button", {
      name: "Compare commit basecmt against target commit unknown",
    })).toBeDisabled();
  });

  it("stops using cached targets when the remote branch refresh fails", async () => {
    const run = buildRun("github.com/test/athena");
    run.source_branch_seed_name = "release/2026";
    const { queryClient } = renderModal(run);

    expect(await screen.findByRole("link", {
      name: "Create pull request from feature/train into release/2026",
    })).toBeInTheDocument();

    mockRead.mockImplementation((path: string) => {
      if (path === "branches:github.com/test/athena") {
        return Promise.reject({
          failure: {
            kind: "unavailable",
            code: "daemon_unavailable",
            message: "Workspace daemon is not connected",
            retryable: true,
            certainty: "known",
          },
        });
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });
    await queryClient.invalidateQueries({
      queryKey: repoBranchesQueryOptions("lab-1", "github.com/test/athena").queryKey,
    });

    expect(await screen.findByText(
      "Branches could not be loaded.",
    )).toBeInTheDocument();
    expect(screen.queryByRole("link", { name: /Create pull request/i })).not.toBeInTheDocument();
  });

  it("shows a stable retry for ordinary remote-branch read failures", async () => {
    const user = userEvent.setup();
    mockRead.mockImplementation((path: string) => {
      if (path === "/v1/workspaces") {
        return Promise.resolve({
          workspaces: [
            buildWorkspace(
              "https://github.com/test/athena",
              "github.com/test/athena",
            ),
          ],
          total: 1,
        });
      }
      if (path === "branches:github.com/test/athena") {
        return Promise.reject(new Error("raw upstream branch failure"));
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });

    renderModal(buildRun("github.com/test/athena"));

    expect(
      await screen.findByText("Branches could not be loaded."),
    ).toBeInTheDocument();
    expect(
      screen.queryByText("raw upstream branch failure"),
    ).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await waitFor(() => {
      expect(
        mockRead.mock.calls.filter(
          ([path]) => path === "branches:github.com/test/athena",
        ),
      ).toHaveLength(2);
    });
  });

  it("loads branch targets for secondary repos in multi-repo runs", async () => {
    const user = userEvent.setup();
    mockRead.mockImplementation((path: string) => {
      if (path === "/v1/workspaces") {
        return Promise.resolve({
          workspaces: [
            buildWorkspaceWithId(
              "https://github.com/test/athena",
              "workspace-1",
              "github.com/test/athena",
            ),
            buildWorkspaceWithId(
              "https://github.com/test/lib",
              "workspace-2",
              "github.com/test/lib",
            ),
          ],
          total: 2,
        });
      }
      if (path === "branches:github.com/test/athena") {
        return Promise.resolve({
          branches: [
            { name: "main", heads: [{ source: "published", commit_sha: "maincmt-1111" }] },
          ],
        });
      }
      if (path === "branches:github.com/test/lib") {
        return Promise.resolve({
          branches: [
            { name: "release/lib", heads: [{ source: "published", commit_sha: "libhead-2222" }] },
            { name: "main", heads: [{ source: "published", commit_sha: "libhead-1111" }] },
          ],
        });
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });

    renderModal(buildMultiRepoRun());

    const targetBranchButton = await screen.findByRole("button", {
      name: "Target branch for github.com/test/lib",
    });
    await user.click(targetBranchButton);
    await user.click(screen.getByRole("option", { name: /main.*libhead/i }));

    await waitFor(() => {
      expect(
        screen.getByRole("button", {
          name: "Compare commit libcmt- against target commit libhead",
        }),
      ).toBeEnabled();
    });
  });

  it("uses server-projected repo ids without collapsing a non-default port into a path", async () => {
    const portRepoId = "git.example.com:8443/team/repo";
    const pathRepoId = "git.example.com/8443/team/repo";
    const run = buildRun(portRepoId);
    run.execution_plan_payload.execution.path_repo = { block_key: "pipeline.path_repo:path-repo",
      role: "leaf",
      label: "Path repo",
      file_path: "pipeline.path_repo",
      entrypoint: "path-repo",
      code_ref: {
        repo_url: pathRepoId,
        commit_sha: "pathcmt-9999",
      },
      environment: {},
      config: {},
      secrets: [],
      policy: {},
    };

    mockRead.mockImplementation((path: string) => {
      if (path === "/v1/workspaces") {
        return Promise.resolve({
          workspaces: [
            buildWorkspaceWithId(
              "https://git.example.com:8443/team/repo.git",
              "workspace-port",
              portRepoId,
            ),
            buildWorkspaceWithId(
              "https://git.example.com/8443/team/repo.git",
              "workspace-path",
              pathRepoId,
            ),
          ],
          total: 2,
        });
      }
      if (path === `branches:${portRepoId}`) {
        return Promise.resolve({
          branches: [
            { name: "port-main", heads: [{ source: "published", commit_sha: "port-head" }] },
          ],
        });
      }
      if (path === `branches:${pathRepoId}`) {
        return Promise.resolve({
          branches: [
            { name: "path-main", heads: [{ source: "published", commit_sha: "path-head" }] },
          ],
        });
      }
      throw new Error(`Unexpected api.get call for ${path}`);
    });

    renderModal(run);

    expect(await screen.findByText(portRepoId)).toBeInTheDocument();
    expect(screen.getByText(pathRepoId)).toBeInTheDocument();
    await waitFor(() => {
      expect(mockRead.mock.calls).toContainEqual([
        `branches:${portRepoId}`,
      ]);
      expect(mockRead.mock.calls).toContainEqual([
        `branches:${pathRepoId}`,
      ]);
    });
  });
});
