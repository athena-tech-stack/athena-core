"""Repository resource backed by the shared Session API coordinator."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from athena._session_resource_types import (
    AthenaClientUnavailable,
    AthenaProtocolError,
    RepoBranch,
    RepoBranchRetirement,
    RepoBranchSource,
    RepoSelection,
    SessionRepoAuthoringProjection,
    _canonical_text,
)
from athena.runs import AttachmentWorkflowSource
from athena.workflows import Block, Workflow

if TYPE_CHECKING:
    from athena._session_transport_types import _RepoSnapshot, _SessionRepoSnapshot
    from athena.session_resources import _SessionCoordinator


@dataclass(frozen=True, slots=True)
class Repo:
    """One repository already known in the active lab."""

    canonical_ref: str
    name: str
    _coordinator: _SessionCoordinator | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        _canonical_text("canonical_ref", self.canonical_ref)
        _canonical_text("name", self.name)

    def at(self, branch: str) -> RepoSelection:
        """Build immutable branch intent for a future Session command."""

        branch_name = _canonical_text("branch", branch)
        return RepoSelection(
            canonical_ref=self.canonical_ref,
            branch_name=branch_name,
        )

    async def branches(self, *, source: RepoBranchSource) -> tuple[RepoBranch, ...]:
        """Read published or Git origin heads explicitly; never substitute sources."""
        if self._coordinator is None:
            raise AthenaClientUnavailable(
                "Branch listing requires a Repo loaded through an Athena client"
            )
        return await self._coordinator.list_repo_branches(self.canonical_ref, source=source)

    async def create_branch(
        self, *, name: str, from_commit: str | None = None, from_branch: str | None = None
    ) -> RepoSelection:
        """Create an Athena-published branch from exactly one commit or published branch.

        Returns a selection for Session creation or attachment. Creation does
        not push a Git remote or prepare a checkout. A replay recovers the
        original selection without resetting a branch that has since advanced.
        A branch source resolves Athena’s published HEAD once, after replay lookup.
        Its name is retained as branch provenance for the default PR target;
        an exact-commit source leaves the parent branch unknown.
        An existing name from another request or an unavailable source fails.
        """
        if self._coordinator is None:
            raise AthenaClientUnavailable(
                "Branch creation requires a Repo loaded through an Athena client"
            )
        return await self._coordinator.create_repo_branch(
            self.canonical_ref, name=name, from_commit=from_commit, from_branch=from_branch
        )

    async def retire_branch(self, *, name: str) -> RepoBranchRetirement:
        """Abandon a branch and schedule deletion of its managed checkouts.

        Discards dirty and unpublished work in managed checkouts. Attachments
        in unarchived Sessions and unfinished operations block retirement.
        Historical context identity and repository roots are retained; remote
        Git branch deletion is separate.

        Returns after retirement commits, with a snapshot of asynchronous
        cleanup counts. Safe transport retries and block replay preserve the
        original operation even if the branch name has since been recreated.
        A separate invocation is a new operation, not a cleanup-status poll.
        """
        if self._coordinator is None:
            raise AthenaClientUnavailable(
                "Branch retirement requires a Repo loaded through an Athena client"
            )
        return await self._coordinator.retire_repo_branch(self.canonical_ref, name=name)

    def workflow(
        self,
        key: str,
        *,
        branch: str | None = None,
        commit: str | None = None,
    ) -> Workflow:
        """Return the canonical Workflow type for one published selector."""

        selector = _published_selector(branch=branch, commit=commit)
        return Workflow(
            key,
            repo_url=self.canonical_ref,
            branch_name=selector[0],
            commit_sha=selector[1],
            _runs=self._coordinator._runs if self._coordinator is not None else None,
        )

    def block(
        self,
        key: str,
        *,
        branch: str | None = None,
        commit: str | None = None,
    ) -> Block:
        """Return the canonical Block type for one published selector."""

        selector = _published_selector(branch=branch, commit=commit)
        return Block(
            key,
            repo_url=self.canonical_ref,
            branch_name=selector[0],
            commit_sha=selector[1],
        )


@dataclass(frozen=True, slots=True)
class SessionRepo:
    """One caller-private ordered repository handle in a shared Session."""

    id: UUID
    position: int
    repo: Repo
    branch_name: str
    seed_branch_name: str | None
    _selection_version: int = field(repr=False)
    authoring: SessionRepoAuthoringProjection

    _coordinator: _SessionCoordinator = field(repr=False, compare=False)
    _session_id: UUID = field(repr=False, compare=False)

    async def publish(
        self,
        expected_published_head_sha: str | None = None,
        upload_code_bundle: bool = False,
    ) -> SessionRepo:
        """Publish the exact commit and return a fresh repository snapshot.

        Pass ``upload_code_bundle=True`` to also make this revision available
        to container workers using bundle transport.
        """

        return await self._coordinator.publish_session_repo(
            self,
            expected_published_head_sha=expected_published_head_sha,
            upload_code_bundle=upload_code_bundle,
        )

    async def reconcile(
        self,
        *,
        mode: Literal["ff_only", "merge", "rebase"],
        expected_remote_head_sha: str | None = None,
    ) -> SessionRepo:
        """Reconcile this materialized checkout and return a fresh repository snapshot.

        Requires an available, clean checkout. ``ff_only`` advances to the
        canonical remote head and rejects local commits ahead of or diverged
        from it. ``merge`` merges the remote head; ``rebase`` rebases local
        commits onto it. Conflicts raise an error; Athena attempts to abort
        the merge or rebase. Neither mode publishes local commits.

        The optional expected SHA must match the fetched remote head before
        mutation. Success schedules discovery refresh. The original snapshot
        is unchanged; use the returned SessionRepo for its updated HEAD.
        Transport failures are not automatically replayed; inspect the
        checkout before retrying an uncertain result.
        """

        return await self._coordinator.reconcile_session_repo(
            self,
            mode=mode,
            expected_remote_head_sha=expected_remote_head_sha,
        )

    def __post_init__(self) -> None:
        if isinstance(self.position, bool) or not isinstance(self.position, int):
            raise TypeError("SessionRepo position must be an integer")
        if self.position < 0:
            raise ValueError("SessionRepo position must be non-negative")
        _canonical_text("SessionRepo branch_name", self.branch_name)
        if self.seed_branch_name is not None:
            _canonical_text("SessionRepo seed_branch_name", self.seed_branch_name)
        # Reuse the Run source validator so the factory cannot construct an
        # attachment selector that independent Run launch would reject.
        _ = self._workflow_source()

    def workflow(self, key: str) -> Workflow:
        """Return a Workflow for attachment-backed runs and same-Run branch calls."""

        return Workflow._for_attachment(
            key,
            repo_url=self.repo.canonical_ref,
            branch_name=self.branch_name,
            source=self._workflow_source(),
            _runs=self._coordinator._runs,
        )

    def block(self, key: str) -> Block:
        """Return a same-Run Block reference for the selected published branch."""

        return self.repo.block(key, branch=self.branch_name)

    def _workflow_source(self) -> AttachmentWorkflowSource:
        return AttachmentWorkflowSource(
            source_id=f"attachment:{self.id}",
            selection_version=self._selection_version,
        )


def _repo(coordinator: _SessionCoordinator, snapshot: _RepoSnapshot) -> Repo:
    try:
        return Repo(
            canonical_ref=snapshot.canonical_ref, name=snapshot.name, _coordinator=coordinator
        )
    except (TypeError, ValueError) as exc:
        raise AthenaProtocolError(f"Repo response violated the SDK contract: {exc}") from exc


def _session_repo(
    coordinator: _SessionCoordinator,
    session_id: UUID,
    snapshot: _SessionRepoSnapshot,
) -> SessionRepo:
    try:
        return SessionRepo(
            _coordinator=coordinator,
            _session_id=session_id,
            id=snapshot.id,
            position=snapshot.position,
            repo=_repo(coordinator, snapshot.repo),
            branch_name=snapshot.branch_name,
            seed_branch_name=snapshot.seed_branch_name,
            _selection_version=snapshot.selection_version,
            authoring=snapshot.authoring,
        )
    except (TypeError, ValueError) as exc:
        raise AthenaProtocolError(f"SessionRepo response violated the SDK contract: {exc}") from exc


def _published_selector(
    *,
    branch: str | None,
    commit: str | None,
) -> tuple[str | None, str | None]:
    if (branch is None) == (commit is None):
        raise ValueError("exactly one of branch or commit is required")
    return (
        _canonical_text("branch", branch) if branch is not None else None,
        _canonical_text("commit", commit) if commit is not None else None,
    )
