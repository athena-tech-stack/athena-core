"""Author-facing types for immutable Run Profile documents."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any, Protocol, TypeAlias, TypedDict
from uuid import UUID

from athena._proto.execution.v1 import attempt_pb2 as execution_pb
from athena._proto.run.v1 import profile_pb2 as profile_pb
from athena._run_validation import _uuid as _parse_uuid
from athena.gate_types import (
    AttemptStatusPredicate,
    CompoundPredicate,
    GateActionDefinition,
    GateDefinition,
    GatePredicate,
    GateRefPredicate,
    HoldGateAction,
    HoldGateActionParams,
    KillGateAction,
    KillGateActionParams,
    MetricThresholdPredicate,
    MetricWindowPredicate,
    NotPredicate,
    PauseGateAction,
    ResumeGateAction,
    RunGateActionParams,
    RunStatusPredicate,
    StartGateAction,
    WakeGateAction,
    WakeGateActionParams,
    WakeModelSelector,
    WebhookGateAction,
)
from athena.policy_types import (
    OMITTED,
    BlockRef,
    CodeTransportPolicy,
    ComputePoolRef,
    ComputePoolScopeKind,
    ConfigOverride,
    ExecutionBackendKind,
    ExecutionOverride,
    NodeLaunchPolicyInput,
    NodeTarget,
    PlacementPolicy,
    RunResolutionPolicy,
    _Omitted,
    message_argument,
    workflow_launch_policy,
)


class RunProfileConfig(TypedDict, total=False):
    """Ordered overrides deep-merged over each matching block's discovered config.

    Each entry contains one ``node`` full-ID regex or ``block`` reference and
    a ``values`` mapping. Roots and future children resolve independently;
    later supplied values win and parent configuration never propagates.
    """

    overrides: Sequence[profile_pb.ConfigOverride | Mapping[str, Any]]


class RunProfileExecution(TypedDict, total=False):
    """Run defaults followed by ordered sparse execution overrides.

    Each entry targets either a ``node`` full-ID regex or a ``block`` reference
    containing ``repo_url`` and ``block_key``. The same targets apply to gates
    and configuration. A node regex matches the entire canonical node ID;
    escape metacharacters for a literal ID.
    Execution settings live directly on the entry. Overrides apply
    in document order; later supplied fields win;
    parent policies never propagate. Omission inherits, while explicit null
    clears nullable budgets or backend selection. Overrides freeze at launch and
    apply independently to roots, expanders, and future materialized children.
    """

    defaults: execution_pb.NodeLaunchPolicy | Mapping[str, Any]
    overrides: Sequence[execution_pb.ExecutionOverride | Mapping[str, Any]]


class RunProfileGatePolicy(TypedDict, total=False):
    """Optional immutable gates installed when a Run is admitted.

    A gate may contain one control action, one wake action, or one of each.
    ``gate_ref`` predicates are runtime-only. Saved profiles may use lazy
    ``new_once`` or ``new_each`` wakes. Exact Agent targets are inline-
    only; they must be active and authorized and, when a launch Session
    exists, belong to it.
    """

    gates: Sequence[profile_pb.GateDefinition | Mapping[str, Any]]


class RunProfileDocument(TypedDict, total=False):
    """Complete inline or saved Run Profile document.

    Every section and nested key is optional. Omitted sections normalize to
    empty config, execution, and gate policy sections; unknown keys fail
    admission.
    """

    config: RunProfileConfig
    execution: RunProfileExecution
    gate_policy: RunProfileGatePolicy


@dataclass(frozen=True, slots=True, init=False)
class RunProfileSpec:
    """Inline Run Profile authored once as a canonical Protobuf declaration.

    ``values`` accepts a ``RunProfileDocument`` with config, execution, and gate policy.
    Nested helpers and keyword mappings produce the same copied messages.
    Omitted policy fields stay absent until the server applies defaults.
    """

    message: profile_pb.RunProfileSpec

    def __init__(self, values: RunProfileDocument | Mapping[str, Any]) -> None:
        arguments: dict[str, Any] = dict(values)
        object.__setattr__(self, "message", profile_message(**arguments))

    @classmethod
    def _from_message(cls, message: profile_pb.RunProfileSpec) -> RunProfileSpec:
        copied = profile_pb.RunProfileSpec()
        copied.CopyFrom(message)
        instance = object.__new__(cls)
        object.__setattr__(instance, "message", copied)
        return instance


def _config_overrides(
    *, overrides: Sequence[profile_pb.ConfigOverride | Mapping[str, Any]] = ()
) -> list[profile_pb.ConfigOverride]:
    return [
        message_argument(value, profile_pb.ConfigOverride, ConfigOverride) for value in overrides
    ]


def _gate_policy(
    *, gates: Sequence[profile_pb.GateDefinition | Mapping[str, Any]] = ()
) -> profile_pb.GatePolicy:
    return profile_pb.GatePolicy(
        gates=[
            message_argument(value, profile_pb.GateDefinition, GateDefinition) for value in gates
        ]
    )


def profile_message(
    *,
    config: RunProfileConfig | _Omitted = OMITTED,
    execution: RunProfileExecution | execution_pb.WorkflowLaunchPolicy | _Omitted = OMITTED,
    gate_policy: RunProfileGatePolicy | profile_pb.GatePolicy | _Omitted = OMITTED,
) -> profile_pb.RunProfileSpec:
    return profile_pb.RunProfileSpec(
        config_overrides=_config_overrides(**config) if not isinstance(config, _Omitted) else [],
        execution=message_argument(
            execution, execution_pb.WorkflowLaunchPolicy, workflow_launch_policy
        )
        if not isinstance(execution, _Omitted)
        else workflow_launch_policy(),
        gate_policy=message_argument(gate_policy, profile_pb.GatePolicy, _gate_policy)
        if not isinstance(gate_policy, _Omitted)
        else _gate_policy(),
    )


@dataclass(frozen=True, slots=True)
class RunProfile:
    """Immutable saved Run profile."""

    id: UUID
    lab_id: UUID
    name: str
    spec: RunProfileSpec
    created_at: datetime

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError("Run profile name must be a non-empty string")


@dataclass(frozen=True, slots=True)
class RunProfileSummary:
    """Compact summary for one saved Run profile returned by ``run_profiles.list()``."""

    id: UUID
    name: str
    created_at: datetime


class _RunProfileTransport(Protocol):
    async def list_run_profiles(self, lab_id: UUID) -> list[RunProfileSummary]: ...

    async def get_run_profile(self, profile_id: UUID) -> RunProfile: ...

    async def create_run_profile(
        self,
        *,
        lab_id: UUID,
        name: str,
        spec: RunProfileSpec,
    ) -> RunProfile: ...

    async def create_run_profile_from_run(
        self,
        *,
        lab_id: UUID,
        run_id: UUID,
        name: str,
    ) -> RunProfile: ...

    async def delete_run_profile(self, profile_id: UUID) -> UUID: ...

    async def import_run_profiles(
        self,
        *,
        lab_id: UUID,
        profiles: Sequence[tuple[str, RunProfileSpec]],
    ) -> list[RunProfile]: ...


def _coerce_spec(spec: RunProfileSpec | Mapping[str, Any]) -> RunProfileSpec:
    if isinstance(spec, RunProfileSpec):
        return spec
    if isinstance(spec, Mapping):
        return RunProfileSpec(spec)
    raise TypeError("spec must be a RunProfileSpec or RunProfileDocument mapping")


class RunProfileManager:
    """Async gRPC manager for immutable lab-scoped Run Profiles."""

    __slots__ = ("_lab_id", "_transport")

    def __init__(
        self,
        transport: _RunProfileTransport,
        *,
        lab_id: UUID | None = None,
    ) -> None:
        self._transport = transport
        self._lab_id = lab_id

    def _require_lab_id(self, lab_id: UUID | str | None) -> UUID:
        resolved = _parse_uuid(lab_id, field_name="lab_id") if lab_id is not None else self._lab_id
        if resolved is None:
            raise ValueError("lab_id is required when client is not bound to a lab")
        return resolved

    async def list(self, *, lab_id: UUID | str | None = None) -> list[RunProfileSummary]:
        """List saved Run profiles in a lab."""

        return await self._transport.list_run_profiles(self._require_lab_id(lab_id))

    async def get(self, profile_id: UUID | str) -> RunProfile:
        """Retrieve a single saved Run profile by ID."""

        return await self._transport.get_run_profile(
            _parse_uuid(profile_id, field_name="profile_id")
        )

    async def create(
        self,
        name: str,
        spec: RunProfileSpec | Mapping[str, Any],
        *,
        lab_id: UUID | str | None = None,
    ) -> RunProfile:
        """Create one immutable saved Run profile."""

        if not isinstance(name, str) or not name.strip():
            raise ValueError("Run profile name must be a non-empty string")
        return await self._transport.create_run_profile(
            lab_id=self._require_lab_id(lab_id),
            name=name.strip(),
            spec=_coerce_spec(spec),
        )

    async def create_from_run(
        self,
        run_id: UUID | str,
        name: str,
        *,
        lab_id: UUID | str | None = None,
    ) -> RunProfile:
        """Snapshot the admitted profile from an existing Run as a saved profile."""

        if not isinstance(name, str) or not name.strip():
            raise ValueError("Run profile name must be a non-empty string")
        return await self._transport.create_run_profile_from_run(
            lab_id=self._require_lab_id(lab_id),
            run_id=_parse_uuid(run_id, field_name="run_id"),
            name=name.strip(),
        )

    async def delete(self, profile_id: UUID | str) -> UUID:
        """Delete a saved Run profile and return its deleted UUID."""

        return await self._transport.delete_run_profile(
            _parse_uuid(profile_id, field_name="profile_id")
        )

    async def import_profiles(
        self,
        profiles: Sequence[
            tuple[str, RunProfileSpec | Mapping[str, Any]] | Mapping[str, Any] | Any
        ],
        *,
        lab_id: UUID | str | None = None,
    ) -> list[RunProfile]:
        """Atomically import one non-empty manifest of named Run profiles."""

        if not profiles:
            raise ValueError("Run Profile import requires at least one profile")
        entries: list[tuple[str, RunProfileSpec]] = []
        for entry in profiles:
            if isinstance(entry, tuple):
                if len(entry) != 2:
                    raise TypeError("Tuple profile entries must have exactly (name, spec)")
                entry_name, entry_spec = entry
            elif isinstance(entry, Mapping):
                entry_name = entry["name"]
                entry_spec = entry["spec"]
            elif hasattr(entry, "name") and hasattr(entry, "spec"):
                entry_name = entry.name
                entry_spec = entry.spec
            else:
                raise TypeError(
                    "Each profile entry must be a (name, spec) tuple, a mapping with "
                    "'name' and 'spec', or a RunProfileManifestEntry"
                )
            if not isinstance(entry_name, str) or not entry_name.strip():
                raise ValueError("Run Profile import name must be non-empty")
            entries.append((entry_name.strip(), _coerce_spec(entry_spec)))
        return await self._transport.import_run_profiles(
            lab_id=self._require_lab_id(lab_id),
            profiles=entries,
        )


@dataclass(frozen=True, slots=True)
class DefaultRunProfile:
    """Select the server-owned, context-aware Run Profile.

    Resolution happens once at Run admission. A launch without a Session gets
    an empty profile. A session-backed launch gets no config or execution
    overrides and one unlimited gate named ``wake_launch_context``. The gate
    matches either any Run-status event or any failed step and performs one
    wake action with this context:

    ```text
    Inspect the triggering run event and continue with the run.
    ```

    The wake targets the exact launching Agent when that provenance exists.
    Otherwise it uses ``new_once`` and the platform-default model route, so
    the first deliverable firing creates one Agent and later firings reuse it.
    """


DEFAULT_RUN_PROFILE: DefaultRunProfile = DefaultRunProfile()
"""Default value representing an omitted workflow ``profile`` argument."""


class RunProfileSelectionKind(StrEnum):
    DEFAULT = "default"
    NO_PROFILE = "no_profile"
    SAVED = "saved"
    INLINE = "inline"


@dataclass(frozen=True, slots=True)
class RunProfileSelection:
    """Select an inline or saved Run Profile, including overrides for a saved profile."""

    kind: RunProfileSelectionKind
    profile_id: UUID | None = None
    spec: RunProfileSpec | None = None

    @classmethod
    def default(cls) -> RunProfileSelection:
        return cls(kind=RunProfileSelectionKind.DEFAULT)

    @classmethod
    def no_profile(cls) -> RunProfileSelection:
        return cls(kind=RunProfileSelectionKind.NO_PROFILE)

    @classmethod
    def saved(
        cls,
        profile_id: UUID,
        *,
        overrides: RunProfileSpec | None = None,
    ) -> RunProfileSelection:
        return cls(
            kind=RunProfileSelectionKind.SAVED,
            profile_id=profile_id,
            spec=overrides,
        )

    @classmethod
    def inline(cls, spec: RunProfileSpec) -> RunProfileSelection:
        return cls(kind=RunProfileSelectionKind.INLINE, spec=spec)

    def __post_init__(self) -> None:
        if self.kind in {
            RunProfileSelectionKind.DEFAULT,
            RunProfileSelectionKind.NO_PROFILE,
        }:
            valid = self.profile_id is None and self.spec is None
        elif self.kind is RunProfileSelectionKind.SAVED:
            valid = self.profile_id is not None
        else:
            valid = self.profile_id is None and self.spec is not None
        if not valid:
            raise ValueError(f"invalid {self.kind.value} Run profile selection")


RunProfileArgument: TypeAlias = (
    RunProfile | RunProfileSpec | RunProfileSelection | None | DefaultRunProfile
)
"""Accepted workflow profile selection.

Omitting ``profile`` or passing ``DEFAULT_RUN_PROFILE`` asks the server to
apply ``DefaultRunProfile``. Passing ``None`` explicitly selects no profile-
defined config, execution overrides, or gates; ordinary compiled execution
defaults such as cache resolution still apply. A ``RunProfile`` selects that
saved profile, while a ``RunProfileSpec`` supplies an inline profile copied
into the launch plan. A RunProfileSelection can apply inline overrides to a saved profile.
Explicit saved and inline profiles install exactly
their own gate policy; an omitted or empty ``gate_policy`` does not inherit
the server-owned default gate.
"""


def _profile_selection(
    profile: RunProfileArgument,
    *,
    lab_id: UUID | None,
) -> RunProfileSelection:
    if isinstance(profile, RunProfileSelection):
        return profile
    if isinstance(profile, DefaultRunProfile):
        return RunProfileSelection.default()
    if profile is None:
        return RunProfileSelection.no_profile()
    if isinstance(profile, RunProfile):
        if lab_id is not None and profile.lab_id != lab_id:
            raise ValueError(
                f"Run profile '{profile.id}' belongs to lab '{profile.lab_id}', not '{lab_id}'"
            )
        return RunProfileSelection.saved(profile.id)
    if isinstance(profile, RunProfileSpec):
        return RunProfileSelection.inline(profile)
    raise TypeError(
        "profile must be omitted, None, RunProfile, RunProfileSpec, or RunProfileSelection"
    )


__all__ = [
    "CodeTransportPolicy",
    "CompoundPredicate",
    "ComputePoolRef",
    "ComputePoolScopeKind",
    "RunGateActionParams",
    "ExecutionBackendKind",
    "GateActionDefinition",
    "GateDefinition",
    "GatePredicate",
    "GateRefPredicate",
    "HoldGateAction",
    "HoldGateActionParams",
    "KillGateAction",
    "KillGateActionParams",
    "MetricThresholdPredicate",
    "MetricWindowPredicate",
    "NodeLaunchPolicyInput",
    "NotPredicate",
    "PauseGateAction",
    "StartGateAction",
    "ResumeGateAction",
    "PlacementPolicy",
    "RunProfileConfig",
    "RunProfileDocument",
    "RunProfileExecution",
    "ExecutionOverride",
    "ConfigOverride",
    "BlockRef",
    "NodeTarget",
    "RunProfileGatePolicy",
    "RunProfileSpec",
    "RunProfile",
    "RunProfileManager",
    "RunProfileSummary",
    "RunProfileArgument",
    "RunProfileSelection",
    "DefaultRunProfile",
    "DEFAULT_RUN_PROFILE",
    "RunResolutionPolicy",
    "RunStatusPredicate",
    "AttemptStatusPredicate",
    "WakeGateAction",
    "WakeGateActionParams",
    "WakeModelSelector",
    "WebhookGateAction",
]
