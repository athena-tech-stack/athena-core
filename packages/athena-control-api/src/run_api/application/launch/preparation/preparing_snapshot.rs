use crate::ApplicationError;
use athena_core_control::workflow_model::executable::ExecutableWorkflow;

use super::*;

pub(super) const PREPARING_ADMISSION_SNAPSHOT_VERSION: u32 = 5;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparingCrossRepoResolution {
    code_ref: CodeRef,
    discovery_snapshot: NativeDiscoverySnapshot,
}

impl From<&NativeCrossRepoResolution> for PreparingCrossRepoResolution {
    fn from(value: &NativeCrossRepoResolution) -> Self {
        Self {
            code_ref: value.code_ref.clone(),
            discovery_snapshot: value.discovery_snapshot.clone(),
        }
    }
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparingExpansionSafetyLimits {
    max_control_value_bytes: usize,
    max_state_bytes: usize,
}

impl From<crate::config::ExpansionSafetyLimits> for PreparingExpansionSafetyLimits {
    fn from(value: crate::config::ExpansionSafetyLimits) -> Self {
        Self {
            max_control_value_bytes: value.max_control_value_bytes,
            max_state_bytes: value.max_state_bytes,
        }
    }
}

impl PreparingExpansionSafetyLimits {
    pub(super) fn into_runtime(
        self,
    ) -> Result<crate::config::ExpansionSafetyLimits, ApplicationError> {
        if self.max_control_value_bytes == 0 || self.max_state_bytes == 0 {
            return Err(invalid_preparing_snapshot(
                "expansion byte limits must be positive",
            ));
        }
        Ok(crate::config::ExpansionSafetyLimits {
            max_control_value_bytes: self.max_control_value_bytes,
            max_state_bytes: self.max_state_bytes,
        })
    }
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparingAdmissionSnapshot {
    pub(super) version: u32,
    pub(super) inputs: BTreeMap<String, RuntimeInput>,
    pub(super) source: ResolvedSource,
    pub(super) launch_context: RunLaunchContext,
    pub(super) workflow_key: String,
    pub(super) profile: ResolvedRunProfile,
    pub(super) source_preparation: SourcePreparationPlan,
    #[serde(default)]
    pub(super) upload_code_bundle: bool,
    pub(super) preflight_payload: ExecutableWorkflow,
    pub(super) input_lineage: Vec<RunInputLineageCreate>,
    pub(super) cross_repo_resolutions: BTreeMap<String, PreparingCrossRepoResolution>,
    pub(super) expansion_safety: PreparingExpansionSafetyLimits,
}

fn invalid_preparing_snapshot(message: impl Into<String>) -> ApplicationError {
    unresolved_launch_error(ApplicationError::known_conflict(
        "conflict",
        format!("Run preparation snapshot is invalid: {}", message.into()),
    ))
}

pub(super) fn snapshot_cross_repo_resolutions(
    resolutions: &BTreeMap<String, NativeCrossRepoResolution>,
) -> BTreeMap<String, PreparingCrossRepoResolution> {
    resolutions
        .iter()
        .map(|(key, resolution)| (key.clone(), resolution.into()))
        .collect()
}

pub(super) fn restore_cross_repo_resolutions(
    resolutions: BTreeMap<String, PreparingCrossRepoResolution>,
) -> Result<BTreeMap<String, NativeCrossRepoResolution>, ApplicationError> {
    resolutions
        .into_iter()
        .map(|(key, resolution)| {
            if key.trim().is_empty() {
                return Err(invalid_preparing_snapshot(
                    "cross-repository resolution key must be nonempty",
                ));
            }
            let code_ref = CodeRef::try_new(
                resolution.code_ref.repo_url.clone(),
                resolution.code_ref.commit_sha.clone(),
            )
            .map_err(invalid_preparing_snapshot)?;
            if code_ref != resolution.code_ref {
                return Err(invalid_preparing_snapshot(
                    "cross-repository code reference is not canonical",
                ));
            }
            resolution
                .discovery_snapshot
                .validate()
                .map_err(invalid_preparing_snapshot)?;
            Ok((
                key,
                NativeCrossRepoResolution {
                    code_ref,
                    discovery_snapshot: resolution.discovery_snapshot,
                },
            ))
        })
        .collect()
}

pub(super) fn decode_preparing_snapshot(
    value: Value,
) -> Result<PreparingAdmissionSnapshot, ApplicationError> {
    let snapshot: PreparingAdmissionSnapshot = serde_json::from_value(value)
        .map_err(|error| invalid_preparing_snapshot(error.to_string()))?;
    if snapshot.version != PREPARING_ADMISSION_SNAPSHOT_VERSION {
        return Err(unresolved_launch_error(ApplicationError::known_conflict(
            "conflict",
            "Run preparation snapshot version is unsupported",
        )));
    }
    snapshot
        .preflight_payload
        .validate()
        .map_err(invalid_preparing_snapshot)?;
    Ok(snapshot)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_core_control::discovery_model::{BlockRegistry, REGISTRY_REVISION_V2};

    #[tokio::test]
    #[ignore = "requires the pending preparation fixture from scripts/test-migrations-isolated.sh"]
    async fn upgraded_pending_preparation_resumes_with_strict_snapshot_decoding() {
        use athena_core_control_service::store::{
            run_preparation::claim_run_preparation, RunPreparationClaimOutcome,
            RunPreparationIdentity, RunPreparationPhase,
        };
        let pool = sqlx::PgPool::connect(&std::env::var("ATHENA_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let plan = PgCoreControlStore::new(pool.clone())
            .get_run_browser_inspection(
                Uuid::parse_str("29000000-0000-0000-0000-000000000001").unwrap(),
            )
            .await
            .unwrap()
            .plan
            .compiled_plan
            .unwrap();
        let request_digest = crate::run_launch_identity::digest(json!({
            "version": "run-launch-v2", "mode": "start", "workflow_key": "workflows/fixture.py:run",
            "source": {"kind": "published_commit", "repo_id": "example.test/executable-upgrade", "commit_sha": "abc123"},
            "inputs": {}, "name": null, "launch_session_id": null, "launch_transcript_id": null,
            "profile": {"kind": "inline", "document": plan.launch_snapshot["run_profile"]}
        })).unwrap();
        let outcome = claim_run_preparation(
            &pool,
            RunPreparationIdentity {
                run_id: Uuid::parse_str("32000000-0000-0000-0000-000000000001").unwrap(),
                idempotency_key: "policy-upgrade-preparation".into(),
                request_digest,
            },
            30,
        )
        .await
        .unwrap();
        let RunPreparationClaimOutcome::Owned {
            preparation_snapshot,
            phase,
            commit_sha,
            ..
        } = outcome
        else {
            panic!("upgraded launch must remain resumable");
        };
        assert_eq!(phase, RunPreparationPhase::Finalizing);
        assert_eq!(commit_sha.as_deref(), Some("abc123"));
        let snapshot = decode_preparing_snapshot(preparation_snapshot)
            .unwrap_or_else(|error| panic!("upgraded snapshot: {error:?}"));
        let policies = athena_core_control::launch_policy::ExecutionPolicies::compile(
            snapshot.profile.launch_policy.as_ref(),
        )
        .unwrap();
        let block = Some(("example.test/executable-upgrade", "blocks/fixture.py:run"));
        assert_eq!(
            policies.resolve("leaf", block).unwrap(),
            snapshot.preflight_payload.execution["leaf"].policy,
            "resuming preparation must preserve the admitted root policy"
        );
        assert_eq!(
            policies
                .resolve("future/leaf", block)
                .unwrap()
                .placement
                .priority,
            8
        );
        assert_eq!(
            snapshot.profile.document["execution"],
            snapshot.preflight_payload.launch_snapshot["run_profile"]["execution"]
        );
        let payload = serde_json::to_value(snapshot.preflight_payload).unwrap();
        assert_eq!(
            payload["execution_policies"]["defaults"]["placement"]["queue_timeout_s"],
            123
        );
        assert_eq!(snapshot.expansion_safety.max_control_value_bytes, 10_000);
        assert_eq!(snapshot.expansion_safety.max_state_bytes, 10_000);
        assert_eq!(snapshot.workflow_key, "workflows/fixture.py:run");
    }

    fn discovery_snapshot(sdk_version: &str) -> NativeDiscoverySnapshot {
        NativeDiscoverySnapshot::try_new(
            BlockRegistry::try_new(REGISTRY_REVISION_V2, Vec::new(), Vec::new())
                .expect("empty registry"),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            BTreeMap::from([("python".to_string(), sdk_version.to_string())]),
        )
        .expect("valid discovery snapshot")
    }

    #[test]
    fn durable_preparing_snapshot_takeover_keeps_admitted_branch_and_expansion_limits() {
        let selector_key = "https://example.com/dependency.git\u{1}branch\u{1}main".to_string();
        let admitted_commit_sha = "a".repeat(40);
        let changed_commit_sha = "b".repeat(40);
        let admitted_cross_repo = BTreeMap::from([(
            selector_key.clone(),
            NativeCrossRepoResolution {
                code_ref: CodeRef::try_new(
                    "https://example.com/dependency.git",
                    admitted_commit_sha.clone(),
                )
                .expect("admitted code ref"),
                discovery_snapshot: discovery_snapshot("admitted-sdk"),
            },
        )]);

        let mut admitted_limits = crate::config::ExpansionSafetyLimits::default();
        admitted_limits.max_control_value_bytes = 123;
        admitted_limits.max_state_bytes = 7;

        let attachment_id = Uuid::new_v4();
        let workspace_id = Uuid::new_v4();
        let authoring_context_id = Uuid::new_v4();
        let persisted = serde_json::to_value(PreparingAdmissionSnapshot {
            version: PREPARING_ADMISSION_SNAPSHOT_VERSION,
            inputs: BTreeMap::new(),
            source: ResolvedSource {
                payload: discovery_snapshot("root-sdk"),
                launch_source: RunLaunchSource::Attachment {
                    attachment_id,
                    workspace_id,
                    authoring_context_id,
                    repo_id: "example.com/root".to_string(),
                    repo_url: "https://example.com/root.git".to_string(),
                    branch_name: "feature".to_string(),
                    revision: AttachmentSourceRevision::Preparing {
                        observed_head_sha: "c".repeat(40),
                        is_dirty: true,
                    },
                },
                root_selection_fence: Some(RunAttachmentSelectionFence {
                    attachment_id,
                    selected_authoring_context_id: authoring_context_id,
                    selection_version: 1,
                }),
                source_id: Some("attachment-source".to_string()),
                launch_session_id: Some(Uuid::new_v4()),
                availability: Some("dirty".to_string()),
                pinning: SourcePinning::Blocked {
                    reason: RunPinningReason::DirtyLiveSource,
                    message: "source must be published".to_string(),
                },
                compile_source_kind: "attachment".to_string(),
            },
            launch_context: RunLaunchContext {
                session_id: None,
                transcript_id: None,
            },
            workflow_key: "workflow".to_string(),
            profile: ResolvedRunProfile {
                document: json!({}),
                selection_mode: crate::run_api::launch::profiles::RunProfileSelectionMode::Inline,
                wake_targets: Vec::new(),
                config_overrides: None,
                launch_policy: None,
                warnings: Vec::new(),
            },
            source_preparation: SourcePreparationPlan::Attachment { commit_first: true },
            upload_code_bundle: true,
            preflight_payload:
                athena_core_control::workflow_model::executable_test_support::workflow(
                    BTreeMap::new(),
                ),
            input_lineage: Vec::new(),
            cross_repo_resolutions: snapshot_cross_repo_resolutions(&admitted_cross_repo),
            expansion_safety: admitted_limits.into(),
        })
        .expect("preparing admission snapshot is serializable");

        let mut prior = persisted.clone();
        prior.as_object_mut().unwrap().remove("upload_code_bundle");
        assert!(!decode_preparing_snapshot(prior).unwrap().upload_code_bundle);

        // A new process takes the durable reservation after the referenced
        // branch and process-wide configuration have both moved.
        let changed_cross_repo = BTreeMap::from([(
            selector_key.clone(),
            NativeCrossRepoResolution {
                code_ref: CodeRef::try_new(
                    "https://example.com/dependency.git",
                    changed_commit_sha.clone(),
                )
                .expect("changed code ref"),
                discovery_snapshot: discovery_snapshot("changed-sdk"),
            },
        )]);
        let mut changed_limits = admitted_limits;
        changed_limits.max_control_value_bytes = 999;
        changed_limits.max_state_bytes = 99;
        let recovered = decode_preparing_snapshot(persisted)
            .unwrap_or_else(|_| panic!("takeover must decode the durable admission snapshot"));
        assert!(recovered.upload_code_bundle);
        let recovered_cross_repo = restore_cross_repo_resolutions(recovered.cross_repo_resolutions)
            .unwrap_or_else(|_| panic!("takeover must restore admitted cross-repo refs"));
        let recovered_limits = recovered
            .expansion_safety
            .into_runtime()
            .unwrap_or_else(|_| panic!("takeover must restore admitted expansion limits"));

        let recovered_dependency = recovered_cross_repo
            .get(&selector_key)
            .expect("admitted dependency");
        assert_eq!(
            recovered_dependency.code_ref.commit_sha,
            admitted_commit_sha
        );
        assert_eq!(
            recovered_dependency
                .discovery_snapshot
                .sdk_versions
                .get("python")
                .map(String::as_str),
            Some("admitted-sdk")
        );
        assert_ne!(
            recovered_dependency.code_ref,
            changed_cross_repo
                .get(&selector_key)
                .expect("changed dependency")
                .code_ref
        );
        assert_eq!(recovered_limits, admitted_limits);
        assert_ne!(recovered_limits, changed_limits);
        assert_ne!(recovered_dependency.code_ref.commit_sha, changed_commit_sha);
    }
}
