use super::*;
use std::fs;

#[derive(Debug, PartialEq, Eq)]
struct PreparedAsset {
    body: Vec<u8>,
    content_type: &'static str,
}

impl InspectorService {
    fn prepared_asset(
        &self,
        name: &str,
        revision: &str,
        path: &str,
    ) -> Result<PreparedAsset, InspectorAssetError> {
        let prepared = self.prepared.read().unwrap();
        let body = prepared
            .bundles
            .get(name)
            .filter(|bundle| bundle.revision() == revision)
            .and_then(|bundle| bundle.asset(path))
            .ok_or_else(|| InspectorAssetError::NotFound("asset absent".into()))?;
        Ok(PreparedAsset {
            body: body.to_vec(),
            content_type: athena_core_control::inspector_bundle::content_type(path),
        })
    }
}

fn service(workspace: &Path) -> Arc<InspectorService> {
    let builder = Arc::new(Mutex::new(InspectorBuilder::new(workspace).unwrap()));
    InspectorService::new(workspace, builder).unwrap()
}

fn built_inspector(workspace: &Path) {
    let inspector = workspace.join("athenalabs/inspectors/chart");
    fs::create_dir_all(inspector.join("dist")).unwrap();
    fs::write(
        inspector.join("dist/index.html"),
        "<html><head></head><body>chart</body></html>",
    )
    .unwrap();
    fs::write(
        inspector.join("manifest.json"),
        r#"{"name":"Chart","description":"Metrics","multi_run":true}"#,
    )
    .unwrap();
}

fn source_inspector(workspace: &Path, name: &str, html: &str) -> PathBuf {
    let inspector = workspace.join("athenalabs/inspectors").join(name);
    fs::create_dir_all(inspector.join("src")).unwrap();
    fs::write(inspector.join("src/index.html"), html).unwrap();
    fs::write(inspector.join("src/inspector.js"), "console.log('app')").unwrap();
    inspector
}

#[test]
fn reverted_success_remains_authoritative_after_failure() {
    let workspace = tempfile::tempdir().unwrap();
    let inspector = source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    let first = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    let first_bytes = service
        .prepared_asset("chart", &first, ATTACHMENT_ENTRYPOINT)
        .unwrap();
    fs::write(inspector.join("src/inspector.js"), "console.log('second')").unwrap();
    let second = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    assert_ne!(first, second);
    fs::write(inspector.join("src/inspector.js"), "console.log('app')").unwrap();
    assert_eq!(
        service.refresh().unwrap()[0].bundle_revision.as_deref(),
        Some(first.as_str())
    );
    fs::write(inspector.join("src/inspector.js"), [0xff]).unwrap();
    for _ in 0..2 {
        let failed = service.refresh().unwrap();
        assert_eq!(
            failed[0].build_status,
            ProtoInspectorBuildStatus::Failed as i32
        );
        assert!(failed[0].build_error.is_some());
        assert_eq!(failed[0].bundle_revision.as_deref(), Some(first.as_str()));
        assert_eq!(
            service
                .prepared_asset("chart", &first, ATTACHMENT_ENTRYPOINT)
                .unwrap(),
            first_bytes
        );
    }

    assert_eq!(
        service
            .prepared_asset("chart", &first, ATTACHMENT_ENTRYPOINT)
            .unwrap(),
        first_bytes
    );
    assert!(service
        .prepared_asset("chart", &second, ATTACHMENT_ENTRYPOINT)
        .is_err());
}

#[test]
fn prepared_lifecycle_retains_exact_bytes_through_failure_and_recovery() {
    let workspace = tempfile::tempdir().unwrap();
    let inspector = source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    assert!(service
        .prepared_asset("chart", "unprepared", ATTACHMENT_ENTRYPOINT)
        .is_err());
    assert!(
        !inspector.join(ATTACHMENT_ENTRYPOINT).exists(),
        "reads must not build"
    );
    let initial = service.refresh().unwrap();
    let first_revision = initial[0].bundle_revision.clone().unwrap();
    let first = service
        .prepared_asset("chart", &first_revision, ATTACHMENT_ENTRYPOINT)
        .unwrap();
    assert_eq!(
        service.refresh().unwrap()[0].bundle_revision.as_deref(),
        Some(first_revision.as_str())
    );

    fs::write(inspector.join("src/inspector.js"), "console.log('second')").unwrap();
    let second_revision = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    assert_ne!(first_revision, second_revision);
    assert!(service
        .prepared_asset("chart", &first_revision, ATTACHMENT_ENTRYPOINT)
        .is_err());
    assert!(!first.body.is_empty());

    fs::write(inspector.join("src/inspector.js"), [0xff]).unwrap();
    let failed = service.refresh().unwrap();
    assert_eq!(
        failed[0].build_status,
        ProtoInspectorBuildStatus::Failed as i32
    );
    assert!(failed[0].build_error.is_some());
    assert_eq!(
        failed[0].bundle_revision.as_deref(),
        Some(second_revision.as_str())
    );
    assert!(service
        .prepared_asset("chart", &second_revision, ATTACHMENT_ENTRYPOINT)
        .is_ok());

    fs::write(inspector.join("src/inspector.js"), "console.log('third')").unwrap();
    let recovered = service.refresh().unwrap();
    assert_eq!(
        recovered[0].build_status,
        ProtoInspectorBuildStatus::Succeeded as i32
    );
    assert_ne!(
        recovered[0].bundle_revision.as_deref(),
        Some(second_revision.as_str())
    );
    fs::remove_dir_all(inspector).unwrap();
    assert!(service.refresh().unwrap().is_empty());
    assert!(service
        .prepared_asset("chart", &first_revision, ATTACHMENT_ENTRYPOINT)
        .is_err());
}

#[test]
fn unchanged_failed_source_does_not_republish_or_mark_other_inspectors_building() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    source_inspector(workspace.path(), "broken", "<html><!-- LIB --></html>");
    let service = service(workspace.path());
    service.refresh().unwrap();
    let failed = service.observation().unwrap();
    assert!(failed.inspectors.iter().any(|item| item.name == "broken"
        && item.build_status == ProtoInspectorBuildStatus::Failed as i32));
    for _ in 0..3 {
        service.refresh().unwrap();
        assert_eq!(service.observation().unwrap(), failed);
    }
}

#[test]
fn catalog_observes_additions_and_manifest_edits_without_changing_bundle_identity() {
    let workspace = tempfile::tempdir().unwrap();
    let service = service(workspace.path());
    assert!(service.refresh().unwrap().is_empty());
    let empty_sequence = service.observation().unwrap().sequence;
    built_inspector(workspace.path());
    let first = service.refresh().unwrap();
    assert_eq!(first.len(), 1);
    assert!(service.observation().unwrap().sequence > empty_sequence);
    let first_sequence = service.observation().unwrap().sequence;
    fs::write(
        workspace
            .path()
            .join("athenalabs/inspectors/chart/manifest.json"),
        r#"{"name":"Renamed chart","description":"Updated metadata","multi_run":false}"#,
    )
    .unwrap();
    let second = service.refresh().unwrap();
    assert_eq!(second[0].display_name.as_deref(), Some("Renamed chart"));
    assert_eq!(second[0].multi_run, Some(false));
    assert_eq!(second[0].bundle_revision, first[0].bundle_revision);
    assert!(service.observation().unwrap().sequence > first_sequence);
}

#[test]
fn concurrent_refreshes_share_one_prepared_revision_and_observation() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    let service = service(workspace.path());
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let threads: Vec<_> = (0..8)
        .map(|_| {
            let service = Arc::clone(&service);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                let catalog = service.refresh().unwrap();
                (catalog, service.observation().unwrap())
            })
        })
        .collect();
    let results: Vec<_> = threads
        .into_iter()
        .map(|thread| thread.join().unwrap())
        .collect();
    for result in &results {
        assert_eq!(result, &results[0]);
    }
    assert_eq!(service.prepared.read().unwrap().bundles.len(), 1);
}

#[test]
fn bundle_capacity_preserves_other_packages() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    let package = workspace.path().join("athenalabs/inspectors/chart");
    let bundle = InspectorBundle::capture(workspace.path(), &package, None).unwrap();
    let mut prepared = PreparedInspectors::default();
    for index in 0..MAX_PREPARED_BUNDLES {
        prepared
            .retain_bundle(&format!("chart-{index}"), bundle.clone())
            .unwrap();
    }
    let error = prepared.retain_bundle("overflow", bundle).unwrap_err();
    assert!(error.to_string().contains("capacity reached"));
    assert_eq!(prepared.bundles.len(), MAX_PREPARED_BUNDLES);
    assert!(prepared.bundles.contains_key("chart-0"));
}

#[test]
fn static_assets_replace_the_local_upload_buffer() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    let service = service(workspace.path());
    let initial = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    let asset = workspace
        .path()
        .join("athenalabs/inspectors/chart/dist/image.svg");
    for index in 0..4 {
        fs::write(&asset, format!("frame {index}")).unwrap();
        let catalog = service.refresh().unwrap();
        assert_ne!(
            catalog[0].bundle_revision.as_deref(),
            Some(initial.as_str())
        );
        assert_eq!(
            service
                .prepared_asset(
                    "chart",
                    catalog[0].bundle_revision.as_deref().unwrap(),
                    "dist/image.svg"
                )
                .unwrap()
                .body,
            format!("frame {index}").as_bytes()
        );
    }
    assert!(service
        .prepared_asset("chart", &initial, ATTACHMENT_ENTRYPOINT)
        .is_err());
    assert_eq!(service.prepared.read().unwrap().bundles.len(), 1);
}

#[test]
fn lists_manifest_metadata_and_fetches_dist_directly() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    let service = service(workspace.path());

    let list = service.list_inspectors().unwrap();
    assert_eq!(list[0]["display_name"], "Chart");
    assert_eq!(list[0]["multi_run"], true);
    assert_eq!(list[0]["entry"], ATTACHMENT_ENTRYPOINT);

    let revision = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    let asset = service
        .prepared_asset("chart", &revision, ATTACHMENT_ENTRYPOINT)
        .unwrap();
    assert_eq!(asset.content_type, "text/html; charset=utf-8");
    assert_eq!(
        String::from_utf8(asset.body).unwrap(),
        inject_platform_runtime("<html><head></head><body>chart</body></html>")
    );
}

#[test]
fn discovery_descriptors_keep_endpoint_paths_private_in_real_build_logs() {
    let workspace = tempfile::tempdir().unwrap();
    source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    service.builder.lock().unwrap().build_all().unwrap();
    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(descriptors.len(), 1);
    assert_eq!(descriptors[0].name, "chart");
    assert_eq!(
        descriptors[0].path.as_deref(),
        Some("athenalabs/inspectors/chart")
    );
    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Succeeded as i32
    );
    assert!(descriptors[0].build_error.is_none());
    assert!(!descriptors[0]
        .build_log
        .as_deref()
        .unwrap()
        .contains(&workspace.path().to_string_lossy().to_string()));
}

#[test]
fn failed_source_only_packages_remain_discoverable_with_their_error() {
    let workspace = tempfile::tempdir().unwrap();
    source_inspector(
        workspace.path(),
        "broken",
        "<html><head><!-- LIB --></head><body></body></html>",
    );
    let service = service(workspace.path());
    let result = service.builder.lock().unwrap().build("broken").unwrap();
    assert_eq!(result.status, InspectorBuildStatus::Failed);

    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(descriptors.len(), 1);
    assert_eq!(descriptors[0].name, "broken");
    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Failed as i32
    );
    assert!(descriptors[0]
        .build_error
        .as_deref()
        .unwrap()
        .contains("no <!-- APP --> placeholder"));
    assert!(descriptors[0].entry.is_none());
}

#[test]
fn fresh_discovery_build_results_describe_the_current_source() {
    let workspace = tempfile::tempdir().unwrap();
    let inspector = source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    assert_eq!(
        service
            .builder
            .lock()
            .unwrap()
            .build("chart")
            .unwrap()
            .status,
        InspectorBuildStatus::Succeeded
    );
    fs::write(
        inspector.join("src/index.html"),
        "<html><head><!-- LIB --></head><body></body></html>",
    )
    .unwrap();
    service.builder.lock().unwrap().build_all().unwrap();

    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Failed as i32
    );
    assert!(descriptors[0].build_error.is_some());
}

#[test]
fn fresh_skipped_result_remains_authoritative() {
    let workspace = tempfile::tempdir().unwrap();
    source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    assert_eq!(
        service.builder.lock().unwrap().build_all().unwrap()["chart"].status,
        InspectorBuildStatus::Succeeded
    );
    assert_eq!(
        service.builder.lock().unwrap().build_all().unwrap()["chart"].status,
        InspectorBuildStatus::Skipped
    );
    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Skipped as i32
    );
    assert!(descriptors[0].build_error.is_none());
    assert!(descriptors[0]
        .build_log
        .as_deref()
        .unwrap()
        .contains("build inputs unchanged"));
}

#[test]
fn static_replacements_do_not_inherit_catalog_build_state() {
    let workspace = tempfile::tempdir().unwrap();
    let inspector = source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body></body></html>",
    );
    let service = service(workspace.path());
    assert_eq!(
        service
            .builder
            .lock()
            .unwrap()
            .build("chart")
            .unwrap()
            .status,
        InspectorBuildStatus::Failed
    );
    fs::remove_dir_all(inspector.join("src")).unwrap();
    fs::create_dir_all(inspector.join("dist")).unwrap();
    fs::write(inspector.join(ATTACHMENT_ENTRYPOINT), "<html>static</html>").unwrap();

    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Unspecified as i32
    );
    assert!(descriptors[0].build_error.is_none());
    assert!(descriptors[0].build_log.is_none());
}

#[test]
fn relayed_runtime_injection_preserves_exact_bundle_identity_and_captures_early_failures() {
    use sha2::{Digest, Sha256};
    let source = "<html><head><script>throw Error('early')</script></head><body></body></html>";
    let first = inject_platform_runtime(source);
    assert_eq!(first, inject_platform_runtime(&first));
    assert!(first.contains(&format!("sha256:{:x}", Sha256::digest(source.as_bytes()))));
    assert_eq!(first.matches("data-athena-platform").count(), 1);
    assert!(first.find("unhandledrejection").unwrap() < first.find("throw Error").unwrap());
    assert!(first.contains("recoverable: false"));
    assert!(!first.contains("fetch("));
    assert_ne!(
        first,
        inject_platform_runtime(&source.replace("early", "changed"))
    );
}

#[test]
fn prepared_assets_exclude_source_and_traversal_paths() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    let service = service(workspace.path());
    let revision = service.refresh().unwrap()[0]
        .bundle_revision
        .clone()
        .unwrap();
    for path in [
        "manifest.json",
        "src/index.html",
        "dist/../manifest.json",
        "/dist/index.html",
    ] {
        assert!(matches!(
            service.prepared_asset("chart", &revision, path),
            Err(InspectorAssetError::NotFound(_))
        ));
    }
}

#[test]
fn refresh_reports_invalid_source_and_keeps_exact_previous_bytes() {
    for invalid_source in ["missing_app", "missing_lib", "deleted", "invalid_utf8"] {
        let workspace = tempfile::tempdir().unwrap();
        let inspector = source_inspector(
            workspace.path(),
            "chart",
            "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
        );
        let service = service(workspace.path());
        let revision = service.refresh().unwrap()[0]
            .bundle_revision
            .clone()
            .unwrap();
        let previous = service
            .prepared_asset("chart", &revision, ATTACHMENT_ENTRYPOINT)
            .unwrap();
        match invalid_source {
            "missing_app" => fs::write(inspector.join("src/index.html"), "<!-- LIB -->").unwrap(),
            "missing_lib" => fs::write(inspector.join("src/index.html"), "<!-- APP -->").unwrap(),
            "deleted" => fs::remove_dir_all(inspector.join("src")).unwrap(),
            _ => fs::write(inspector.join("src/inspector.js"), [0xff]).unwrap(),
        }
        let catalog = service.refresh().unwrap();
        assert_eq!(
            catalog[0].build_status,
            ProtoInspectorBuildStatus::Failed as i32,
            "{invalid_source}"
        );
        assert!(catalog[0].build_error.is_some());
        assert_eq!(
            catalog[0].bundle_revision.as_deref(),
            Some(revision.as_str())
        );
        assert_eq!(
            service
                .prepared_asset("chart", &revision, ATTACHMENT_ENTRYPOINT)
                .unwrap(),
            previous
        );
    }
}

#[test]
fn oversized_bundle_assets_fail_preparation() {
    let workspace = tempfile::tempdir().unwrap();
    built_inspector(workspace.path());
    fs::File::create(
        workspace
            .path()
            .join("athenalabs/inspectors/chart/dist/large.bin"),
    )
    .unwrap()
    .set_len(64 * 1024 * 1024 + 1)
    .unwrap();
    let service = service(workspace.path());
    let catalog = service.refresh().unwrap();
    assert_eq!(
        catalog[0].build_status,
        ProtoInspectorBuildStatus::Failed as i32
    );
    assert!(catalog[0].bundle_revision.is_none());
}

#[test]
fn discovery_records_fingerprint_failure_as_the_current_build_result() {
    let workspace = tempfile::tempdir().unwrap();
    let inspector = source_inspector(
        workspace.path(),
        "chart",
        "<html><head><!-- LIB --></head><body><!-- APP --></body></html>",
    );
    let service = service(workspace.path());
    assert_eq!(
        service.builder.lock().unwrap().build_all().unwrap()["chart"].status,
        InspectorBuildStatus::Succeeded
    );
    fs::write(inspector.join("src/inspector.js"), [0xff]).unwrap();

    let results = service.builder.lock().unwrap().build_all().unwrap();
    let descriptors = service.discovery_descriptors().unwrap();

    assert_eq!(results["chart"].status, InspectorBuildStatus::Failed);
    assert!(results["chart"]
        .error
        .as_deref()
        .unwrap()
        .contains("src/inspector.js is not UTF-8"));
    assert_eq!(descriptors.len(), 1);
    assert_eq!(
        descriptors[0].build_status,
        ProtoInspectorBuildStatus::Failed as i32
    );
    assert!(descriptors[0]
        .build_error
        .as_deref()
        .unwrap()
        .contains("src/inspector.js is not UTF-8"));
}
