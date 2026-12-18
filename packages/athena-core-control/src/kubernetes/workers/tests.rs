use super::*;
use serde_json::json;

fn configuration() -> KubernetesWorkerConfiguration {
    serde_json::from_value(json!({
        "env": [
            {"name": "LOG_LEVEL", "value": "info"},
            {"name": "REGION", "valueFrom": {"configMapKeyRef": {"name": "settings", "key": "region"}}}
        ],
        "blockSecrets": {
            "PASSWORD": {"name": "database", "key": "password", "asEnv": "DB_PASSWORD"},
            "CERT": {"name": "client-tls", "key": "tls.crt", "mountPath": "/etc/client/tls.crt"},
            "VALUE": {"name": "api", "key": "key"}
        },
        "configFiles": [{"name": "settings", "key": "config.yaml", "mountPath": "/etc/app/config.yaml"}]
    })).unwrap()
}

#[test]
fn dispatch_retains_defaults_and_only_declared_secret_delivery() {
    let config = configuration();
    config.validate().unwrap();
    let selected = config.for_dispatch(&["CERT".into(), "PASSWORD".into(), "SERVER_ONLY".into()]);
    assert_eq!(selected.env, config.env);
    assert_eq!(selected.config_files, config.config_files);
    assert_eq!(selected.block_secrets.len(), 2);
    assert_eq!(
        selected.block_secrets["CERT"].context_delivery("CERT"),
        KubernetesSecretDelivery::File("/etc/client/tls.crt".into())
    );
    assert_eq!(
        selected.block_secrets["PASSWORD"].context_delivery("PASSWORD"),
        KubernetesSecretDelivery::Environment("DB_PASSWORD".into())
    );
    assert_eq!(
        config.block_secrets["VALUE"].context_delivery("VALUE"),
        KubernetesSecretDelivery::Environment(crate::kubernetes::block_secret_environment_name(
            "VALUE"
        ))
    );
}

#[test]
fn authored_values_override_defaults_but_not_secret_or_runtime_destinations() {
    let config = configuration();
    config
        .validate_authored_environment(["LOG_LEVEL", "REGION", "EXTRA"])
        .unwrap();
    for name in [
        "DB_PASSWORD",
        "ATHENA_WORKSPACE",
        "ATHENA_BLOCK_SECRET_custom",
        "ATHENA_CONTROL_ENDPOINT",
    ] {
        assert!(
            config.validate_authored_environment([name]).is_err(),
            "{name}"
        );
    }
    let mut changed = config.clone();
    changed.env[0].name = "DB_PASSWORD".into();
    assert!(changed.validate().is_err());
    changed = config.clone();
    changed.block_secrets.get_mut("CERT").unwrap().as_env = Some("DB_PASSWORD".into());
    assert!(changed.validate().is_err());
}

#[test]
fn invalid_or_ambiguous_environment_sources_are_rejected_without_values_in_errors() {
    for item in [
        json!({"name":"X"}),
        json!({"name":"X","value":"do-not-leak","valueFrom":{"configMapKeyRef":{"name":"cfg","key":"x"}}}),
        json!({"name":"X","value":"do-not-leak\u{0000}"}),
        json!({"name":"ATHENA_BLOCK_WORKER_ADMISSION_TOKEN","value":"do-not-leak"}),
        json!({"name":"X","valueFrom":{"configMapKeyRef":{"name":"../cfg","key":"x"}}}),
    ] {
        let config: KubernetesWorkerConfiguration =
            serde_json::from_value(json!({"env":[item]})).unwrap();
        let error = config.validate().unwrap_err();
        assert!(!error.contains("do-not-leak"));
    }
    for item in [
        json!({"env":[{"name":"X","valueFrom":{"secretKeyRef":{"name":"db","key":"password"}}}]}),
        json!({"block_secrets":{"OLD":{"name":"db","key":"password"}}}),
        json!({"envFrom":[{"secretRef":{"name":"db"}}]}),
    ] {
        assert!(serde_json::from_value::<KubernetesWorkerConfiguration>(item).is_err());
    }
    let mut duplicate = configuration();
    duplicate.env.push(duplicate.env[0].clone());
    assert!(duplicate.validate().is_err());
}

#[test]
fn file_destinations_cannot_hide_each_other_or_runtime_paths() {
    for path in [
        "/",
        "relative.pem",
        "/etc/../tmp/key",
        "/etc//key",
        "/etc/key/",
        "/athena/workspace/key",
        "/athena",
        "/etc/athena/config",
        "/etc",
        "/home/athena/key",
        "/usr/local/bin/python",
        "/proc/1/environ",
        "/dev/null",
        "/tmp/file",
        "/etc/app/config.yaml",
        "/etc/client",
        "/etc/client/tls.crt/child",
    ] {
        let mut config = configuration();
        config.config_files.push(KubernetesConfigFile {
            name: "config".into(),
            key: "key".into(),
            mount_path: path.into(),
        });
        assert!(config.validate().is_err(), "{path}");
    }
    let mut config = configuration();
    config.config_files = ["/etc/a", "/etc/a-other", "/etc/a/child"]
        .into_iter()
        .map(|path| KubernetesConfigFile {
            name: "config".into(),
            key: "key".into(),
            mount_path: path.into(),
        })
        .collect();
    assert!(config.validate().is_err());
}

#[test]
fn references_validate_names_and_keys_without_accepting_obsolete_fields() {
    for (name, key) in [
        ("../secret", "key"),
        ("secret", "../key"),
        ("", "key"),
        ("secret", ""),
    ] {
        let mut config = configuration();
        config.block_secrets.get_mut("CERT").unwrap().name = name.into();
        config.block_secrets.get_mut("CERT").unwrap().key = key.into();
        assert!(config.validate().is_err());
    }
    let mut installation = json!({
        "cluster": "https://cluster.example", "namespace": "workers",
        "namespace_uid": "00000000-0000-4000-8000-000000000001", "workers": configuration()
    });
    let value: crate::kubernetes::KubernetesInstallationConfig =
        serde_json::from_value(installation.clone()).unwrap();
    value.validate().unwrap();
    installation["block_secrets"] = json!({});
    assert!(
        serde_json::from_value::<crate::kubernetes::KubernetesInstallationConfig>(installation)
            .is_err()
    );
}

#[test]
fn worker_identity_pull_secrets_and_default_cpu_placement_validate_and_project() {
    let mut config = configuration();
    config.service_account_name = Some("prod-worker".into());
    config.image_pull_secrets = vec!["ecr-pull".into(), "ghcr-pull".into()];
    config
        .node_selector
        .insert("workload".into(), "cpu-spot".into());
    config
        .tolerations
        .push(crate::kubernetes::KubernetesToleration {
            key: "spot".into(),
            operator: "Exists".into(),
            value: String::new(),
            effect: "NoSchedule".into(),
            toleration_seconds: None,
        });
    config.validate().unwrap();

    let placement = config.default_placement();
    assert_eq!(placement.resource_name, None);
    assert_eq!(
        placement.node_selector.get("workload").map(String::as_str),
        Some("cpu-spot")
    );
    assert_eq!(placement.tolerations.len(), 1);

    let dispatch = config.for_dispatch(&["CERT".into()]);
    assert_eq!(
        dispatch.service_account_name.as_deref(),
        Some("prod-worker")
    );
    assert_eq!(dispatch.image_pull_secrets, vec!["ecr-pull", "ghcr-pull"]);
    assert!(dispatch.node_selector.is_empty());
    assert!(dispatch.tolerations.is_empty());

    for bad_sa in ["", "UpperCase", "../sa"] {
        let mut invalid = config.clone();
        invalid.service_account_name = Some(bad_sa.into());
        assert!(invalid.validate().is_err(), "{bad_sa}");
    }
    let mut dup_pull = config.clone();
    dup_pull.image_pull_secrets.push("ecr-pull".into());
    assert!(dup_pull.validate().is_err());
}
