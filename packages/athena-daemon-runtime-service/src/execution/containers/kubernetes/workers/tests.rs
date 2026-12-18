use super::*;

fn plan() -> KubernetesDispatchPlan {
    KubernetesDispatchPlan {
        assignment: Some(AttemptAssignment {
            secret_names: vec!["PASSWORD".into(), "CERTIFICATE".into()],
            environment: vec![pb::ExecutionEnvironmentVariable {
                name: "MODE".into(),
                value: "authored".into(),
                sensitive: false,
            }],
            ..Default::default()
        }),
        workers: Some(pb::KubernetesWorkerConfiguration {
            env: vec![
                pb::KubernetesEnvironmentVariable {
                    name: "MODE".into(),
                    source: Some(pb::kubernetes_environment_variable::Source::Value(
                        "default".into(),
                    )),
                },
                pb::KubernetesEnvironmentVariable {
                    name: "REGION".into(),
                    source: Some(pb::kubernetes_environment_variable::Source::Value(
                        "east".into(),
                    )),
                },
                pb::KubernetesEnvironmentVariable {
                    name: "URL".into(),
                    source: Some(
                        pb::kubernetes_environment_variable::Source::ConfigMapKeyRef(
                            pb::KubernetesKeyReference {
                                name: "application".into(),
                                key: "url".into(),
                            },
                        ),
                    ),
                },
            ],
            block_secrets: vec![
                pb::KubernetesBlockSecret {
                    logical_name: "PASSWORD".into(),
                    secret_name: "database".into(),
                    secret_key: "password".into(),
                    as_env: Some("DB_PASSWORD".into()),
                    mount_path: Some("/etc/application/password".into()),
                },
                pb::KubernetesBlockSecret {
                    logical_name: "CERTIFICATE".into(),
                    secret_name: "certificate".into(),
                    secret_key: "pem".into(),
                    as_env: None,
                    mount_path: Some("/etc/application/certificate.pem".into()),
                },
            ],
            config_files: vec![pb::KubernetesConfigFile {
                config_map_name: "application".into(),
                config_map_key: "settings".into(),
                mount_path: "/etc/application/settings.yaml".into(),
            }],
            service_account_name: None,
            image_pull_secrets: vec![],
        }),
        ..Default::default()
    }
}

fn pod() -> Value {
    json!({"containers":[{"env":[{"name":"MODE","value":"authored"},{"name":"ATHENA_CONTROL_ENDPOINT","value":"https://server"}],"volumeMounts":[]}],"initContainers":[{"env":[],"volumeMounts":[]}],"volumes":[]})
}

#[test]
fn native_delivery_preserves_authored_values_and_never_injects_file_secrets_as_env() {
    let mut pod = pod();
    configure(&mut pod, &plan()).unwrap();
    let env = pod["containers"][0]["env"].as_array().unwrap();
    assert_eq!(
        env.iter()
            .filter(|entry| entry["name"] == "MODE")
            .collect::<Vec<_>>(),
        vec![&json!({"name":"MODE","value":"authored"})]
    );
    assert!(env.contains(&json!({"name":"REGION","value":"east"})));
    assert!(env.contains(&json!({"name":"URL","valueFrom":{"configMapKeyRef":{"name":"application","key":"url","optional":false}}})));
    assert!(env.contains(&json!({"name":"DB_PASSWORD","valueFrom":{"secretKeyRef":{"name":"database","key":"password","optional":false}}})));
    assert_eq!(env.len(), 5);
    assert_eq!(pod["volumes"].as_array().unwrap().len(), 3);
    let mounts = pod["containers"][0]["volumeMounts"].as_array().unwrap();
    assert_eq!(mounts.len(), 3);
    assert!(mounts
        .iter()
        .all(|mount| mount["readOnly"] == true && mount["subPath"] == "value"));
    assert_eq!(
        pod["initContainers"][0],
        json!({"env":[],"volumeMounts":[]})
    );
    assert_eq!(
        pod["volumes"][0]["secret"]["items"],
        json!([{"key":"pem","path":"value"}])
    );
    assert_eq!(
        pod["volumes"][2]["configMap"]["items"],
        json!([{"key":"settings","path":"value"}])
    );
}

#[test]
fn invalid_dispatch_configuration_is_rejected_before_mutating_the_pod() {
    for mutation in 0..7 {
        let mut plan = plan();
        match mutation {
            0 => plan.assignment.as_mut().unwrap().secret_names.clear(),
            1 => plan.assignment.as_mut().unwrap().environment[0].name = "DB_PASSWORD".into(),
            2 => {
                plan.assignment.as_mut().unwrap().environment[0].name =
                    "ATHENA_CONTROL_ENDPOINT".into()
            }
            3 => {
                plan.workers.as_mut().unwrap().config_files[0].mount_path =
                    "/athena/workspace/config".into()
            }
            4 => {
                plan.workers.as_mut().unwrap().config_files[0].mount_path =
                    "/etc/application/password".into()
            }
            5 => {
                let duplicate = plan.workers.as_ref().unwrap().block_secrets[0].clone();
                plan.workers.as_mut().unwrap().block_secrets.push(duplicate);
            }
            _ => plan.workers = None,
        }
        let mut actual = pod();
        assert!(
            configure(&mut actual, &plan).is_err(),
            "mutation {mutation}"
        );
        assert_eq!(actual, pod());
    }
}

#[test]
fn worker_service_account_and_image_pull_secrets_are_projected_only_when_configured() {
    let mut default_pod = pod();
    default_pod["automountServiceAccountToken"] = json!(false);
    configure(&mut default_pod, &plan()).unwrap();
    assert_eq!(default_pod["automountServiceAccountToken"], json!(false));
    assert!(default_pod.get("serviceAccountName").is_none());
    assert!(default_pod.get("imagePullSecrets").is_none());

    let mut plan_with_identity = plan();
    let workers = plan_with_identity.workers.as_mut().unwrap();
    workers.service_account_name = Some("prod".into());
    workers.image_pull_secrets = vec!["ecr-pull".into(), "extra-pull".into()];
    let mut identity_pod = pod();
    identity_pod["automountServiceAccountToken"] = json!(false);
    configure(&mut identity_pod, &plan_with_identity).unwrap();
    assert_eq!(identity_pod["serviceAccountName"], json!("prod"));
    assert_eq!(identity_pod["automountServiceAccountToken"], json!(true));
    assert_eq!(
        identity_pod["imagePullSecrets"],
        json!([{"name": "ecr-pull"}, {"name": "extra-pull"}])
    );
}
