//! Project validated dispatch configuration into native worker Pod delivery.
use super::*;
use athena_core_control::kubernetes as model;
use athena_proto::runtime::endpoint::v1 as pb;

fn configuration(
    plan: &KubernetesDispatchPlan,
) -> Result<model::KubernetesWorkerConfiguration, EndpointApplicationError> {
    let wire = plan
        .workers
        .as_ref()
        .ok_or_else(|| invalid("dispatch omitted its worker configuration"))?;
    let mut config = model::KubernetesWorkerConfiguration::default();
    for item in &wire.env {
        let (value, value_from) = match &item.source {
            Some(pb::kubernetes_environment_variable::Source::Value(value)) => {
                (Some(value.clone()), None)
            }
            Some(pb::kubernetes_environment_variable::Source::ConfigMapKeyRef(source)) => (
                None,
                Some(model::KubernetesEnvironmentSource {
                    config_map_key_ref: model::KubernetesKeyReference {
                        name: source.name.clone(),
                        key: source.key.clone(),
                    },
                }),
            ),
            None => return Err(invalid("worker environment omitted its source")),
        };
        config.env.push(model::KubernetesEnvironmentVariable {
            name: item.name.clone(),
            value,
            value_from,
        });
    }
    for source in &wire.block_secrets {
        if config
            .block_secrets
            .insert(
                source.logical_name.clone(),
                model::KubernetesBlockSecret {
                    name: source.secret_name.clone(),
                    key: source.secret_key.clone(),
                    as_env: source.as_env.clone(),
                    mount_path: source.mount_path.clone(),
                },
            )
            .is_some()
        {
            return Err(invalid("dispatch supplied duplicate block secret sources"));
        }
    }
    config.config_files = wire
        .config_files
        .iter()
        .map(|file| model::KubernetesConfigFile {
            name: file.config_map_name.clone(),
            key: file.config_map_key.clone(),
            mount_path: file.mount_path.clone(),
        })
        .collect();
    config.service_account_name = wire.service_account_name.clone();
    config.image_pull_secrets = wire.image_pull_secrets.clone();
    Ok(config)
}

pub(super) fn configure(
    pod: &mut Value,
    plan: &KubernetesDispatchPlan,
) -> Result<(), EndpointApplicationError> {
    let config = configuration(plan)?;
    let assignment = plan.assignment.as_ref().expect("live plan");
    config
        .validate_authored_environment(assignment.environment.iter().map(|item| item.name.as_str()))
        .map_err(|message| invalid(&message))?;
    if config
        .block_secrets
        .keys()
        .any(|name| !assignment.secret_names.contains(name))
    {
        return Err(invalid("dispatch supplied an undeclared block secret"));
    }
    if let Some(service_account) = &config.service_account_name {
        pod["serviceAccountName"] = json!(service_account);
        pod["automountServiceAccountToken"] = json!(true);
    }
    if !config.image_pull_secrets.is_empty() {
        pod["imagePullSecrets"] = json!(config
            .image_pull_secrets
            .iter()
            .map(|name| json!({"name": name}))
            .collect::<Vec<_>>());
    }
    let environment = pod["containers"][0]["env"]
        .as_array_mut()
        .expect("constructed worker environment");
    for item in &config.env {
        if assignment
            .environment
            .iter()
            .any(|authored| authored.name == item.name)
        {
            continue;
        }
        let entry = if let Some(value) = &item.value {
            json!({"name": item.name, "value": value})
        } else {
            let source = &item
                .value_from
                .as_ref()
                .expect("validated source")
                .config_map_key_ref;
            json!({"name": item.name, "valueFrom": {"configMapKeyRef": {"name": source.name, "key": source.key, "optional": false}}})
        };
        // Preserve one entry per destination; authored values were handled above.
        environment.retain(|entry| entry["name"] != item.name);
        environment.push(entry);
    }
    for (logical_name, source) in &config.block_secrets {
        if let model::KubernetesSecretDelivery::Environment(name) =
            source.context_delivery(logical_name)
        {
            environment.push(json!({"name": name, "valueFrom": {"secretKeyRef": {
                "name": source.name, "key": source.key, "optional": false,
            }}}));
        }
    }
    for (index, source) in config.block_secrets.values().enumerate() {
        if let Some(path) = &source.mount_path {
            mount(
                pod,
                &format!("athena-worker-secret-{index}"),
                path,
                json!({"secret": {
                    "secretName": source.name, "optional": false, "defaultMode": 0o440,
                    "items": [{"key": source.key, "path": "value"}],
                }}),
            );
        }
    }
    for (index, file) in config.config_files.iter().enumerate() {
        mount(
            pod,
            &format!("athena-worker-config-{index}"),
            &file.mount_path,
            json!({"configMap": {
                "name": file.name, "optional": false, "defaultMode": 0o444,
                "items": [{"key": file.key, "path": "value"}],
            }}),
        );
    }
    Ok(())
}

fn mount(pod: &mut Value, name: &str, path: &str, mut volume: Value) {
    volume["name"] = json!(name);
    pod["volumes"]
        .as_array_mut()
        .expect("constructed volumes")
        .push(volume);
    pod["containers"][0]["volumeMounts"]
        .as_array_mut()
        .expect("constructed mounts")
        .push(json!({
            "name": name, "mountPath": path, "subPath": "value", "readOnly": true,
        }));
}

#[cfg(test)]
mod tests;
