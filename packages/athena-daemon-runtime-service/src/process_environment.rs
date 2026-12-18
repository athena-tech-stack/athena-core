use std::{collections::BTreeMap, ffi::OsString};

const PROVIDER_CREDENTIAL_ENVIRONMENT_NAMES: &[&str] = &[
    "ANTHROPIC_API_KEY",
    "EXA_API_KEY",
    "GOOGLE_API_KEY",
    "OPENAI_API_KEY",
];

/// Environment inherited by trusted user-code processes on this endpoint.
///
/// A process endpoint is prepared by the user before Athena starts, so its
/// language runtimes, environment modules, and library paths are part of the
/// execution environment. Athena's own variables and provider credentials are
/// control-plane concerns and are not forwarded into repository code.
pub(crate) fn user_code_process_environment() -> BTreeMap<String, String> {
    user_code_process_environment_from(std::env::vars_os())
}

fn user_code_process_environment_from(
    variables: impl IntoIterator<Item = (OsString, OsString)>,
) -> BTreeMap<String, String> {
    variables
        .into_iter()
        .filter_map(|(name, value)| {
            let name = name.into_string().ok()?;
            if protected_user_code_environment_name(&name) {
                return None;
            }
            Some((name, value.into_string().ok()?))
        })
        .collect()
}

fn protected_user_code_environment_name(name: &str) -> bool {
    name.starts_with("ATHENA_") || PROVIDER_CREDENTIAL_ENVIRONMENT_NAMES.contains(&name)
}

/// Minimal environment for endpoint helper subprocesses.
///
/// Tokens are not injected into the child environment or protocol. This is
/// secret minimization, not an OS sandbox: helpers run as the endpoint user's
/// trust principal and intentionally inherit `HOME`.
pub(crate) fn repository_process_environment() -> BTreeMap<String, String> {
    ["HOME", "LANG", "LC_ALL", "PATH", "TMPDIR", "USER"]
        .into_iter()
        .filter_map(|name| {
            std::env::var(name)
                .ok()
                .map(|value| (name.to_owned(), value))
        })
        .collect()
}

/// Host Git may use the user's configured credential helper or SSH agent, but
/// it still receives an explicit allowlist rather than the endpoint process's
/// complete environment.
pub(crate) fn git_process_environment() -> BTreeMap<String, String> {
    let mut environment = repository_process_environment();
    // Observations run concurrently with checkout mutations. Disable optional
    // index refresh writes (not the required locks used by add/commit) so a
    // background status cannot contend with a foreground mutation.
    environment.insert("GIT_OPTIONAL_LOCKS".to_owned(), "0".to_owned());
    for name in [
        "GIT_ASKPASS",
        "GIT_CONFIG_GLOBAL",
        "GIT_CONFIG_SYSTEM",
        "GIT_SSH",
        "GIT_SSH_COMMAND",
        "SSH_ASKPASS",
        "SSH_AUTH_SOCK",
        "XDG_CONFIG_HOME",
    ] {
        if let Ok(value) = std::env::var(name) {
            environment.insert(name.to_owned(), value);
        }
    }
    environment
}

/// Explicit host environment for Docker and kubectl command-line clients.
///
/// Only connection/configuration knobs needed by those tools are inherited.
/// Athena tokens are not injected into this subprocess environment.
pub(crate) fn host_tool_environment() -> BTreeMap<String, String> {
    let mut environment = repository_process_environment();
    for name in [
        "KUBECONFIG",
        "DOCKER_HOST",
        "DOCKER_CONTEXT",
        "DOCKER_CONFIG",
        "KUBERNETES_SERVICE_HOST",
        "KUBERNETES_SERVICE_PORT",
        "KUBERNETES_SERVICE_PORT_HTTPS",
        "ATHENA_KUBECTL_SERVICE_ACCOUNT_DIR",
        "ATHENA_KUBECTL_CONFIG_DIR",
        "SSL_CERT_FILE",
        "SSL_CERT_DIR",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "NO_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "no_proxy",
        "all_proxy",
        "XDG_RUNTIME_DIR",
    ] {
        if let Ok(value) = std::env::var(name) {
            environment.insert(name.to_owned(), value);
        }
    }
    environment
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_code_environment_preserves_prepared_runtime_without_platform_credentials() {
        let environment = user_code_process_environment_from([
            (OsString::from("PATH"), OsString::from("/opt/cuda/bin")),
            (
                OsString::from("LD_LIBRARY_PATH"),
                OsString::from("/opt/cuda/lib64"),
            ),
            (OsString::from("CUDA_HOME"), OsString::from("/opt/cuda")),
            (
                OsString::from("LOADEDMODULES"),
                OsString::from("cuda/12.8:gcc/14"),
            ),
            (
                OsString::from("ATHENA_COMPUTE_TOKEN"),
                OsString::from("compute-secret"),
            ),
            (
                OsString::from("OPENAI_API_KEY"),
                OsString::from("provider-secret"),
            ),
            (OsString::from("EXA_API_KEY"), OsString::from("web-secret")),
        ]);

        assert_eq!(
            environment.get("LD_LIBRARY_PATH").map(String::as_str),
            Some("/opt/cuda/lib64")
        );
        assert_eq!(
            environment.get("LOADEDMODULES").map(String::as_str),
            Some("cuda/12.8:gcc/14")
        );
        assert_eq!(
            environment.get("CUDA_HOME").map(String::as_str),
            Some("/opt/cuda")
        );
        assert!(!environment.contains_key("ATHENA_COMPUTE_TOKEN"));
        assert!(!environment.contains_key("OPENAI_API_KEY"));
        assert!(!environment.contains_key("EXA_API_KEY"));
    }

    #[test]
    fn repository_environment_is_an_explicit_allowlist() {
        assert!(repository_process_environment().keys().all(|name| matches!(
            name.as_str(),
            "HOME" | "LANG" | "LC_ALL" | "PATH" | "TMPDIR" | "USER"
        )));
    }

    #[test]
    fn git_environment_cannot_include_endpoint_or_provider_tokens() {
        assert!(git_process_environment()
            .keys()
            .all(|name| !protected_user_code_environment_name(name)));
    }

    #[test]
    fn host_tool_environment_is_bounded_to_tool_configuration() {
        assert!(host_tool_environment().keys().all(|name| {
            matches!(
                name.as_str(),
                "HOME"
                    | "LANG"
                    | "LC_ALL"
                    | "PATH"
                    | "TMPDIR"
                    | "USER"
                    | "KUBECONFIG"
                    | "DOCKER_HOST"
                    | "DOCKER_CONTEXT"
                    | "DOCKER_CONFIG"
                    | "KUBERNETES_SERVICE_HOST"
                    | "KUBERNETES_SERVICE_PORT"
                    | "KUBERNETES_SERVICE_PORT_HTTPS"
                    | "ATHENA_KUBECTL_SERVICE_ACCOUNT_DIR"
                    | "ATHENA_KUBECTL_CONFIG_DIR"
                    | "SSL_CERT_FILE"
                    | "SSL_CERT_DIR"
                    | "HTTP_PROXY"
                    | "HTTPS_PROXY"
                    | "NO_PROXY"
                    | "ALL_PROXY"
                    | "http_proxy"
                    | "https_proxy"
                    | "no_proxy"
                    | "all_proxy"
                    | "XDG_RUNTIME_DIR"
            )
        }));
    }
}
