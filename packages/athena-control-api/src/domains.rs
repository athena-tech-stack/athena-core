#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DomainModule {
    pub name: &'static str,
    pub rust_module: &'static str,
    pub owns: &'static [&'static str],
}

pub fn domain_modules() -> &'static [DomainModule] {
    DOMAIN_MODULES
}

pub const DOMAIN_MODULES: &[DomainModule] = &[
    DomainModule {
        name: "auth",
        rust_module: "athena_control_api::auth",
        owns: &["API identity", "daemon/runtime credential policy"],
    },
    DomainModule {
        name: "sessions",
        rust_module: "athena_control_api::session_api",
        owns: &[
            "session lifecycle",
            "transcript status",
            "directive admission",
        ],
    },
    DomainModule {
        name: "runs",
        rust_module: "athena_control_api::run_api",
        owns: &["run launch", "run lifecycle", "run projection API"],
    },
    DomainModule {
        name: "workflows",
        rust_module: "athena_core_control::workflow_model",
        owns: &[
            "workflow policy",
            "launch policy",
            "config injection boundaries",
        ],
    },
    DomainModule {
        name: "gates",
        rust_module: "athena_core_control::gates",
        owns: &["gate policy", "gate state", "gate wake causes"],
    },
    DomainModule {
        name: "runtime",
        rust_module: "athena_control_api::runtime",
        owns: &["runtime/gateway integration", "worker task application"],
    },
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn core_product_domains_are_present() {
        let names: Vec<_> = domain_modules().iter().map(|domain| domain.name).collect();
        for required in ["auth", "sessions", "runs", "workflows", "gates", "runtime"] {
            assert!(names.contains(&required));
        }
    }
}
