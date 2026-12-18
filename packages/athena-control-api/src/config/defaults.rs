//! Embedded setting defaults, also consumed by the repository's configuration renderer.
//! Parsing and conditional requirements remain in the typed configuration owners.

use std::{collections::HashMap, str::FromStr, sync::LazyLock};

#[derive(serde::Deserialize)]
struct Catalog {
    shared: HashMap<String, String>,
    core: HashMap<String, String>,
    development: HashMap<String, String>,
    oidc_provider: OidcProviderDefaults,
}

#[derive(serde::Deserialize)]
pub struct OidcProviderDefaults {
    pub scopes: Vec<String>,
    pub auto_link_verified_email: bool,
}

static CATALOG: LazyLock<Catalog> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../../config/defaults.json"))
        .expect("embedded configuration defaults must be valid")
});

static VALUES: LazyLock<HashMap<String, String>> = LazyLock::new(|| {
    let groups = [&CATALOG.shared, &CATALOG.core, &CATALOG.development];
    let mut values = HashMap::new();
    for group in groups {
        for (name, value) in group {
            assert!(
                values.insert(name.clone(), value.clone()).is_none(),
                "duplicate setting default"
            );
        }
    }
    values
});

pub fn lookup(name: &str) -> Option<&'static str> {
    VALUES.get(name).map(String::as_str)
}

pub fn oidc_provider() -> &'static OidcProviderDefaults {
    &CATALOG.oidc_provider
}

pub fn value<T: FromStr>(name: &str) -> T {
    VALUES
        .get(name)
        .unwrap_or_else(|| panic!("missing embedded default for {name}"))
        .parse()
        .unwrap_or_else(|_| panic!("invalid embedded default for {name}"))
}
