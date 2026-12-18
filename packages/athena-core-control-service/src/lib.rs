// Let this crate's exported SQLx bridge use the same path internally and from
// the control and hosted API crates.
extern crate self as athena_core_control_service;

/// Compile-check a literal SQL projection while preserving an existing
/// FromRow target (including tuples, which SQLx's query_as! cannot name).
///
/// The discarded SQLx macro invocation is still expanded by SQLx, so it
/// checks the statement, bind count, bind types, and cached metadata at build
/// time. The returned QueryAs keeps the existing target mapping.
/// New named projections should use sqlx::query_as! directly instead.
#[macro_export]
macro_rules! query_as_checked {
    ($out:ty, $query:literal $(, $arg:expr)* $(,)?) => {{
        if false {
            let _ = ::sqlx::sqlx_macros::expand_query!(
                source = "WITH _athena_static_check AS (" + $query
                    + ") SELECT 1 AS \"checked!\"",
                args = [$($arg),*]
            );
        }
        // sqlx-static-boundary: query-as-static-bridge
        ::sqlx::query_as::<_, $out>($query)$(.bind($arg))*
    }};
    ($query:literal $(, $arg:expr)* $(,)?) => {{
        if false {
            let _ = ::sqlx::sqlx_macros::expand_query!(
                source = "WITH _athena_static_check AS (" + $query
                    + ") SELECT 1 AS \"checked!\"",
                args = [$($arg),*]
            );
        }
        // sqlx-static-boundary: query-as-static-bridge
        ::sqlx::query_as::<_, _>($query)$(.bind($arg))*
    }};
}

pub mod credential_rotation;
pub mod crypto;
mod event_payload_validation;
pub mod gate_wire;
pub mod store;
