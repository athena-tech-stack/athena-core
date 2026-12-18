//! Shared process logging for both core and hosted control-plane binaries.

use std::fmt;

use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

#[derive(Default)]
struct JsonFieldVisitor {
    fields: Map<String, Value>,
}

impl JsonFieldVisitor {
    fn insert(&mut self, field: &Field, value: Value) {
        self.fields.insert(field.name().to_string(), value);
    }
}

impl Visit for JsonFieldVisitor {
    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, Value::Bool(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, Value::from(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, Value::String(value.to_string()));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.insert(field, Value::String(value.to_string()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, Value::String(format!("{value:?}")));
    }
}

struct GcpJsonFormatter;

impl<S, N> FormatEvent<S, N> for GcpJsonFormatter
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(
        &self,
        context: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut fields = Map::new();
        fields.insert(
            "timestamp".to_string(),
            Value::String(chrono::Utc::now().to_rfc3339()),
        );
        fields.insert(
            "severity".to_string(),
            Value::String(metadata.level().as_str().to_ascii_uppercase()),
        );
        fields.insert(
            "logger".to_string(),
            Value::String(metadata.target().to_string()),
        );
        if let Some(span) = context.lookup_current() {
            fields.insert("span".to_string(), Value::String(span.name().to_string()));
        }

        let mut visitor = JsonFieldVisitor::default();
        event.record(&mut visitor);
        if let Some(trace) = visitor.fields.remove("cloud_trace") {
            if trace.as_str().is_some_and(|value| !value.is_empty()) {
                fields.insert("logging.googleapis.com/trace".to_string(), trace);
            }
        }
        fields.extend(visitor.fields);
        writeln!(writer, "{}", Value::Object(fields))
    }
}

/// Development keeps readable console logs; every other environment emits
/// one structured JSON object per event, matching the former server contract.
pub fn init(
    config: &crate::config::LoggingConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let filter = EnvFilter::try_new(&config.filter_directive)?;
    let development = config.environment == crate::config::Environment::Development;
    if development {
        tracing_subscriber::registry()
            .with(filter)
            .with(tracing_subscriber::fmt::layer())
            .try_init()?;
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(
                tracing_subscriber::fmt::layer()
                    .event_format(GcpJsonFormatter)
                    .with_ansi(false),
            )
            .try_init()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn field_visitor_preserves_typed_values() {
        let mut visitor = JsonFieldVisitor::default();
        let field_set = tracing::field::FieldSet::new(
            &["status", "ok"],
            tracing::callsite::Identifier(&TEST_CALLSITE),
        );
        visitor.record_u64(&field_set.field("status").unwrap(), 200);
        visitor.record_bool(&field_set.field("ok").unwrap(), true);
        assert_eq!(visitor.fields["status"], 200);
        assert_eq!(visitor.fields["ok"], true);
    }

    struct TestCallsite;
    static TEST_CALLSITE: TestCallsite = TestCallsite;

    impl tracing::callsite::Callsite for TestCallsite {
        fn set_interest(&self, _interest: tracing::subscriber::Interest) {}

        fn metadata(&self) -> &tracing::Metadata<'_> {
            &TEST_METADATA
        }
    }

    static TEST_METADATA: tracing::Metadata<'static> = tracing::Metadata::new(
        "test",
        "test",
        tracing::Level::INFO,
        None,
        None,
        None,
        tracing::field::FieldSet::new(
            &["status", "ok"],
            tracing::callsite::Identifier(&TEST_CALLSITE),
        ),
        tracing::metadata::Kind::EVENT,
    );
}
