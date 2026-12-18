//! Runner-owned evidence. Adapters decide lifecycle; diagnostics never change failure semantics.
use crate::endpoint_runtime::EndpointApplicationError;

pub(crate) const RECORD_LIMIT: usize = 64 * 1024;
pub(crate) const LOG_LIMIT: usize = 2048;
const MESSAGE_LIMIT: usize = 8 * 1024;

fn redact(mut text: String, secrets: &[String]) -> String {
    let mut fragments: Vec<_> = secrets
        .iter()
        .flat_map(|secret| secret.lines())
        .filter(|part| !part.is_empty())
        .collect();
    fragments.sort_by_key(|part| std::cmp::Reverse(part.len()));
    for fragment in fragments {
        text = text.replace(fragment, "[REDACTED]");
    }
    static CREDENTIALS: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(
        r#"(?i)(bearer\s+|(?:token|password|secret|api[_-]?key)[\"'\s]*[:=][\"'\s]*)([^\s\"',;]+)"#,
    ).expect("static credential pattern")
    });
    CREDENTIALS
        .replace_all(&text, "${1}[REDACTED]")
        .into_owned()
}

// Both whole messages and streaming records redact before retaining a bounded excerpt.
pub(crate) fn safe_text(text: &str, secrets: &[String], limit: usize) -> String {
    bounded(&redact(text.to_owned(), secrets), limit)
}

fn bounded(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    const MARKER: &str = "[truncated]\n";
    if limit < MARKER.len() {
        return String::new();
    }
    let mut start = text.len().saturating_sub(limit - MARKER.len());
    while !text.is_char_boundary(start) {
        start += 1;
    }
    format!("{MARKER}{}", &text[start..])
}

#[derive(Default)]
pub(crate) struct LogTail {
    record: Vec<u8>,
    oversized: bool,
    tail: String,
}
impl LogTail {
    pub(crate) fn push(&mut self, bytes: &[u8], secrets: &[String]) {
        for byte in bytes {
            if !self.oversized {
                if self.record.len() == RECORD_LIMIT {
                    self.record.clear();
                    self.oversized = true;
                } else {
                    self.record.push(*byte);
                }
            }
            if *byte == b'\n' {
                self.flush(secrets);
            }
        }
    }
    fn flush(&mut self, secrets: &[String]) {
        let safe = if self.oversized {
            "[oversized log record omitted]\n".to_owned()
        } else {
            safe_text(&String::from_utf8_lossy(&self.record), secrets, LOG_LIMIT)
        };
        self.tail.push_str(&safe);
        self.tail = bounded(&self.tail, LOG_LIMIT);
        self.record.clear();
        self.oversized = false;
    }
    pub(crate) fn finish(mut self, secrets: &[String]) -> String {
        if !self.record.is_empty() || self.oversized {
            self.flush(secrets);
        }
        self.tail
    }
}

#[derive(Default)]
pub(crate) struct AttemptDiagnostics {
    resource: String,
    evidence: Vec<(String, String)>,
}
impl AttemptDiagnostics {
    pub(crate) fn new(resource: impl AsRef<str>, secrets: &[String]) -> Self {
        Self {
            resource: safe_text(resource.as_ref(), secrets, 512),
            evidence: Vec::new(),
        }
    }
    pub(crate) fn record(&mut self, label: &str, text: &str, secrets: &[String]) {
        // Adapters also bound collection counts. This is a final retention guard.
        if self.evidence.len() < 64 && !text.trim().is_empty() {
            self.evidence.push((
                safe_text(label, secrets, 128),
                safe_text(text.trim(), secrets, LOG_LIMIT),
            ));
        }
    }
    pub(crate) fn unavailable(&mut self, reason: &str, secrets: &[String]) {
        self.record("Diagnostics unavailable", reason, secrets);
    }
    pub(crate) fn project(
        self,
        mut error: EndpointApplicationError,
        secrets: &[String],
    ) -> EndpointApplicationError {
        let mut message = safe_text(&error.message, secrets, LOG_LIMIT);
        if !self.resource.is_empty() {
            message.push_str("\nResource: ");
            message.push_str(&self.resource);
        }
        // Reserve a share for every observation so early verbose state cannot
        // erase later worker logs or collection failures.
        let budget = MESSAGE_LIMIT.saturating_sub(message.len()) / self.evidence.len().max(1);
        for (label, text) in self.evidence {
            let label = bounded(&label, budget / 3);
            message.push('\n');
            message.push_str(&label);
            message.push_str(": ");
            message.push_str(&bounded(&text, budget.saturating_sub(label.len() + 3)));
        }
        error.message = message;
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projection_bounds_all_fields_without_losing_late_evidence_or_failure_semantics() {
        let mut evidence = AttemptDiagnostics::new("resource", &[]);
        for _ in 0..60 {
            evidence.record(&"界".repeat(200), &"é".repeat(5000), &[]);
        }
        evidence.record("worker logs", "final worker error", &[]);
        evidence.unavailable("logs forbidden", &[]);
        let mut original = EndpointApplicationError::known_unavailable(
            "original_code",
            "original message token=hidden",
        );
        original.certainty = athena_core_control::FailureCertainty::Unknown;
        let error = evidence.project(original.clone(), &[]);
        assert!(error.message.len() <= MESSAGE_LIMIT);
        assert!(error.message.contains("final worker error"));
        assert!(error.message.contains("logs forbidden"));
        assert!(!error.message.contains("hidden"));
        assert_eq!(error.code, original.code);
        assert_eq!(error.kind, original.kind);
        assert_eq!(error.certainty, original.certainty);
        assert_eq!(error.retryable, original.retryable);
    }
}
