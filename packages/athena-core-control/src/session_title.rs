//! Canonical Session title normalization shared by every transport.

use uuid::Uuid;

pub const MAX_SESSION_TITLE_CHARS: usize = 255;

const FRIENDLY_ADJECTIVES: &[&str] = &[
    "amber", "bold", "brave", "bright", "calm", "clever", "cool", "cosmic", "cozy", "crisp",
    "cubic", "daring", "deep", "eager", "epic", "fair", "fast", "fierce", "fleet", "fond", "brisk",
    "gentle", "glad", "golden", "grand", "happy", "hardy", "keen", "kind", "lively", "lucky",
    "merry", "mighty", "mint", "neat", "nimble", "noble", "plush", "polar", "proud", "quiet",
    "rapid", "rosy", "ruby", "sharp", "shiny", "silent", "sleek", "slim", "snowy", "solar",
    "sonic", "spry", "steady", "sunny", "sweet", "swift", "tidy", "vivid", "warm",
];

const FRIENDLY_ANIMALS: &[&str] = &[
    "ant", "ape", "bat", "bear", "bee", "bird", "bison", "cat", "cobra", "colt", "crab", "crane",
    "crow", "deer", "dog", "dove", "duck", "eagle", "eel", "elk", "falcon", "finch", "fish", "fox",
    "frog", "gecko", "goat", "goose", "hare", "hawk", "heron", "horse", "ibis", "jay", "kite",
    "koala", "lark", "lemur", "lion", "lynx", "mink", "moose", "newt", "orca", "otter", "owl",
    "panda", "pike", "pony", "puma", "quail", "raven", "robin", "seal", "shark", "sloth", "snail",
    "stork", "swan", "tiger",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SessionTitleError {
    #[error("session title must be non-empty")]
    Empty,
    #[error("session title must contain at most {MAX_SESSION_TITLE_CHARS} characters")]
    TooLong,
}

/// Trim surrounding whitespace, preserve explicit case, and enforce the
/// persistence-safe character bound.
pub fn normalize_session_title(value: &str) -> Result<String, SessionTitleError> {
    let title = value.trim();
    if title.is_empty() {
        return Err(SessionTitleError::Empty);
    }
    if title.chars().count() > MAX_SESSION_TITLE_CHARS {
        return Err(SessionTitleError::TooLong);
    }
    Ok(title.to_string())
}

/// Derive a stable, friendly fallback title from the Session identity.
///
/// The short hexadecimal discriminator keeps labels useful in large Session
/// lists without introducing randomness outside the atomic creation boundary.
pub fn default_session_title(session_id: Uuid) -> String {
    let bytes = session_id.as_bytes();
    let adjective_index =
        usize::from(u16::from_be_bytes([bytes[0], bytes[1]])) % FRIENDLY_ADJECTIVES.len();
    let animal_index =
        usize::from(u16::from_be_bytes([bytes[2], bytes[3]])) % FRIENDLY_ANIMALS.len();
    format!(
        "{}-{}-{:02x}{:02x}",
        FRIENDLY_ADJECTIVES[adjective_index], FRIENDLY_ANIMALS[animal_index], bytes[14], bytes[15],
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn title_is_trimmed_without_case_folding() {
        assert_eq!(
            normalize_session_title("  Candidate Search  ").unwrap(),
            "Candidate Search"
        );
        assert_eq!(
            normalize_session_title(&"é".repeat(MAX_SESSION_TITLE_CHARS)).unwrap(),
            "é".repeat(MAX_SESSION_TITLE_CHARS)
        );
    }

    #[test]
    fn blank_and_overlong_titles_are_rejected() {
        assert_eq!(
            normalize_session_title(" \n ").unwrap_err(),
            SessionTitleError::Empty
        );
        assert_eq!(
            normalize_session_title(&"x".repeat(MAX_SESSION_TITLE_CHARS + 1)).unwrap_err(),
            SessionTitleError::TooLong
        );
    }

    #[test]
    fn default_title_is_friendly_and_stable_for_the_session_identity() {
        let session_id =
            Uuid::parse_str("12345678-0000-4000-8000-00000000cafe").expect("Session UUID");

        let title = default_session_title(session_id);

        assert_eq!(title, "quiet-snail-cafe");
        assert_eq!(default_session_title(session_id), title);
        assert!(title.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        }));
        assert_eq!(normalize_session_title(&title).unwrap(), title);
    }
}
