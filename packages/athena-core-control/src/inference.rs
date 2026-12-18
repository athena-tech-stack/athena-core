//! Thinking controls advertised by an inference route.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingChoice {
    Effort(String),
    BudgetTokens(u32),
}

pub fn validate_thinking_options(
    adapter: &str,
    options: &[ThinkingChoice],
) -> Result<(), &'static str> {
    let mut seen = HashSet::new();
    for option in options {
        match option {
            ThinkingChoice::Effort(name) if name.is_empty() || name.trim() != name => {
                return Err("thinking effort must be a nonblank canonical name")
            }
            ThinkingChoice::BudgetTokens(tokens)
                if adapter != "anthropic_messages" || !(1024..64000).contains(tokens) =>
            {
                return Err("token budgets require Anthropic Messages and 1024 to 63999 tokens")
            }
            _ => {}
        }
        if !seen.insert(option) {
            return Err("thinking options contain a duplicate");
        }
        if std::mem::discriminant(&options[0]) != std::mem::discriminant(option) {
            return Err("a route can advertise only one kind of thinking control");
        }
    }
    Ok(())
}

/// The first advertised choice is the route default. Empty routes send no control.
pub fn select_thinking(
    options: &[ThinkingChoice],
    requested: Option<&ThinkingChoice>,
) -> Result<Option<ThinkingChoice>, &'static str> {
    match requested {
        Some(value) if !options.contains(value) => {
            Err("route does not advertise this thinking choice")
        }
        Some(value) => Ok(Some(value.clone())),
        None => Ok(options.first().cloned()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn route_controls_are_exclusive_and_selection_uses_advertised_order() {
        let low = ThinkingChoice::Effort("low".into());
        let high = ThinkingChoice::Effort("high".into());
        let budget = ThinkingChoice::BudgetTokens(4096);
        let options = [high.clone(), low.clone()];
        assert_eq!(select_thinking(&options, None), Ok(Some(high.clone())));
        assert_eq!(select_thinking(&options, Some(&low)), Ok(Some(low.clone())));
        assert_eq!(select_thinking(&[], None), Ok(None));
        assert!(select_thinking(&[], Some(&low)).is_err());
        assert!(
            validate_thinking_options("anthropic_messages", &[low.clone(), budget.clone()])
                .is_err()
        );
        assert!(validate_thinking_options("openai_responses", &[budget]).is_err());
        assert!(
            validate_thinking_options("openai_chat_completions", &[high.clone(), high]).is_err()
        );
    }
}
