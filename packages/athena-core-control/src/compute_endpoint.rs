//! Durable lifecycle status for compute endpoints.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComputeEndpointStatus {
    Pending,
    Connected,
    Disconnected,
}

impl ComputeEndpointStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Connected => "connected",
            Self::Disconnected => "disconnected",
        }
    }
}

impl fmt::Display for ComputeEndpointStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid compute endpoint status")]
pub struct InvalidComputeEndpointStatus;

impl FromStr for ComputeEndpointStatus {
    type Err = InvalidComputeEndpointStatus;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "connected" => Ok(Self::Connected),
            "disconnected" => Ok(Self::Disconnected),
            _ => Err(InvalidComputeEndpointStatus),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_round_trips_wire_strings() {
        for status in [
            ComputeEndpointStatus::Pending,
            ComputeEndpointStatus::Connected,
            ComputeEndpointStatus::Disconnected,
        ] {
            assert_eq!(status.as_str().parse::<ComputeEndpointStatus>(), Ok(status));
        }
        assert!("revoked".parse::<ComputeEndpointStatus>().is_err());
    }
}
