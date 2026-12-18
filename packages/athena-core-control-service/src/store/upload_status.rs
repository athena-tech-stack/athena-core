//! Lifecycle status for durable artifact and code-bundle upload reservations.

use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UploadStatus {
    Pending,
    Promoting,
    Uploaded,
    Reused,
    Finalized,
    Abandoning,
    Abandoned,
}

impl UploadStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Promoting => "promoting",
            Self::Uploaded => "uploaded",
            Self::Reused => "reused",
            Self::Finalized => "finalized",
            Self::Abandoning => "abandoning",
            Self::Abandoned => "abandoned",
        }
    }

    pub const fn is_publishable(self) -> bool {
        matches!(self, Self::Uploaded | Self::Reused | Self::Finalized)
    }

    pub const fn is_active_reservation(self) -> bool {
        matches!(
            self,
            Self::Pending | Self::Promoting | Self::Uploaded | Self::Reused | Self::Finalized
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid upload status")]
pub struct InvalidUploadStatus;

impl FromStr for UploadStatus {
    type Err = InvalidUploadStatus;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "pending" => Ok(Self::Pending),
            "promoting" => Ok(Self::Promoting),
            "uploaded" => Ok(Self::Uploaded),
            "reused" => Ok(Self::Reused),
            "finalized" => Ok(Self::Finalized),
            "abandoning" => Ok(Self::Abandoning),
            "abandoned" => Ok(Self::Abandoned),
            _ => Err(InvalidUploadStatus),
        }
    }
}
