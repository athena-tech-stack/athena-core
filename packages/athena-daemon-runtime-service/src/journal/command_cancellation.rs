//! Durable cancellation at the accepted-to-running command boundary.

use rusqlite::{params, Connection, OptionalExtension};

use super::{EndpointJournal, JournalError, JournalOperation, JournalResult};
use crate::journal::now_seconds;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommandStartDisposition {
    Started,
    AlreadyTerminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingCommandCancellationDisposition {
    CancelledNow,
    AlreadyCancelled,
    NotPending,
}

impl EndpointJournal {
    /// Atomically crosses the point of no return unless a durable cancellation
    /// already terminalized this still-queued command.
    pub(crate) async fn mark_command_running(
        &self,
        command_id: impl Into<String>,
    ) -> JournalResult<CommandStartDisposition> {
        self.send(|response| JournalOperation::MarkCommandRunning {
            command_id: command_id.into(),
            response,
        })
        .await
    }

    /// Install a complete cancellation result only while the target is still
    /// accepted. The completed command receipt is the restart-safe tombstone.
    pub(crate) async fn cancel_pending_command(
        &self,
        command_id: impl Into<String>,
        result_id: impl Into<String>,
        result_bytes: Vec<u8>,
    ) -> JournalResult<PendingCommandCancellationDisposition> {
        self.send(|response| JournalOperation::CancelPendingCommand {
            command_id: command_id.into(),
            result_id: result_id.into(),
            result_bytes,
            response,
        })
        .await
    }
}

pub(super) fn mark_running(
    connection: &Connection,
    command_id: &str,
) -> JournalResult<CommandStartDisposition> {
    let affected = connection.execute(
        "UPDATE command_receipts
         SET status = 'running'
         WHERE command_id = ?1 AND status IN ('accepted', 'running')",
        [command_id],
    )?;
    if affected == 1 {
        return Ok(CommandStartDisposition::Started);
    }
    let status = connection
        .query_row(
            "SELECT status FROM command_receipts WHERE command_id = ?1",
            [command_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    match status.as_deref() {
        Some("completed" | "acknowledged") => Ok(CommandStartDisposition::AlreadyTerminal),
        Some(status) => Err(JournalError::IdentityConflict(format!(
            "command {command_id} cannot enter running state from {status}"
        ))),
        None => Err(JournalError::IdentityConflict(format!(
            "unknown command {command_id}"
        ))),
    }
}

pub(super) fn cancel_pending(
    connection: &mut Connection,
    command_id: &str,
    result_id: &str,
    result_bytes: &[u8],
) -> JournalResult<PendingCommandCancellationDisposition> {
    if result_id.is_empty() || result_bytes.is_empty() {
        return Err(JournalError::IdentityConflict(
            "cancelled command requires its stable result".to_owned(),
        ));
    }
    let transaction = connection.transaction()?;
    let existing = transaction
        .query_row(
            "SELECT status, result_id, result_bytes
             FROM command_receipts WHERE command_id = ?1",
            [command_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((status, stored_result_id, stored_result_bytes)) = existing else {
        transaction.commit()?;
        return Ok(PendingCommandCancellationDisposition::NotPending);
    };
    if status == "accepted" {
        transaction.execute(
            "UPDATE command_receipts
             SET status = 'completed', result_id = ?2, result_bytes = ?3,
                 completed_at = COALESCE(completed_at, ?4)
             WHERE command_id = ?1 AND status = 'accepted'",
            params![command_id, result_id, result_bytes, now_seconds()],
        )?;
        transaction.commit()?;
        return Ok(PendingCommandCancellationDisposition::CancelledNow);
    }
    let already_cancelled = matches!(status.as_str(), "completed" | "acknowledged")
        && stored_result_id.as_deref() == Some(result_id)
        && stored_result_bytes.as_deref() == Some(result_bytes);
    transaction.commit()?;
    Ok(if already_cancelled {
        PendingCommandCancellationDisposition::AlreadyCancelled
    } else {
        PendingCommandCancellationDisposition::NotPending
    })
}
