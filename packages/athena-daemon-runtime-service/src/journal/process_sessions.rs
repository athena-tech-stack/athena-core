//! Endpoint-local process-session ownership and terminal projection journal.

use rusqlite::{params, Connection, OptionalExtension};

use super::{EndpointJournal, JournalError, JournalOperation, JournalResult};
use crate::journal::now_seconds;

/// Endpoint-local ownership and bounded terminal output for one interactive
/// process session. This never crosses the server recovery protocol: a fresh
/// daemon verifies and reaps any surviving process before accepting work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EndpointProcessSession {
    pub process_session_id: String,
    pub state: String,
    pub pid: Option<u32>,
    pub process_start_id: Option<String>,
    pub process_group_id: Option<i32>,
    pub tty: bool,
    pub final_output: Vec<u8>,
    pub original_output_bytes: u64,
    pub omitted_output_bytes: u64,
    pub truncated: bool,
    pub exit_code: Option<i32>,
    pub terminal_command_id: Option<String>,
    pub created_at: i64,
}

impl EndpointJournal {
    pub async fn begin_process_session(
        &self,
        process_session_id: impl Into<String>,
        tty: bool,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::BeginProcessSession {
            process_session_id: process_session_id.into(),
            tty,
            response,
        })
        .await
    }

    pub async fn record_process_session_running(
        &self,
        process_session_id: impl Into<String>,
        pid: u32,
        process_start_id: impl Into<String>,
        process_group_id: i32,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::RecordProcessSessionRunning {
            process_session_id: process_session_id.into(),
            pid,
            process_start_id: process_start_id.into(),
            process_group_id,
            response,
        })
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_process_session_terminal(
        &self,
        process_session_id: impl Into<String>,
        state: impl Into<String>,
        final_output: Vec<u8>,
        original_output_bytes: u64,
        omitted_output_bytes: u64,
        truncated: bool,
        exit_code: Option<i32>,
        terminal_command_id: Option<String>,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::RecordProcessSessionTerminal {
            process_session_id: process_session_id.into(),
            state: state.into(),
            final_output,
            original_output_bytes,
            omitted_output_bytes,
            truncated,
            exit_code,
            terminal_command_id,
            response,
        })
        .await
    }

    pub async fn forget_process_session(
        &self,
        process_session_id: impl Into<String>,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::ForgetProcessSession {
            process_session_id: process_session_id.into(),
            response,
        })
        .await
    }
}

pub(super) fn begin(
    connection: &Connection,
    process_session_id: &str,
    tty: bool,
) -> JournalResult<()> {
    let timestamp = now_seconds();
    let existing = connection
        .query_row(
            "SELECT tty FROM process_sessions WHERE process_session_id = ?1",
            [process_session_id],
            |row| row.get::<_, bool>(0),
        )
        .optional()?;
    if let Some(existing_tty) = existing {
        if existing_tty != tty {
            return Err(JournalError::IdentityConflict(format!(
                "process session {process_session_id} changed terminal mode"
            )));
        }
        return Ok(());
    }
    connection.execute(
        "INSERT INTO process_sessions (
             process_session_id, state, tty, created_at, updated_at
         ) VALUES (?1, 'starting', ?2, ?3, ?3)",
        params![process_session_id, tty, timestamp],
    )?;
    Ok(())
}

pub(super) fn record_running(
    connection: &Connection,
    process_session_id: &str,
    pid: u32,
    process_start_id: &str,
    process_group_id: i32,
) -> JournalResult<()> {
    let pid = i64::from(pid);
    let affected = connection.execute(
        "UPDATE process_sessions
         SET state = 'running', pid = ?2, process_start_id = ?3,
             process_group_id = ?4, updated_at = ?5
         WHERE process_session_id = ?1 AND state IN ('starting', 'running')
           AND (pid IS NULL OR (
               pid = ?2 AND process_start_id = ?3 AND process_group_id = ?4
           ))",
        params![
            process_session_id,
            pid,
            process_start_id,
            process_group_id,
            now_seconds(),
        ],
    )?;
    if affected == 0 {
        return Err(JournalError::IdentityConflict(format!(
            "process session {process_session_id} cannot record its running identity"
        )));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn record_terminal(
    connection: &Connection,
    process_session_id: &str,
    state: &str,
    final_output: &[u8],
    original_output_bytes: u64,
    omitted_output_bytes: u64,
    truncated: bool,
    exit_code: Option<i32>,
    terminal_command_id: Option<&str>,
) -> JournalResult<()> {
    if !matches!(state, "exited" | "terminated" | "lost") {
        return Err(JournalError::IdentityConflict(format!(
            "process session {process_session_id} has invalid terminal state {state}"
        )));
    }
    let original_output_bytes = i64::try_from(original_output_bytes).map_err(|_| {
        JournalError::IdentityConflict("process output byte count exceeds SQLite i64".to_owned())
    })?;
    let omitted_output_bytes = i64::try_from(omitted_output_bytes).map_err(|_| {
        JournalError::IdentityConflict("process omitted byte count exceeds SQLite i64".to_owned())
    })?;
    let affected = connection.execute(
        "UPDATE process_sessions
         SET state = ?2, final_output = ?3, original_output_bytes = ?4,
             omitted_output_bytes = ?5, truncated = ?6, exit_code = ?7,
             terminal_command_id = COALESCE(terminal_command_id, ?8),
             updated_at = ?9
         WHERE process_session_id = ?1",
        params![
            process_session_id,
            state,
            final_output,
            original_output_bytes,
            omitted_output_bytes,
            truncated,
            exit_code,
            terminal_command_id,
            now_seconds(),
        ],
    )?;
    if affected == 0 {
        return Err(JournalError::IdentityConflict(format!(
            "unknown process session {process_session_id}"
        )));
    }
    Ok(())
}

pub(super) fn forget(connection: &Connection, process_session_id: &str) -> JournalResult<()> {
    connection.execute(
        "DELETE FROM process_sessions WHERE process_session_id = ?1",
        [process_session_id],
    )?;
    Ok(())
}

pub(super) fn recover(connection: &Connection) -> JournalResult<Vec<EndpointProcessSession>> {
    let mut statement = connection.prepare(
        "SELECT process_session_id, state, pid, process_start_id,
                process_group_id, tty, final_output, original_output_bytes,
                omitted_output_bytes, truncated, exit_code,
                terminal_command_id, created_at
         FROM process_sessions ORDER BY created_at, process_session_id",
    )?;
    let sessions = statement
        .query_map([], |row| {
            let pid = row
                .get::<_, Option<i64>>(2)?
                .map(|value| u32::try_from(value).map_err(|_| rusqlite::Error::InvalidQuery))
                .transpose()?;
            let original_output_bytes =
                u64::try_from(row.get::<_, i64>(7)?).map_err(|_| rusqlite::Error::InvalidQuery)?;
            let omitted_output_bytes =
                u64::try_from(row.get::<_, i64>(8)?).map_err(|_| rusqlite::Error::InvalidQuery)?;
            Ok(EndpointProcessSession {
                process_session_id: row.get(0)?,
                state: row.get(1)?,
                pid,
                process_start_id: row.get(3)?,
                process_group_id: row.get(4)?,
                tty: row.get(5)?,
                final_output: row.get(6)?,
                original_output_bytes,
                omitted_output_bytes,
                truncated: row.get(9)?,
                exit_code: row.get(10)?,
                terminal_command_id: row.get(11)?,
                created_at: row.get(12)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(sessions)
}
