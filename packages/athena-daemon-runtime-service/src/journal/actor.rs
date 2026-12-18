use std::fs::File;

use rusqlite::{params, Connection};
use tokio::sync::mpsc;

use super::{
    accept_command, acknowledge_command, adopt_process_generation, begin_launch,
    command_cancellation, complete_command, enqueue_event, mark_launch_cleaned,
    mark_launch_running, now_seconds, process_sessions, prune, record_connection, record_resource,
    recover, retire_command, JournalError, JournalOperation,
};

pub(super) fn run_actor(
    connection: &mut Connection,
    mut receiver: mpsc::Receiver<JournalOperation>,
    _lock: File,
) {
    while let Some(command) = receiver.blocking_recv() {
        match command {
            JournalOperation::RecordConnection { fact, response } => {
                let _ = response.send(record_connection(connection, fact));
            }
            JournalOperation::ClearTransportSession { response } => {
                let result = connection
                    .execute(
                        "UPDATE endpoint_connection
                         SET transport_session_id = NULL, updated_at = ?1
                         WHERE singleton = 1",
                        [now_seconds()],
                    )
                    .map(|_| ())
                    .map_err(JournalError::from);
                let _ = response.send(result);
            }
            JournalOperation::AdoptProcessGeneration { fact, response } => {
                let _ = response.send(adopt_process_generation(connection, fact));
            }
            JournalOperation::AcceptCommand {
                command_id,
                digest,
                endpoint_id,
                connection_generation,
                response,
            } => {
                let _ = response.send(accept_command(
                    connection,
                    &command_id,
                    &digest,
                    &endpoint_id,
                    connection_generation,
                ));
            }
            JournalOperation::CompleteCommand {
                command_id,
                result_id,
                result_bytes,
                response,
            } => {
                let _ = response.send(complete_command(
                    connection,
                    &command_id,
                    &result_id,
                    &result_bytes,
                ));
            }
            JournalOperation::MarkCommandRunning {
                command_id,
                response,
            } => {
                let _ = response.send(command_cancellation::mark_running(connection, &command_id));
            }
            JournalOperation::CancelPendingCommand {
                command_id,
                result_id,
                result_bytes,
                response,
            } => {
                let _ = response.send(command_cancellation::cancel_pending(
                    connection,
                    &command_id,
                    &result_id,
                    &result_bytes,
                ));
            }
            JournalOperation::AcknowledgeCommand {
                command_id,
                result_id,
                response,
            } => {
                let _ = response.send(acknowledge_command(connection, &command_id, &result_id));
            }
            JournalOperation::RetireCommand {
                command_id,
                response,
            } => {
                let _ = response.send(retire_command(connection, &command_id));
            }
            JournalOperation::BeginProcessSession {
                process_session_id,
                tty,
                response,
            } => {
                let _ = response.send(process_sessions::begin(
                    connection,
                    &process_session_id,
                    tty,
                ));
            }
            JournalOperation::RecordProcessSessionRunning {
                process_session_id,
                pid,
                process_start_id,
                process_group_id,
                response,
            } => {
                let _ = response.send(process_sessions::record_running(
                    connection,
                    &process_session_id,
                    pid,
                    &process_start_id,
                    process_group_id,
                ));
            }
            JournalOperation::RecordProcessSessionTerminal {
                process_session_id,
                state,
                final_output,
                original_output_bytes,
                omitted_output_bytes,
                truncated,
                exit_code,
                terminal_command_id,
                response,
            } => {
                let _ = response.send(process_sessions::record_terminal(
                    connection,
                    &process_session_id,
                    &state,
                    &final_output,
                    original_output_bytes,
                    omitted_output_bytes,
                    truncated,
                    exit_code,
                    terminal_command_id.as_deref(),
                ));
            }
            JournalOperation::ForgetProcessSession {
                process_session_id,
                response,
            } => {
                let _ = response.send(process_sessions::forget(connection, &process_session_id));
            }
            JournalOperation::BeginLaunch { intent, response } => {
                let _ = response.send(begin_launch(connection, intent));
            }
            JournalOperation::RecordResource { resource, response } => {
                let _ = response.send(record_resource(connection, resource));
            }
            JournalOperation::LaunchRunning {
                resource_id,
                response,
            } => {
                let _ = response.send(mark_launch_running(connection, &resource_id));
            }
            JournalOperation::LaunchCleaned {
                resource_id,
                response,
            }
            | JournalOperation::ResourceCleaned {
                resource_id,
                response,
            } => {
                let _ = response.send(mark_launch_cleaned(connection, &resource_id));
            }
            JournalOperation::EnqueueEvent {
                event_id,
                digest,
                event_kind,
                attempt_id,
                event_bytes,
                response,
            } => {
                let _ = response.send(enqueue_event(
                    connection,
                    &event_id,
                    &digest,
                    &event_kind,
                    &attempt_id,
                    &event_bytes,
                ));
            }
            JournalOperation::AcknowledgeEvent { event_id, response } => {
                let result = connection
                    .execute(
                        "UPDATE delivery_outbox
                         SET status = 'acknowledged', acknowledged_at = ?2
                         WHERE event_id = ?1",
                        params![event_id, now_seconds()],
                    )
                    .map(|_| ())
                    .map_err(JournalError::from);
                let _ = response.send(result);
            }
            JournalOperation::PendingEventCount { response } => {
                let result = connection
                    .query_row(
                        "SELECT count(*) FROM delivery_outbox WHERE status = 'pending'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .map(|count| u32::try_from(count).unwrap_or(u32::MAX))
                    .map_err(JournalError::from);
                let _ = response.send(result);
            }
            JournalOperation::Recover { response } => {
                let _ = response.send(recover(connection));
            }
            JournalOperation::Prune { response } => {
                let _ = response.send(prune(connection));
            }
            JournalOperation::Shutdown => return,
        }
    }
}
