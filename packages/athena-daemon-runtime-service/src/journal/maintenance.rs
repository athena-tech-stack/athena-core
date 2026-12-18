use super::*;

// Version 3 retires pre-V25 local-journal protobuf migrations and local-journal
// Kubernetes ownership (Kubernetes Jobs are control-plane supervised).
const JOURNAL_FORMAT_VERSION: i32 = 3;

const V3_SCHEMA_SQL: &str = "
    CREATE TABLE IF NOT EXISTS endpoint_connection (
        singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
        endpoint_id TEXT NOT NULL,
        boot_id TEXT NOT NULL,
        connection_generation INTEGER NOT NULL CHECK (connection_generation > 0),
        transport_session_id TEXT,
        role TEXT NOT NULL CHECK (role IN ('sync', 'runner')),
        updated_at INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS command_receipts (
        command_id TEXT PRIMARY KEY,
        digest TEXT NOT NULL,
        endpoint_id TEXT NOT NULL,
        connection_generation INTEGER NOT NULL CHECK (connection_generation > 0),
        status TEXT NOT NULL CHECK (status IN ('accepted', 'running', 'completed', 'acknowledged')),
        result_id TEXT,
        result_bytes BLOB,
        accepted_at INTEGER NOT NULL,
        completed_at INTEGER,
        acknowledged_at INTEGER
    );

    CREATE TABLE IF NOT EXISTS process_sessions (
        process_session_id TEXT PRIMARY KEY,
        state TEXT NOT NULL CHECK (state IN (
            'starting', 'running', 'outcome_unknown',
            'exited', 'terminated', 'lost'
        )),
        pid INTEGER,
        process_start_id TEXT,
        process_group_id INTEGER,
        tty INTEGER NOT NULL CHECK (tty IN (0, 1)),
        final_output BLOB NOT NULL DEFAULT X'',
        original_output_bytes INTEGER NOT NULL DEFAULT 0,
        omitted_output_bytes INTEGER NOT NULL DEFAULT 0,
        truncated INTEGER NOT NULL DEFAULT 0 CHECK (truncated IN (0, 1)),
        exit_code INTEGER,
        terminal_command_id TEXT UNIQUE,
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        CHECK (
            (pid IS NULL AND process_start_id IS NULL AND process_group_id IS NULL)
            OR
            (pid > 0 AND length(process_start_id) > 0 AND process_group_id > 0)
        )
    );

    CREATE TABLE IF NOT EXISTS managed_resources (
        resource_id TEXT PRIMARY KEY,
        owner_json TEXT NOT NULL,
        execution_generation INTEGER NOT NULL CHECK (execution_generation > 0),
        resource_kind TEXT NOT NULL CHECK (resource_kind IN ('process', 'docker')),
        identity_json TEXT NOT NULL,
        cleanup_required INTEGER NOT NULL CHECK (cleanup_required IN (0, 1)),
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
    );

    CREATE TABLE IF NOT EXISTS launch_intents (
        resource_id TEXT PRIMARY KEY,
        owner_json TEXT NOT NULL,
        execution_generation INTEGER NOT NULL CHECK (execution_generation > 0),
        resource_kind TEXT NOT NULL CHECK (resource_kind IN ('process', 'docker')),
        resource_name TEXT,
        docker_host TEXT,
        state TEXT NOT NULL CHECK (state IN ('launching', 'created', 'running', 'cleaned')),
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL,
        CHECK (
            (resource_kind = 'process' AND resource_name IS NULL AND docker_host IS NULL)
            OR
            (resource_kind = 'docker' AND length(resource_name) > 0 AND length(docker_host) > 0)
        )
    );

    CREATE TABLE IF NOT EXISTS delivery_outbox (
        event_id TEXT PRIMARY KEY,
        digest TEXT NOT NULL,
        event_kind TEXT NOT NULL,
        attempt_id TEXT NOT NULL,
        event_bytes BLOB NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'acknowledged')),
        persisted_at INTEGER NOT NULL,
        acknowledged_at INTEGER
    );
";

pub(super) fn create_private_directory(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
}

pub(super) fn open_connection(path: &Path) -> JournalResult<Connection> {
    let mut connection = Connection::open(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    let version: i32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if !(0..=JOURNAL_FORMAT_VERSION).contains(&version) {
        return Err(JournalError::Upgrade(format!(
            "unsupported journal format version {version}; expected {JOURNAL_FORMAT_VERSION}"
        )));
    }
    connection.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA synchronous = FULL;
         PRAGMA foreign_keys = ON;
         PRAGMA busy_timeout = 5000;",
    )?;
    if version == JOURNAL_FORMAT_VERSION {
        return Ok(connection);
    }

    if version == 2 {
        upgrade_drained_v2(&mut connection)?;
        return Ok(connection);
    }

    let existing_tables: i64 = connection.query_row(
        "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |row| row.get(0),
    )?;
    if version == 1 || existing_tables > 0 {
        return Err(JournalError::Upgrade(format!(
            "pre-V25 local endpoint journal (format version {version}) is no longer supported; \
             drain previous work and remove {} to start fresh",
            DATABASE_FILE
        )));
    }

    let transaction = connection.transaction()?;
    transaction.execute_batch(V3_SCHEMA_SQL)?;
    transaction.pragma_update(None, "user_version", JOURNAL_FORMAT_VERSION)?;
    transaction.commit()?;
    Ok(connection)
}

fn upgrade_drained_v2(connection: &mut Connection) -> JournalResult<()> {
    let transaction = connection.transaction()?;
    let pending_commands: i64 = transaction.query_row(
        "SELECT count(*) FROM command_receipts WHERE status != 'acknowledged'",
        [],
        |row| row.get(0),
    )?;
    let pending_events: i64 = transaction.query_row(
        "SELECT count(*) FROM delivery_outbox WHERE status != 'acknowledged'",
        [],
        |row| row.get(0),
    )?;
    let active_process_sessions: i64 = transaction.query_row(
        "SELECT count(*) FROM process_sessions WHERE state IN ('starting', 'running', 'outcome_unknown')",
        [],
        |row| row.get(0),
    )?;
    let uncleaned_resources: i64 = transaction.query_row(
        "SELECT count(*) FROM managed_resources WHERE cleanup_required = 1",
        [],
        |row| row.get(0),
    )?;
    let active_launches: i64 = transaction.query_row(
        "SELECT count(*) FROM launch_intents WHERE state != 'cleaned'",
        [],
        |row| row.get(0),
    )?;
    if pending_commands > 0
        || pending_events > 0
        || active_process_sessions > 0
        || uncleaned_resources > 0
        || active_launches > 0
    {
        return Err(JournalError::Upgrade(format!(
            "local endpoint journal v2 has undrained work \
             (commands={pending_commands}, events={pending_events}, \
              process_sessions={active_process_sessions}, resources={uncleaned_resources}, \
              launches={active_launches}); drain previous work or remove {} before upgrading to v{JOURNAL_FORMAT_VERSION}",
            DATABASE_FILE
        )));
    }

    transaction.execute_batch(
        "DROP TABLE managed_resources;
         DROP TABLE launch_intents;
         CREATE TABLE managed_resources (
             resource_id TEXT PRIMARY KEY,
             owner_json TEXT NOT NULL,
             execution_generation INTEGER NOT NULL CHECK (execution_generation > 0),
             resource_kind TEXT NOT NULL CHECK (resource_kind IN ('process', 'docker')),
             identity_json TEXT NOT NULL,
             cleanup_required INTEGER NOT NULL CHECK (cleanup_required IN (0, 1)),
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL
         );
         CREATE TABLE launch_intents (
             resource_id TEXT PRIMARY KEY,
             owner_json TEXT NOT NULL,
             execution_generation INTEGER NOT NULL CHECK (execution_generation > 0),
             resource_kind TEXT NOT NULL CHECK (resource_kind IN ('process', 'docker')),
             resource_name TEXT,
             docker_host TEXT,
             state TEXT NOT NULL CHECK (state IN ('launching', 'created', 'running', 'cleaned')),
             created_at INTEGER NOT NULL,
             updated_at INTEGER NOT NULL,
             CHECK (
                 (resource_kind = 'process' AND resource_name IS NULL AND docker_host IS NULL)
                 OR
                 (resource_kind = 'docker' AND length(resource_name) > 0 AND length(docker_host) > 0)
             )
         );",
    )?;
    transaction.pragma_update(None, "user_version", JOURNAL_FORMAT_VERSION)?;
    transaction.commit()?;
    Ok(())
}

pub(super) fn prune(connection: &mut Connection) -> JournalResult<()> {
    let cutoff = now_seconds() - RETENTION_SECONDS;
    let transaction = connection.transaction()?;
    transaction.execute(
        "DELETE FROM process_sessions
         WHERE state IN ('exited', 'terminated', 'lost')
           AND (
               terminal_command_id IN (
                   SELECT command_id FROM command_receipts
                   WHERE status = 'acknowledged' AND acknowledged_at < ?1
               )
               OR (terminal_command_id IS NULL AND updated_at < ?1)
           )",
        [cutoff],
    )?;
    transaction.execute(
        "DELETE FROM command_receipts
         WHERE status = 'acknowledged' AND acknowledged_at < ?1",
        [cutoff],
    )?;
    transaction.execute(
        "DELETE FROM delivery_outbox
         WHERE status = 'acknowledged' AND acknowledged_at < ?1",
        [cutoff],
    )?;
    transaction.execute(
        "DELETE FROM managed_resources
         WHERE cleanup_required = 0 AND updated_at < ?1",
        [cutoff],
    )?;
    transaction.execute(
        "DELETE FROM launch_intents
         WHERE state = 'cleaned' AND updated_at < ?1",
        [cutoff],
    )?;
    transaction.commit()?;

    if database_size(connection)? > MAX_DATABASE_BYTES {
        loop {
            let transaction = connection.transaction()?;
            let deleted_process_sessions = transaction.execute(
                "DELETE FROM process_sessions
                 WHERE process_session_id IN (
                     SELECT process_session_id FROM process_sessions
                     WHERE state IN ('exited', 'terminated', 'lost')
                       AND (
                           terminal_command_id IN (
                               SELECT command_id FROM command_receipts
                               WHERE status = 'acknowledged'
                           )
                           OR terminal_command_id IS NULL
                       )
                     ORDER BY updated_at, process_session_id LIMIT 256
                 )",
                [],
            )?;
            let deleted_commands = transaction.execute(
                "DELETE FROM command_receipts WHERE command_id IN (
                     SELECT command_id FROM command_receipts
                     WHERE status = 'acknowledged'
                     ORDER BY acknowledged_at, command_id LIMIT 256
                )",
                [],
            )?;
            let deleted_events = transaction.execute(
                "DELETE FROM delivery_outbox WHERE event_id IN (
                     SELECT event_id FROM delivery_outbox
                     WHERE status = 'acknowledged'
                     ORDER BY acknowledged_at, event_id LIMIT 256
                )",
                [],
            )?;
            let deleted_resources = transaction.execute(
                "DELETE FROM managed_resources WHERE resource_id IN (
                     SELECT resource_id FROM managed_resources
                     WHERE cleanup_required = 0
                     ORDER BY updated_at, resource_id LIMIT 256
                )",
                [],
            )?;
            let deleted_launches = transaction.execute(
                "DELETE FROM launch_intents WHERE resource_id IN (
                     SELECT resource_id FROM launch_intents
                     WHERE state = 'cleaned'
                     ORDER BY updated_at, resource_id LIMIT 256
                )",
                [],
            )?;
            transaction.commit()?;
            if deleted_process_sessions
                + deleted_commands
                + deleted_events
                + deleted_resources
                + deleted_launches
                == 0
            {
                break;
            }
            connection.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); VACUUM;")?;
            if database_size(connection)? <= MAX_DATABASE_BYTES {
                break;
            }
        }
    }
    Ok(())
}

fn database_size(connection: &Connection) -> JournalResult<u64> {
    let page_count: i64 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    let page_size: i64 = connection.query_row("PRAGMA page_size", [], |row| row.get(0))?;
    let bytes = page_count
        .checked_mul(page_size)
        .and_then(|value| u64::try_from(value).ok())
        .ok_or_else(|| JournalError::IdentityConflict("invalid SQLite size".to_owned()))?;
    Ok(bytes)
}

pub(super) fn now_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_secs()
        .try_into()
        .unwrap_or(i64::MAX)
}
