//! PostgreSQL implementation of the canonical note query and revision lifecycle.

use super::references::validate_link;
use athena_core_control::{notes::*, references::*, LabAction};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Transaction};
use std::collections::BTreeMap;
use uuid::Uuid;

use super::{
    idempotency::{
        decode_receipt, encode_receipt, external_command_replay_tx,
        record_external_command_receipt_tx, ExternalCommandIdentity,
    },
    lab_access::require_lab_access_tx,
    session_api_authority::{self, SessionApiPrincipal},
    PgCoreControlStore, StoreError,
};

pub enum NoteWriter<'a> {
    User {
        user: Uuid,
        transcript_id: Option<Uuid>,
    },
    Sdk {
        caller: &'a SessionApiPrincipal,
        key: &'a str,
    },
}

impl NoteWriter<'_> {
    async fn authorize(
        self,
        store: &PgCoreControlStore,
        tx: &mut Transaction<'_, Postgres>,
        lab: Uuid,
        operation: &'static str,
        request: &impl Serialize,
    ) -> Result<(Uuid, Option<Uuid>, Option<ExternalCommandIdentity>), StoreError> {
        lock_note_writes(tx, lab).await?;
        match self {
            Self::User {
                user,
                transcript_id,
            } => {
                require_lab_access_tx(tx, store.authorization(), lab, user, LabAction::ManageNotes)
                    .await?;
                Ok((user, transcript_id, None))
            }
            Self::Sdk { caller, key } => {
                let authority = session_api_authority::authorize_lab_tx(
                    tx,
                    store.authorization(),
                    caller,
                    lab,
                    LabAction::ManageNotes,
                )
                .await?;
                if matches!(caller, SessionApiPrincipal::McpRepl(_))
                    && memory_disabled_tx(tx, lab, authority.principal_user_id).await?
                {
                    return Err(StoreError::coded_conflict(
                        super::StoreConflictKind::MemoryAccessDisabled,
                    ));
                }
                let require_key = matches!(caller, SessionApiPrincipal::Action { .. });
                let identity = if require_key || !key.is_empty() {
                    if key.trim().is_empty()
                        || key.trim() != key
                        || key.len() > 255
                        || key.contains('\0')
                    {
                        return Err(StoreError::Validation(
                            if require_key {
                                "Block note mutations require an idempotency key"
                            } else {
                                "Invalid note mutation idempotency key"
                            }
                            .into(),
                        ));
                    }
                    Some(ExternalCommandIdentity::for_caller(
                        caller,
                        key,
                        operation,
                        lab.to_string(),
                        encode_receipt(request)?,
                    )?)
                } else {
                    None
                };
                Ok((
                    authority.principal_user_id,
                    caller.managed_agent_id(),
                    identity,
                ))
            }
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Cursor {
    scope: String,
    offset: i64,
}

fn fingerprint(value: &impl Serialize) -> Result<String, StoreError> {
    let bytes = serde_json::to_vec(value).map_err(|e| StoreError::Validation(e.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn decode_cursor(cursor: Option<&str>, scope: &str) -> Result<i64, StoreError> {
    let Some(cursor) = cursor else {
        return Ok(0);
    };
    let invalid = || StoreError::Validation("Invalid cursor for this query".into());
    if cursor.len() > 1024 {
        return Err(invalid());
    }
    let decoded = URL_SAFE_NO_PAD.decode(cursor).map_err(|_| invalid())?;
    let cursor: Cursor = serde_json::from_slice(&decoded).map_err(|_| invalid())?;
    if cursor.scope != scope || !(0..=1_000_000_000).contains(&cursor.offset) {
        return Err(invalid());
    }
    Ok(cursor.offset)
}

fn next_cursor(scope: String, offset: i64) -> Result<String, StoreError> {
    let bytes = serde_json::to_vec(&Cursor { scope, offset })
        .map_err(|e| StoreError::Validation(e.to_string()))?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

#[derive(sqlx::FromRow)]
struct ContentRow {
    id: Uuid,
    lab_id: Uuid,
    namespace: String,
    title: String,
    body: String,
    revision: i64,
    created_by_user_id: Uuid,
    edited_by_user_id: Uuid,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

#[derive(sqlx::FromRow)]
struct TargetRow {
    target_type: String,
    target_id: Uuid,
}

#[derive(sqlx::FromRow)]
struct PageTargetRow {
    note_id: Uuid,
    revision: i64,
    target_type: String,
    target_id: Uuid,
}

fn target(kind: &str, id: Uuid) -> Result<ReferenceTarget, StoreError> {
    let kind = match kind {
        "note" => ReferenceType::Note,
        "session" => ReferenceType::Session,
        "agent" => ReferenceType::Agent,
        "run" => ReferenceType::Run,
        "artifact" => ReferenceType::Artifact,
        "gate" => ReferenceType::Gate,
        "inspector" => ReferenceType::Inspector,
        _ => return Err(StoreError::Validation("Invalid stored note target".into())),
    };
    Ok(ReferenceTarget { kind, id })
}

async fn read_targets(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    revision: i64,
) -> Result<Vec<ReferenceTarget>, StoreError> {
    read_target_rows(tx, id, revision)
        .await?
        .iter()
        .map(|row| target(&row.target_type, row.target_id))
        .collect()
}

async fn read_target_rows(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    revision: i64,
) -> Result<Vec<TargetRow>, StoreError> {
    sqlx::query_as!(TargetRow,
        "SELECT target_type, target_id FROM note_revision_targets WHERE note_id = $1 AND revision = $2 ORDER BY target_type, target_id",
        id, revision).fetch_all(&mut **tx).await.map_err(Into::into)
}

fn namespace_is_allowed(namespace: &str, allowed_namespaces: Option<&[String]>) -> bool {
    let Some(allowed) = allowed_namespaces else {
        return true;
    };
    allowed.iter().any(|entry| entry == namespace)
}

async fn read_note(
    tx: &mut Transaction<'_, Postgres>,
    lab: Uuid,
    id: Uuid,
    revision: Option<i64>,
) -> Result<Note, StoreError> {
    let row = sqlx::query_as!(ContentRow,
        "SELECT n.id, n.lab_id, n.namespace, r.title, r.body, r.revision, n.created_by_user_id, r.edited_by_user_id, n.created_at, r.created_at AS updated_at
         FROM notes n JOIN note_revisions r ON r.note_id = n.id AND r.revision = COALESCE($3, n.current_revision)
         WHERE n.id = $1 AND n.lab_id = $2", id, lab, revision)
        .fetch_optional(&mut **tx).await?.ok_or(StoreError::NotFound { entity: "Note", id })?;
    let targets = read_targets(tx, id, row.revision).await?;
    Ok(Note {
        id: row.id,
        lab_id: row.lab_id,
        namespace: row.namespace,
        title: row.title,
        body: row.body,
        targets,
        revision: row.revision,
        created_by_user_id: row.created_by_user_id,
        edited_by_user_id: row.edited_by_user_id,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

// Lock only notes writers, before taking membership/resource locks. Upgrading a
// shared lab-row lock would deadlock two simultaneous saves.
async fn lock_note_writes(tx: &mut Transaction<'_, Postgres>, lab: Uuid) -> Result<(), StoreError> {
    sqlx::query!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        format!("athena.notes:{lab}")
    )
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn resolve_transcript_scope_tx(
    tx: &mut Transaction<'_, Postgres>,
    transcript_id: Option<Uuid>,
) -> Result<Option<Vec<String>>, StoreError> {
    let Some(id) = transcript_id else {
        return Ok(None);
    };
    let path = super::agent_tree::lock_lineage_tx(tx, id).await?;
    path.require_active()?;
    if memory_disabled_tx(tx, path.agent().lab_id, path.agent().user_id).await? {
        return Err(StoreError::coded_conflict(
            super::StoreConflictKind::MemoryAccessDisabled,
        ));
    }
    Ok(path.memory_namespaces())
}

pub(super) async fn require_note_reference_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab: Uuid,
    id: Uuid,
    agent_id: Uuid,
) -> Result<(), StoreError> {
    let namespaces = resolve_transcript_scope_tx(tx, Some(agent_id)).await?;
    let namespace = sqlx::query_scalar!(
        "SELECT namespace FROM notes WHERE id = $1 AND lab_id = $2 FOR SHARE",
        id,
        lab
    )
    .fetch_optional(&mut **tx)
    .await?;
    if !namespace.is_some_and(|ns| namespace_is_allowed(&ns, namespaces.as_deref())) {
        return Err(StoreError::NotFound { entity: "Note", id });
    }
    Ok(())
}

async fn memory_disabled_tx(
    tx: &mut Transaction<'_, Postgres>,
    lab: Uuid,
    user: Uuid,
) -> Result<bool, StoreError> {
    Ok(sqlx::query_scalar!("SELECT memory_access_disabled FROM lab_memory_preferences WHERE lab_id = $1 AND user_id = $2", lab, user).fetch_optional(&mut **tx).await?.unwrap_or(false))
}

impl PgCoreControlStore {
    pub async fn memory_access_disabled(&self, lab: Uuid, user: Uuid) -> Result<bool, StoreError> {
        let mut tx = self.pool().begin().await?;
        require_lab_access_tx(
            &mut tx,
            self.authorization(),
            lab,
            user,
            LabAction::ViewNotes,
        )
        .await?;
        let disabled = memory_disabled_tx(&mut tx, lab, user).await?;
        tx.commit().await?;
        Ok(disabled)
    }

    pub async fn set_memory_access_disabled(
        &self,
        lab: Uuid,
        user: Uuid,
        disabled: bool,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        require_lab_access_tx(
            &mut tx,
            self.authorization(),
            lab,
            user,
            LabAction::ViewNotes,
        )
        .await?;
        sqlx::query!("INSERT INTO lab_memory_preferences (lab_id, user_id, memory_access_disabled) VALUES ($1, $2, $3) ON CONFLICT (lab_id, user_id) DO UPDATE SET memory_access_disabled = EXCLUDED.memory_access_disabled", lab, user, disabled).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn note_reader<'a>(
        &self,
        mut tx: Transaction<'a, Postgres>,
        lab: Uuid,
        principal: &SessionApiPrincipal,
        transcript_id: Option<Uuid>,
    ) -> Result<NoteReader<'a>, StoreError> {
        let authority = session_api_authority::authorize_lab_tx(
            &mut tx,
            self.authorization(),
            principal,
            lab,
            LabAction::ViewNotes,
        )
        .await?;
        if matches!(principal, SessionApiPrincipal::McpRepl(_))
            && memory_disabled_tx(&mut tx, lab, authority.principal_user_id).await?
        {
            return Err(StoreError::coded_conflict(
                super::StoreConflictKind::MemoryAccessDisabled,
            ));
        }
        Ok(NoteReader {
            tx,
            lab,
            user: authority.principal_user_id,
            transcript_id: principal.managed_agent_id().or(transcript_id),
        })
    }

    pub async fn list_note_namespaces(
        &self,
        lab: Uuid,
        user: Uuid,
    ) -> Result<Vec<String>, StoreError> {
        self.list_note_namespaces_in_scope(lab, user, None).await
    }

    pub async fn list_note_namespaces_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        transcript_id: Option<Uuid>,
    ) -> Result<Vec<String>, StoreError> {
        let tx = self.pool().begin().await?;
        self.note_reader(
            tx,
            lab,
            &SessionApiPrincipal::Human { user_id: user },
            transcript_id,
        )
        .await?
        .list_note_namespaces()
        .await
    }

    pub async fn get_note(
        &self,
        lab: Uuid,
        user: Uuid,
        id: Uuid,
        revision: Option<i64>,
    ) -> Result<Note, StoreError> {
        self.get_note_in_scope(lab, user, id, revision, None).await
    }

    pub async fn get_note_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        id: Uuid,
        revision: Option<i64>,
        transcript_id: Option<Uuid>,
    ) -> Result<Note, StoreError> {
        let tx = self.pool().begin().await?;
        self.note_reader(
            tx,
            lab,
            &SessionApiPrincipal::Human { user_id: user },
            transcript_id,
        )
        .await?
        .get_note(id, revision)
        .await
    }

    pub async fn save_note(
        &self,
        urls: &ReferenceUrls,
        lab: Uuid,
        user: Uuid,
        input: SaveNote,
    ) -> Result<Note, StoreError> {
        self.save_note_in_scope(urls, lab, user, input, None).await
    }

    pub async fn save_note_in_scope(
        &self,
        urls: &ReferenceUrls,
        lab: Uuid,
        user: Uuid,
        input: SaveNote,
        transcript_id: Option<Uuid>,
    ) -> Result<Note, StoreError> {
        self.save_note_as(
            urls,
            lab,
            input,
            NoteWriter::User {
                user,
                transcript_id,
            },
        )
        .await
    }

    pub async fn save_note_as(
        &self,
        urls: &ReferenceUrls,
        lab: Uuid,
        mut input: SaveNote,
        writer: NoteWriter<'_>,
    ) -> Result<Note, StoreError> {
        input.validate().map_err(StoreError::Validation)?;
        let links = markdown_links(&input.body, urls).map_err(StoreError::Validation)?;
        let mut tx = self.pool().begin().await?;
        let (user, transcript_id, identity) = writer
            .authorize(self, &mut tx, lab, "save_note", &input)
            .await?;
        let allowed_namespaces = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let scoped = allowed_namespaces.as_deref();
        if let Some(identity) = &identity {
            if let Some(receipt) = external_command_replay_tx(&mut tx, identity).await? {
                let replayed: Note = decode_receipt(&receipt.result)?;
                if !namespace_is_allowed(&replayed.namespace, scoped) {
                    return Err(StoreError::Forbidden(
                        "Agent is not allowed to access that memory namespace".into(),
                    ));
                }
                tx.commit().await?;
                return Ok(replayed);
            }
        }
        // Serialize mutations within a lab so deletion and cross-note target validation
        // cannot race each other or create lock-order inversions for reciprocal links.
        let id = input.note_id.unwrap_or_else(Uuid::new_v4);
        let (revision, previous_namespace) = if input.note_id.is_some() {
            let existing = sqlx::query!(
                "SELECT current_revision, namespace FROM notes WHERE id = $1 AND lab_id = $2 FOR UPDATE",
                id,
                lab
            )
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(StoreError::NotFound { entity: "Note", id })?;
            if !namespace_is_allowed(&existing.namespace, scoped) {
                return Err(StoreError::NotFound { entity: "Note", id });
            }
            (existing.current_revision + 1, Some(existing.namespace))
        } else {
            (1, None)
        };
        let effective_namespace = match input.namespace.or_else(|| previous_namespace.clone()) {
            Some(namespace) => namespace,
            None => match scoped {
                None => athena_core_control::notes::DEFAULT_NOTE_NAMESPACE.to_owned(),
                Some([]) => return Err(StoreError::Forbidden("Agent memory is disabled".into())),
                Some([namespace]) => namespace.clone(),
                Some(_) => {
                    return Err(StoreError::Validation(
                        "namespace is required when agent is scoped to multiple memory namespaces"
                            .into(),
                    ))
                }
            },
        };
        if !namespace_is_allowed(&effective_namespace, scoped) {
            return Err(StoreError::Forbidden(
                "Agent is not allowed to write to that memory namespace".into(),
            ));
        }
        if previous_namespace.is_none() {
            sqlx::query!(
                "INSERT INTO notes (id, lab_id, namespace, created_by_user_id) VALUES ($1, $2, $3, $4)",
                id,
                lab,
                effective_namespace,
                user
            )
            .execute(&mut *tx)
            .await?;
        }
        if let Some(prev_ns) = previous_namespace {
            if prev_ns != effective_namespace {
                let has_cross_namespace_incoming: bool = sqlx::query_scalar!(
                    r#"
                    SELECT EXISTS (
                        SELECT 1
                        FROM note_revision_targets target
                        JOIN notes source
                          ON source.id = target.note_id
                         AND source.current_revision = target.revision
                        WHERE target.lab_id = $1
                          AND target.target_type = 'note'
                          AND target.target_id = $2
                          AND source.id <> $2
                          AND source.namespace <> $3
                    ) AS "has_cross_namespace_incoming!"
                    "#,
                    lab,
                    id,
                    effective_namespace,
                )
                .fetch_one(&mut *tx)
                .await?;
                if has_cross_namespace_incoming {
                    return Err(StoreError::Validation(
                        "Cannot move note to a different namespace while notes link to it".into(),
                    ));
                }
            }
        }
        let mut retained_links = std::collections::BTreeSet::new();
        if revision > 1 {
            let previous = read_note(&mut tx, lab, id, Some(revision - 1)).await?;
            retained_links.extend(
                retained_markdown_links(&previous.body, &input.body, urls)
                    .map_err(StoreError::Validation)?,
            );
        }
        let mut validated_targets = std::collections::BTreeSet::new();
        for link in links {
            if !retained_links.contains(&link) {
                validate_link(&mut tx, self.authorization(), lab, user, &link).await?;
            }
            if link.target.kind == ReferenceType::Note && link.target.id != id {
                let target_ns: Option<String> = sqlx::query_scalar!(
                    "SELECT namespace FROM notes WHERE id = $1 AND lab_id = $2 FOR SHARE",
                    link.target.id,
                    lab
                )
                .fetch_optional(&mut *tx)
                .await?;
                let allowed = match target_ns {
                    Some(namespace) => namespace == effective_namespace,
                    None => retained_links.contains(&link),
                };
                if !allowed {
                    return Err(StoreError::Validation(
                        "Notes cannot link to notes outside their namespace".into(),
                    ));
                }
            }
            validated_targets.insert(link.target);
        }
        sqlx::query!("INSERT INTO note_revisions (note_id, revision, title, body, edited_by_user_id, created_at) VALUES ($1, $2, $3, $4, $5, clock_timestamp())",
            id, revision, input.title, input.body, user).execute(&mut *tx).await?;
        for target in validated_targets {
            sqlx::query!("INSERT INTO note_revision_targets (note_id, revision, lab_id, target_type, target_id) VALUES ($1, $2, $3, $4, $5)",
                id, revision, lab, target.kind.as_str(), target.id).execute(&mut *tx).await?;
        }
        sqlx::query!(
            "UPDATE notes SET current_revision = $2, namespace = $3 WHERE id = $1",
            id,
            revision,
            effective_namespace
        )
        .execute(&mut *tx)
        .await?;
        let note = read_note(&mut tx, lab, id, None).await?;
        if let Some(identity) = &identity {
            record_external_command_receipt_tx(&mut tx, identity, None, encode_receipt(&note)?)
                .await?;
        }
        tx.commit().await?;
        Ok(note)
    }

    pub async fn delete_note(&self, lab: Uuid, user: Uuid, id: Uuid) -> Result<(), StoreError> {
        self.delete_note_in_scope(lab, user, id, None).await
    }

    pub async fn delete_note_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        id: Uuid,
        transcript_id: Option<Uuid>,
    ) -> Result<(), StoreError> {
        self.delete_note_as(
            lab,
            id,
            NoteWriter::User {
                user,
                transcript_id,
            },
        )
        .await
    }

    pub async fn delete_note_as(
        &self,
        lab: Uuid,
        id: Uuid,
        writer: NoteWriter<'_>,
    ) -> Result<(), StoreError> {
        let mut tx = self.pool().begin().await?;
        let (_user, transcript_id, identity) = writer
            .authorize(self, &mut tx, lab, "delete_note", &id)
            .await?;
        let allowed_namespaces = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        if let Some(identity) = &identity {
            if let Some(receipt) = external_command_replay_tx(&mut tx, identity).await? {
                if matches!(allowed_namespaces.as_deref(), Some([])) {
                    return Err(StoreError::Forbidden("Agent memory is disabled".into()));
                }
                tx.commit().await?;
                return decode_receipt(&receipt.result);
            }
        }
        let existing_ns: Option<String> = sqlx::query_scalar!(
            "SELECT namespace FROM notes WHERE id = $1 AND lab_id = $2 FOR UPDATE",
            id,
            lab
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(existing_ns) = existing_ns else {
            return Err(StoreError::NotFound { entity: "Note", id });
        };
        if !namespace_is_allowed(&existing_ns, allowed_namespaces.as_deref()) {
            return Err(StoreError::NotFound { entity: "Note", id });
        }
        sqlx::query!("DELETE FROM notes WHERE id = $1 AND lab_id = $2", id, lab)
            .execute(&mut *tx)
            .await?;
        if let Some(identity) = &identity {
            record_external_command_receipt_tx(&mut tx, identity, None, encode_receipt(&())?)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_notes(
        &self,
        lab: Uuid,
        user: Uuid,
        query: NoteQuery,
    ) -> Result<NotePage, StoreError> {
        self.list_notes_in_scope(lab, user, query, None).await
    }

    pub async fn list_notes_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        query: NoteQuery,
        transcript_id: Option<Uuid>,
    ) -> Result<NotePage, StoreError> {
        let tx = self.pool().begin().await?;
        self.note_reader(
            tx,
            lab,
            &SessionApiPrincipal::Human { user_id: user },
            transcript_id,
        )
        .await?
        .list_notes(query)
        .await
    }

    pub async fn note_history(
        &self,
        lab: Uuid,
        user: Uuid,
        id: Uuid,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<NoteHistoryPage, StoreError> {
        self.note_history_in_scope(lab, user, id, cursor, limit, None)
            .await
    }

    pub async fn note_history_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        id: Uuid,
        cursor: Option<String>,
        limit: Option<u32>,
        transcript_id: Option<Uuid>,
    ) -> Result<NoteHistoryPage, StoreError> {
        let tx = self.pool().begin().await?;
        self.note_reader(
            tx,
            lab,
            &SessionApiPrincipal::Human { user_id: user },
            transcript_id,
        )
        .await?
        .note_history(id, cursor, limit)
        .await
    }

    pub async fn note_graph(
        &self,
        lab: Uuid,
        user: Uuid,
        query: NoteGraphQuery,
    ) -> Result<NoteGraph, StoreError> {
        self.note_graph_in_scope(lab, user, query, None).await
    }

    pub async fn note_graph_in_scope(
        &self,
        lab: Uuid,
        user: Uuid,
        query: NoteGraphQuery,
        transcript_id: Option<Uuid>,
    ) -> Result<NoteGraph, StoreError> {
        let tx = self.pool().begin().await?;
        self.note_reader(
            tx,
            lab,
            &SessionApiPrincipal::Human { user_id: user },
            transcript_id,
        )
        .await?
        .note_graph(query)
        .await
    }
}

/// The authorized principal, namespace scope and query share one transaction.
pub struct NoteReader<'a> {
    tx: Transaction<'a, Postgres>,
    lab: Uuid,
    user: Uuid,
    transcript_id: Option<Uuid>,
}

impl NoteReader<'_> {
    pub async fn list_note_namespaces(self) -> Result<Vec<String>, StoreError> {
        let Self {
            mut tx,
            lab,
            user: _,
            transcript_id,
        } = self;
        let allowed = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let mut namespaces = sqlx::query_scalar!(
            r#"SELECT DISTINCT namespace AS "namespace!"
               FROM notes
               WHERE lab_id = $1
               ORDER BY namespace ASC"#,
            lab,
        )
        .fetch_all(&mut *tx)
        .await?;
        namespaces.push(athena_core_control::notes::DEFAULT_NOTE_NAMESPACE.to_owned());
        namespaces.sort();
        namespaces.dedup();
        if let Some(allowed) = allowed {
            namespaces.retain(|ns| allowed.iter().any(|item| item == ns));
        }
        tx.commit().await?;
        Ok(namespaces)
    }

    pub async fn get_note(self, id: Uuid, revision: Option<i64>) -> Result<Note, StoreError> {
        let Self {
            mut tx,
            lab,
            user: _,
            transcript_id,
        } = self;
        if revision.is_some_and(|r| r < 1) {
            return Err(StoreError::Validation("revision must be positive".into()));
        }
        let allowed_namespaces = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let note = read_note(&mut tx, lab, id, revision).await?;
        if !namespace_is_allowed(&note.namespace, allowed_namespaces.as_deref()) {
            return Err(StoreError::NotFound { entity: "Note", id });
        }
        tx.commit().await?;
        Ok(note)
    }

    pub async fn list_notes(self, mut query: NoteQuery) -> Result<NotePage, StoreError> {
        let Self {
            mut tx,
            lab,
            user,
            transcript_id,
        } = self;
        query.validate().map_err(StoreError::Validation)?;
        let limit = i64::from(query.limit.unwrap_or(10));
        let kinds: Vec<String> = query
            .targets
            .iter()
            .map(|t| t.kind.as_str().into())
            .collect();
        let ids: Vec<Uuid> = query.targets.iter().map(|t| t.id).collect();
        let scope = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let has_allowed_scope = scope.is_some();
        let allowed_vec = scope.unwrap_or_default();
        let scope = fingerprint(&(
            "notes.list.v6",
            has_allowed_scope,
            query.sort_by,
            query.order,
            lab,
            user,
            &query.query,
            &query.namespaces,
            &allowed_vec,
            &query.targets,
            query.principal_user_id,
        ))?;
        let offset = decode_cursor(query.cursor.as_deref(), &scope)?;
        // Bound preview processing to the page and hydrate the selected revisions.
        let mut rows = sqlx::query!(
            r#"
            WITH page AS MATERIALIZED (
                SELECT n.id, n.namespace, r.revision, n.created_at, r.created_at AS updated_at
                FROM notes n
                JOIN note_revisions r ON r.note_id = n.id AND r.revision = n.current_revision
                WHERE n.lab_id = $1
                  AND ($7::uuid IS NULL OR n.created_by_user_id = $7)
                  AND ($2::text IS NULL OR r.search_document @@ websearch_to_tsquery('english', $2))
                  AND (cardinality($10::text[]) = 0 OR n.namespace = ANY($10))
                  AND (NOT $11::boolean OR n.namespace = ANY($12::text[]))
                  AND NOT EXISTS (
                      SELECT 1 FROM unnest($3::text[], $4::uuid[]) AS f(kind, id)
                      WHERE NOT EXISTS (
                          SELECT 1 FROM note_revision_targets t
                          WHERE t.note_id = n.id AND t.revision = n.current_revision
                            AND t.target_type = f.kind AND t.target_id = f.id
                      )
                  )
                ORDER BY
                  CASE WHEN $9::boolean THEN CASE WHEN $8::boolean THEN r.created_at ELSE n.created_at END END ASC,
                  CASE WHEN NOT $9::boolean THEN CASE WHEN $8::boolean THEN r.created_at ELSE n.created_at END END DESC,
                  CASE WHEN $9::boolean THEN n.id END ASC,
                  CASE WHEN NOT $9::boolean THEN n.id END DESC
                LIMIT $5 OFFSET $6
            )
            SELECT page.id, page.namespace AS "namespace!", r.title, left(r.body, 2000) AS "body!",
                   char_length(r.body) > 2000 AS "body_truncated!", page.updated_at, page.revision
            FROM page
            JOIN note_revisions r ON r.note_id = page.id AND r.revision = page.revision
            ORDER BY
              CASE WHEN $9::boolean THEN CASE WHEN $8::boolean THEN page.updated_at ELSE page.created_at END END ASC,
              CASE WHEN NOT $9::boolean THEN CASE WHEN $8::boolean THEN page.updated_at ELSE page.created_at END END DESC,
              CASE WHEN $9::boolean THEN page.id END ASC,
              CASE WHEN NOT $9::boolean THEN page.id END DESC
            "#,
            lab,
            query.query,
            &kinds,
            &ids,
            limit + 1,
            offset,
            query.principal_user_id,
            query.sort_by == NoteSortBy::Updated,
            query.order == NoteSortOrder::Asc,
            &query.namespaces,
            has_allowed_scope,
            &allowed_vec,
        )
        .fetch_all(&mut *tx)
        .await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        let note_ids: Vec<Uuid> = rows.iter().map(|row| row.id).collect();
        let revisions: Vec<i64> = rows.iter().map(|row| row.revision).collect();
        let target_rows = sqlx::query_as!(
            PageTargetRow,
            r#"
            SELECT target.note_id, target.revision, target.target_type, target.target_id
            FROM unnest($1::uuid[], $2::bigint[]) AS page(note_id, revision)
            JOIN note_revision_targets target
              ON target.note_id = page.note_id AND target.revision = page.revision
            ORDER BY target.note_id, target.revision, target.target_type, target.target_id
            "#,
            &note_ids,
            &revisions,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut targets = BTreeMap::<(Uuid, i64), Vec<ReferenceTarget>>::new();
        for row in target_rows {
            targets
                .entry((row.note_id, row.revision))
                .or_default()
                .push(target(&row.target_type, row.target_id)?);
        }
        let mut notes = Vec::with_capacity(rows.len());
        for row in rows {
            notes.push(NotePreview {
                id: row.id,
                namespace: row.namespace,
                title: row.title,
                body: row.body,
                body_truncated: row.body_truncated,
                targets: targets.remove(&(row.id, row.revision)).unwrap_or_default(),
                updated_at: row.updated_at,
            });
        }
        tx.commit().await?;
        Ok(NotePage {
            notes,
            next_cursor: if more {
                Some(next_cursor(scope, offset + limit)?)
            } else {
                None
            },
        })
    }

    pub async fn note_history(
        self,
        id: Uuid,
        cursor: Option<String>,
        limit: Option<u32>,
    ) -> Result<NoteHistoryPage, StoreError> {
        let Self {
            mut tx,
            lab,
            user,
            transcript_id,
        } = self;
        let limit = i64::from(limit.unwrap_or(10));
        if !(1..=100).contains(&limit) {
            return Err(StoreError::Validation(
                "limit must be between 1 and 100".into(),
            ));
        }
        let scope = fingerprint(&("notes.history.v1", lab, user, id))?;
        let offset = decode_cursor(cursor.as_deref(), &scope)?;
        let allowed_namespaces = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let existing_ns: Option<String> = sqlx::query_scalar!(
            "SELECT namespace FROM notes WHERE id = $1 AND lab_id = $2 FOR SHARE",
            id,
            lab
        )
        .fetch_optional(&mut *tx)
        .await?;
        let Some(existing_ns) = existing_ns else {
            return Err(StoreError::NotFound { entity: "Note", id });
        };
        if !namespace_is_allowed(&existing_ns, allowed_namespaces.as_deref()) {
            return Err(StoreError::NotFound { entity: "Note", id });
        }
        let mut revisions = sqlx::query_as!(NoteRevisionMetadata,
            "SELECT revision, title, edited_by_user_id, created_at FROM note_revisions WHERE note_id = $1 ORDER BY revision DESC LIMIT $2 OFFSET $3",
            id, limit + 1, offset).fetch_all(&mut *tx).await?;
        let more = revisions.len() > limit as usize;
        revisions.truncate(limit as usize);
        tx.commit().await?;
        Ok(NoteHistoryPage {
            namespace: existing_ns,
            revisions,
            next_cursor: if more {
                Some(next_cursor(scope, offset + limit)?)
            } else {
                None
            },
        })
    }

    pub async fn note_graph(self, mut query: NoteGraphQuery) -> Result<NoteGraph, StoreError> {
        let Self {
            mut tx,
            lab,
            user: _,
            transcript_id,
        } = self;
        let limit = i64::from(query.limit.unwrap_or(200));
        let mut validated = NoteQuery {
            query: query.query.take(),
            namespaces: std::mem::take(&mut query.namespaces),
            ..Default::default()
        };
        validated.validate().map_err(StoreError::Validation)?;
        query.query = validated.query;
        query.namespaces = validated.namespaces;
        if !(1..=500).contains(&limit) {
            return Err(StoreError::Validation(
                "graph limit must be between 1 and 500".into(),
            ));
        }
        let scope = resolve_transcript_scope_tx(&mut tx, transcript_id).await?;
        let has_allowed_scope = scope.is_some();
        let allowed_vec = scope.unwrap_or_default();
        let mut nodes = sqlx::query_as!(NoteGraphNode,
            "SELECT n.id, n.namespace, r.title FROM notes n JOIN note_revisions r ON r.note_id = n.id AND r.revision = n.current_revision
             WHERE n.lab_id = $1
               AND ($3::uuid IS NULL OR n.created_by_user_id = $3)
               AND ($4::text IS NULL OR r.search_document @@ websearch_to_tsquery('english', $4))
               AND (cardinality($5::text[]) = 0 OR n.namespace = ANY($5))
                  AND (NOT $6::boolean OR n.namespace = ANY($7::text[]))
             ORDER BY n.created_at DESC, n.id DESC LIMIT $2",
            lab,
            limit + 1,
            query.principal_user_id,
            query.query,
            &query.namespaces,
            has_allowed_scope,
            &allowed_vec,
        )
        .fetch_all(&mut *tx)
        .await?;
        let partial = nodes.len() > limit as usize;
        nodes.truncate(limit as usize);
        let ids: Vec<Uuid> = nodes.iter().map(|n| n.id).collect();
        let edges = sqlx::query_as!(NoteGraphEdge,
            "SELECT t.note_id AS source, t.target_id AS target FROM note_revision_targets t JOIN notes n ON n.id = t.note_id AND n.current_revision = t.revision
             WHERE n.lab_id = $1 AND t.target_type = 'note' AND t.note_id = ANY($2) AND t.target_id = ANY($2) ORDER BY t.note_id, t.target_id",
            lab, &ids).fetch_all(&mut *tx).await?;
        tx.commit().await?;
        Ok(NoteGraph {
            nodes,
            edges,
            partial,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cursors_cannot_be_reused_for_different_scope_or_query() {
        let cursor = next_cursor("query-a".into(), 10).unwrap();
        assert_eq!(decode_cursor(Some(&cursor), "query-a").unwrap(), 10);
        assert!(decode_cursor(Some(&cursor), "query-b").is_err());
        assert!(decode_cursor(Some("invalid"), "query-a").is_err());
    }
}
