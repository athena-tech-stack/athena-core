//! Postgres-backed proof that credential rotation is atomic across every
//! durable encrypted-value relation. Skips without ATHENA_TEST_DATABASE_URL.

#[path = "../test_support/postgres_fixtures.rs"]
mod test_support;

use athena_core_control_service::{
    credential_rotation::{rotate_credential_values, CredentialRotationError},
    crypto::CredentialCipher,
};
use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

fn serial() -> &'static tokio::sync::Mutex<()> {
    static SERIAL: std::sync::OnceLock<tokio::sync::Mutex<()>> = std::sync::OnceLock::new();
    SERIAL.get_or_init(|| tokio::sync::Mutex::new(()))
}

async fn connect() -> Option<PgPool> {
    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return None;
    };
    Some(
        PgPoolOptions::new()
            .max_connections(3)
            .connect(&url)
            .await
            .expect("connect to ATHENA_TEST_DATABASE_URL"),
    )
}

struct Seed {
    user_id: Uuid,
    team_id: Uuid,
    lab_id: Uuid,
    provider_connection_id: Uuid,
}

async fn seed_surface(pool: &PgPool) -> Seed {
    let seed = Seed {
        user_id: Uuid::new_v4(),
        team_id: Uuid::new_v4(),
        lab_id: Uuid::new_v4(),
        provider_connection_id: Uuid::new_v4(),
    };
    let suffix = Uuid::new_v4().simple().to_string();
    test_support::seed_user_with_personal_team(
        pool,
        seed.user_id,
        format!("credential-rotation-{suffix}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO teams (id, name, slug) \
         VALUES ($1, 'Credential Rotation', $2)",
        seed.team_id,
        format!("credential-rotation-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed team");
    sqlx::query!(
        "INSERT INTO labs \
             (id, creator_id, team_id, name, slug, default_branch) \
         VALUES ($1, $2, $3, 'Credential Rotation', $4, 'main')",
        seed.lab_id,
        seed.user_id,
        seed.team_id,
        format!("credential-rotation-{suffix}")
    )
    .execute(pool)
    .await
    .expect("seed lab");
    sqlx::query!(
        "INSERT INTO provider_connections \
             (id, lab_id, name, provider_type, is_active, created_by) \
         VALUES ($1, $2, 'rotation-provider', 's3', true, $3)",
        seed.provider_connection_id,
        seed.lab_id,
        seed.user_id
    )
    .execute(pool)
    .await
    .expect("seed provider connection");
    seed
}

async fn cleanup(pool: &PgPool, seed: &Seed) {
    sqlx::query!("DELETE FROM labs WHERE id = $1", seed.lab_id)
        .execute(pool)
        .await
        .expect("delete lab");
    sqlx::query!("DELETE FROM teams WHERE id = $1", seed.team_id)
        .execute(pool)
        .await
        .expect("delete team");
    sqlx::query!("DELETE FROM users WHERE id = $1", seed.user_id)
        .execute(pool)
        .await
        .expect("delete user");
}

#[tokio::test]
async fn rewrites_previous_key_values_without_churning_current_values() {
    let _guard = serial().lock().await;
    let Some(pool) = connect().await else {
        return;
    };
    let seed = seed_surface(&pool).await;
    let previous_key = fernet::Fernet::generate_key();
    let current_key = fernet::Fernet::generate_key();
    let previous_cipher = CredentialCipher::from_keys(&previous_key, None).expect("previous");
    let rotation_cipher =
        CredentialCipher::from_keys(&current_key, Some(&previous_key)).expect("rotation");
    let current_cipher = CredentialCipher::from_keys(&current_key, None).expect("current");
    let old_credential_id = Uuid::new_v4();
    let current_credential_id = Uuid::new_v4();
    let old_provider_version_id = Uuid::new_v4();
    let empty_provider_version_id = Uuid::new_v4();
    let old_credential_value = previous_cipher.encrypt("old credential");
    let current_credential_value = current_cipher.encrypt("current credential");
    let old_provider_value = previous_cipher.encrypt("old provider secret");

    sqlx::query!(
        "INSERT INTO credentials \
             (id, lab_id, name, is_active, encrypted_value, created_by) \
         VALUES ($1, $2, 'old', true, $3, $4), \
                ($5, $2, 'current', true, $6, $4)",
        old_credential_id,
        seed.lab_id,
        &old_credential_value,
        seed.user_id,
        current_credential_id,
        &current_credential_value
    )
    .execute(&pool)
    .await
    .expect("seed credentials");
    sqlx::query!(
        "INSERT INTO provider_connection_secret_versions \
             (id, provider_connection_id, encrypted_value, is_active, created_by) \
         VALUES ($1, $2, $3, true, $4), ($5, $2, NULL, false, $4)",
        old_provider_version_id,
        seed.provider_connection_id,
        &old_provider_value,
        seed.user_id,
        empty_provider_version_id
    )
    .execute(&pool)
    .await
    .expect("seed provider secrets");

    let summary = rotate_credential_values(&pool, &rotation_cipher)
        .await
        .expect("rotate values");
    assert_eq!(summary.credential_values, 2);
    assert_eq!(summary.provider_connection_values, 1);
    assert_eq!(summary.rotated_values, 2);
    assert_eq!(summary.already_current_values(), 1);

    let rotated_credential: String = sqlx::query_scalar!(
        "SELECT encrypted_value FROM credentials WHERE id = $1",
        old_credential_id
    )
    .fetch_one(&pool)
    .await
    .expect("rotated credential");
    let unchanged_credential: String = sqlx::query_scalar!(
        "SELECT encrypted_value FROM credentials WHERE id = $1",
        current_credential_id
    )
    .fetch_one(&pool)
    .await
    .expect("current credential");
    let rotated_provider: String = sqlx::query_scalar!(
        "SELECT encrypted_value AS \"encrypted_value!\" \
         FROM provider_connection_secret_versions WHERE id = $1",
        old_provider_version_id
    )
    .fetch_one(&pool)
    .await
    .expect("rotated provider secret");
    assert_eq!(
        current_cipher.decrypt(&rotated_credential).unwrap(),
        "old credential"
    );
    assert_eq!(
        current_cipher.decrypt(&rotated_provider).unwrap(),
        "old provider secret"
    );
    assert_eq!(unchanged_credential, current_credential_value);

    let second = rotate_credential_values(&pool, &rotation_cipher)
        .await
        .expect("idempotent rotation");
    assert_eq!(second.rotated_values, 0);
    cleanup(&pool, &seed).await;
}

#[tokio::test]
async fn invalid_ciphertext_rolls_back_every_rewrite() {
    let _guard = serial().lock().await;
    let Some(pool) = connect().await else {
        return;
    };
    let seed = seed_surface(&pool).await;
    let previous_key = fernet::Fernet::generate_key();
    let current_key = fernet::Fernet::generate_key();
    let previous_cipher = CredentialCipher::from_keys(&previous_key, None).expect("previous");
    let rotation_cipher =
        CredentialCipher::from_keys(&current_key, Some(&previous_key)).expect("rotation");
    let credential_id = Uuid::new_v4();
    let provider_version_id = Uuid::new_v4();
    let original = previous_cipher.encrypt("must remain old");

    sqlx::query!(
        "INSERT INTO credentials \
             (id, lab_id, name, is_active, encrypted_value, created_by) \
         VALUES ($1, $2, 'rollback', true, $3, $4)",
        credential_id,
        seed.lab_id,
        &original,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed credential");
    sqlx::query!(
        "INSERT INTO provider_connection_secret_versions \
             (id, provider_connection_id, encrypted_value, is_active, created_by) \
         VALUES ($1, $2, 'not-a-fernet-token', true, $3)",
        provider_version_id,
        seed.provider_connection_id,
        seed.user_id
    )
    .execute(&pool)
    .await
    .expect("seed invalid provider secret");

    let error = rotate_credential_values(&pool, &rotation_cipher)
        .await
        .expect_err("invalid ciphertext must abort");
    assert!(matches!(
        error,
        CredentialRotationError::CredentialValue {
            relation: "provider_connection_secret_versions",
            id,
            ..
        } if id == provider_version_id
    ));
    let retained: String = sqlx::query_scalar!(
        "SELECT encrypted_value FROM credentials WHERE id = $1",
        credential_id
    )
    .fetch_one(&pool)
    .await
    .expect("retained credential");
    assert_eq!(retained, original);
    cleanup(&pool, &seed).await;
}

#[tokio::test]
async fn rotation_requires_an_explicit_previous_key() {
    let _guard = serial().lock().await;
    let Some(pool) = connect().await else {
        return;
    };
    let current_key = fernet::Fernet::generate_key();
    let cipher = CredentialCipher::from_keys(&current_key, None).expect("current");
    assert!(matches!(
        rotate_credential_values(&pool, &cipher).await,
        Err(CredentialRotationError::PreviousKeyMissing)
    ));
}

#[tokio::test]
async fn secret_and_provider_decryption_failures_keep_the_typed_redacted_reason() {
    use athena_core_control_service::store::{credentials, StoreError};
    let _guard = serial().lock().await;
    let Some(pool) = connect().await else {
        return;
    };
    let seed = seed_surface(&pool).await;
    let encrypt = CredentialCipher::from_keys(&fernet::Fernet::generate_key(), None).unwrap();
    let wrong_key = CredentialCipher::from_keys(&fernet::Fernet::generate_key(), None).unwrap();
    let ciphertext = encrypt.encrypt("private-provider-value");
    let credential_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO credentials (id, lab_id, name, is_active, encrypted_value, created_by) VALUES ($1, $2, 'typed-error', true, $3, $4)",
        credential_id, seed.lab_id, &ciphertext, seed.user_id,
    ).execute(&pool).await.unwrap();
    let version_id = Uuid::new_v4();
    sqlx::query!(
        "INSERT INTO provider_connection_secret_versions (id, provider_connection_id, encrypted_value, is_active, created_by) VALUES ($1, $2, $3, true, $4)",
        version_id, seed.provider_connection_id, &ciphertext, seed.user_id,
    ).execute(&pool).await.unwrap();
    sqlx::query!(
        "UPDATE provider_connections SET active_secret_version_id = $2 WHERE id = $1",
        seed.provider_connection_id,
        version_id
    )
    .execute(&pool)
    .await
    .unwrap();
    let secret =
        credentials::resolve_secret_values(&pool, &wrong_key, seed.lab_id, &["typed-error".into()])
            .await
            .unwrap_err();
    let provider = credentials::resolve_lab_provider_active_payload(
        &pool,
        &wrong_key,
        seed.lab_id,
        seed.provider_connection_id,
    )
    .await
    .unwrap_err();
    for error in [secret, provider] {
        assert!(matches!(error, StoreError::CredentialDecryption));
        assert!(!error.to_string().contains(&ciphertext));
        assert!(!format!("{error:?}").contains("private-provider-value"));
    }
    cleanup(&pool, &seed).await;
}
