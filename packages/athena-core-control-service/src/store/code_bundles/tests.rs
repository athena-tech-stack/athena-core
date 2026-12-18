use super::*;

fn valid_upload() -> CodeBundleUploadCreate {
    let upload_id = Uuid::new_v4();
    let lab_id = Uuid::new_v4();
    let content_hash = "a".repeat(64);
    CodeBundleUploadCreate {
        upload_id,
        lab_id,
        repo_url: "github.com/athenalabs/athena".to_string(),
        commit_sha: "0123456789abcdef0123456789abcdef01234567".to_string(),
        content_hash: content_hash.clone(),
        size_bytes: 42,
        storage_key: athena_data_plane::code_bundle_key(&lab_id.to_string(), &content_hash),
        staging_key: athena_data_plane::code_bundle_upload_staging_key(&upload_id.to_string()),
        created_by: Some(Uuid::new_v4()),
        storage_policy: StorageAdmissionPolicy::hard_cap(1_000).unwrap(),
    }
}

#[test]
fn upload_identity_requires_canonical_final_and_staging_keys() {
    let valid = valid_upload();
    validate_upload_create(&valid).expect("canonical upload identity");

    let mut wrong_final = valid.clone();
    wrong_final.storage_key = "code-bundles/arbitrary.tar.gz".to_string();
    assert!(matches!(
        validate_upload_create(&wrong_final),
        Err(StoreError::Validation(message))
            if message.contains("storage_key")
    ));

    let mut wrong_staging = valid;
    wrong_staging.staging_key = "code-bundle-uploads/arbitrary.tar.gz".to_string();
    assert!(matches!(
        validate_upload_create(&wrong_staging),
        Err(StoreError::Validation(message))
            if message.contains("staging_key")
    ));
}

#[test]
fn upload_identity_rejects_noncanonical_metadata() {
    let cases = [
        ("repository", {
            let mut value = valid_upload();
            value.repo_url = "https://github.com/athenalabs/athena.git".to_string();
            value
        }),
        ("commit", {
            let mut value = valid_upload();
            value.commit_sha = " abc123 ".to_string();
            value
        }),
        ("hash", {
            let mut value = valid_upload();
            value.content_hash = "A".repeat(64);
            value
        }),
        ("size", {
            let mut value = valid_upload();
            value.size_bytes = -1;
            value
        }),
    ];

    for (description, create) in cases {
        assert!(
            matches!(
                validate_upload_create(&create),
                Err(StoreError::Validation(_))
            ),
            "{description} must be rejected"
        );
    }
}
