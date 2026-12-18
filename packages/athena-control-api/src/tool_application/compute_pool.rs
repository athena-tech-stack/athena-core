//! Thin tool adapter over the same pool operations used by authenticated HTTP.

use serde::Deserialize;
use serde_json::{json, Value};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::execution::ToolApplication;
use crate::{compute::pools, ApplicationError};

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum Request {
    List,
    Get {
        compute_pool_id: Uuid,
    },
    Create {
        #[serde(flatten)]
        pool: pools::CreatePoolBody,
    },
    Update {
        compute_pool_id: Uuid,
        #[serde(flatten)]
        pool: pools::UpdatePoolBody,
    },
    Delete {
        compute_pool_id: Uuid,
    },
}

pub(super) async fn execute(
    app: &ToolApplication,
    lab_id: Uuid,
    user_id: Uuid,
    input: &Value,
    cancellation: &CancellationToken,
) -> Result<Value, ApplicationError> {
    let request: Request = super::decode(input)?;
    super::require_not_cancelled(cancellation)?;
    match request {
        Request::List => {
            let selection = crate::tool_inspection::ArrayInspection::new(input)?;
            let (rows, total) = pools::inspect_for_user(
                &app.store,
                lab_id,
                user_id,
                selection.offset,
                selection.limit,
            )
            .await?;
            selection.inspect(
                "athena_compute_pool",
                "list",
                json!({"lab_id": lab_id}),
                rows.into_iter()
                    .map(super::project)
                    .collect::<Result<_, _>>()?,
                total,
            )
        }
        Request::Get { compute_pool_id } => {
            let document = super::project(
                pools::get_for_user(&app.store, lab_id, user_id, compute_pool_id).await?,
            )?;
            crate::tool_inspection::inspect_document(
                "athena_compute_pool",
                "get",
                json!({"lab_id": lab_id, "compute_pool_id": compute_pool_id}),
                &document,
                input,
            )
        }
        Request::Create { pool } => {
            let pool = pools::create_for_user(&app.store, lab_id, user_id, pool).await?;
            Ok(json!({"action": "create", "compute_pool_id": pool.id}))
        }
        Request::Update {
            compute_pool_id,
            pool,
        } => {
            pools::update_for_user(&app.store, lab_id, user_id, compute_pool_id, pool).await?;
            Ok(json!({"action": "update", "compute_pool_id": compute_pool_id}))
        }
        Request::Delete { compute_pool_id } => {
            pools::delete_for_user(&app.store, &app.runtime, lab_id, user_id, compute_pool_id)
                .await?;
            Ok(json!({"action": "delete", "compute_pool_id": compute_pool_id}))
        }
    }
}
