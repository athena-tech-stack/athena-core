use athena_core_control_service::{crypto::CredentialCipher, store::PgCoreControlStore};
use athena_proto::{json::ProtoJson, run::v1 as pb};
use serde::{
    de::{DeserializeOwned, Error as _},
    Deserialize, Deserializer,
};
use serde_json::Value;
use std::sync::Arc;

use crate::auth::AuthConfig;

#[derive(Clone)]
pub(crate) struct GateRouteState {
    pub(crate) store: PgCoreControlStore,
    pub(crate) credential_cipher: Option<Arc<CredentialCipher>>,
    pub(crate) inference: Arc<crate::config::InferenceConfig>,
}

#[derive(Clone)]
pub(super) struct GateHttpState {
    pub(super) auth: AuthConfig,
    pub(super) route: GateRouteState,
}

#[derive(Debug)]
pub(super) struct CreateGateRequest {
    pub(super) idempotency_key: String,
    pub(super) gate: pb::GateDefinition,
}

impl<'de> Deserialize<'de> for CreateGateRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let (idempotency_key, gate): (String, ProtoJson<pb::GateDefinition>) =
            deserialize_idempotent_payload(deserializer)?;
        Ok(Self {
            idempotency_key,
            gate: gate.0,
        })
    }
}

impl schemars::JsonSchema for CreateGateRequest {
    fn schema_name() -> String {
        "CreateGateRequest".to_owned()
    }

    fn json_schema(gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut schema =
            <ProtoJson<pb::GateDefinition> as schemars::JsonSchema>::json_schema(gen).into_object();
        let object = schema.object();
        object
            .properties
            .insert("idempotency_key".to_owned(), String::json_schema(gen));
        object.required.insert("idempotency_key".to_owned());
        schema.into()
    }
}

#[derive(Debug)]
pub(super) struct SetGateBudgetRequest {
    pub(super) idempotency_key: String,
    pub(super) budget: pb::GateBudget,
}

impl schemars::JsonSchema for SetGateBudgetRequest {
    fn schema_name() -> String {
        "SetGateBudgetRequest".to_owned()
    }

    fn json_schema(gen: &mut schemars::gen::SchemaGenerator) -> schemars::schema::Schema {
        let mut object = schemars::schema::ObjectValidation::default();
        object
            .properties
            .insert("idempotency_key".to_owned(), String::json_schema(gen));
        object.properties.insert(
            "budget".to_owned(),
            gen.subschema_for::<ProtoJson<pb::GateBudget>>(),
        );
        object.required.insert("idempotency_key".to_owned());
        object.required.insert("budget".to_owned());
        schemars::schema::SchemaObject {
            instance_type: Some(schemars::schema::SingleOrVec::Single(Box::new(
                schemars::schema::InstanceType::Object,
            ))),
            object: Some(Box::new(object)),
            ..Default::default()
        }
        .into()
    }
}

impl<'de> Deserialize<'de> for SetGateBudgetRequest {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let (idempotency_key, budget): (String, GateBudgetBody) =
            deserialize_idempotent_payload(deserializer)?;
        Ok(Self {
            idempotency_key,
            budget: budget.budget.0,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct GateBudgetBody {
    pub(super) budget: ProtoJson<pb::GateBudget>,
}

#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct RetireGateRequest {
    pub(super) idempotency_key: String,
}

fn deserialize_idempotent_payload<'de, D, T>(deserializer: D) -> Result<(String, T), D::Error>
where
    D: Deserializer<'de>,
    T: DeserializeOwned,
{
    // Remove transport command identity once, then delegate every semantic
    // field and unknown-field decision to the canonical input owner.
    let mut fields = serde_json::Map::<String, Value>::deserialize(deserializer)?;
    let idempotency_key = fields
        .remove("idempotency_key")
        .ok_or_else(|| D::Error::missing_field("idempotency_key"))?;
    let idempotency_key = serde_json::from_value(idempotency_key).map_err(D::Error::custom)?;
    let payload = serde_json::from_value(Value::Object(fields)).map_err(D::Error::custom)?;
    Ok((idempotency_key, payload))
}

#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ListGatesQuery {
    #[serde(default)]
    pub(super) active_only: bool,
}

#[derive(Debug, Default, Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub(super) struct ListGateFiringsQuery {
    pub(super) before_sequence: Option<i64>,
    pub(super) limit: Option<i64>,
}
