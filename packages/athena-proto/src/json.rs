//! Standard ProtoJSON at existing HTTP and SSE transport boundaries.

use crate::descriptor;
use prost::{Message, Name};
use prost_reflect::{
    DynamicMessage, EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor, SerializeOptions,
};
use schemars::{
    gen::SchemaGenerator,
    schema::{ArrayValidation, InstanceType, ObjectValidation, Schema, SchemaObject, SingleOrVec},
    JsonSchema,
};
use serde::{de::Error as _, Deserialize, Deserializer, Serialize, Serializer};

/// A typed message serialized using its generated contract, including oneofs,
/// optional presence, enum names, and lossless 64-bit integer spelling.
#[derive(Debug, Clone, PartialEq)]
pub struct ProtoJson<M>(pub M);

impl<M: Message + Name> Serialize for ProtoJson<M> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let message = DynamicMessage::decode(descriptor::<M>(), self.0.encode_to_vec().as_slice())
            .map_err(serde::ser::Error::custom)?;
        message.serialize_with_options(
            serializer,
            &SerializeOptions::new().skip_default_fields(false),
        )
    }
}

impl<'de, M: Message + Name + Default> Deserialize<'de> for ProtoJson<M> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let descriptor = descriptor::<M>();
        let mut value = serde_json::Value::deserialize(deserializer)?;
        preserve_null_presence(&mut value, &descriptor);
        let message = DynamicMessage::deserialize(descriptor, value).map_err(D::Error::custom)?;
        M::decode(message.encode_to_vec().as_slice())
            .map(Self)
            .map_err(D::Error::custom)
    }
}

// prost-reflect 0.14 treats scalar nulls as present defaults. ProtoJSON requires
// absence instead. Use descriptors so unknown fields still fail and arbitrary
// data in well-known Value/Struct messages keeps its nulls.
fn preserve_null_presence(value: &mut serde_json::Value, descriptor: &MessageDescriptor) {
    if descriptor.full_name().starts_with("google.protobuf.") {
        return;
    }
    let Some(object) = value.as_object_mut() else {
        return;
    };
    object.retain(|name, value| {
        let Some(field) = descriptor
            .get_field_by_json_name(name)
            .or_else(|| descriptor.get_field_by_name(name))
        else {
            return true;
        };
        match field.kind() {
            Kind::Message(message) => {
                if field.is_map() {
                    if let (Some(entries), Kind::Message(element)) = (
                        value.as_object_mut(),
                        message.map_entry_value_field().kind(),
                    ) {
                        for entry in entries.values_mut() {
                            preserve_null_presence(entry, &element);
                        }
                    }
                } else if field.is_list() {
                    if let Some(entries) = value.as_array_mut() {
                        for entry in entries {
                            preserve_null_presence(entry, &message);
                        }
                    }
                } else {
                    preserve_null_presence(value, &message);
                }
            }
            Kind::Enum(enumeration) if enumeration.full_name() == "google.protobuf.NullValue" => {}
            _ if field.supports_presence() && value.is_null() => return false,
            _ => {}
        }
        true
    });
}

pub fn to_value<M: Message + Name>(message: &M) -> Result<serde_json::Value, serde_json::Error> {
    let dynamic = DynamicMessage::decode(descriptor::<M>(), message.encode_to_vec().as_slice())
        .map_err(serde::ser::Error::custom)?;
    dynamic.serialize_with_options(
        serde_json::value::Serializer,
        &SerializeOptions::new().skip_default_fields(false),
    )
}

pub fn from_value<M: Message + Name + Default>(
    value: serde_json::Value,
) -> Result<M, serde_json::Error> {
    serde_json::from_value::<ProtoJson<M>>(value).map(|message| message.0)
}

impl<M: Message + Name> JsonSchema for ProtoJson<M> {
    fn schema_name() -> String {
        proto_schema_name(
            descriptor::<M>().full_name(),
            descriptor::<M>().package_name(),
        )
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        build_message_schema(&descriptor::<M>(), generator)
    }
}

fn proto_schema_name(full_name: &str, package_name: &str) -> String {
    let relative = if package_name.is_empty() {
        full_name
    } else {
        full_name
            .strip_prefix(package_name)
            .and_then(|rest| rest.strip_prefix('.'))
            .unwrap_or(full_name)
    };
    relative.replace('.', "_")
}

fn scalar_schema(instance_type: InstanceType, format: Option<&str>) -> Schema {
    Schema::Object(SchemaObject {
        instance_type: Some(SingleOrVec::Single(Box::new(instance_type))),
        format: format.map(str::to_owned),
        ..Default::default()
    })
}

fn well_known_message_schema(message: &MessageDescriptor) -> Option<Schema> {
    match message.full_name() {
        "google.protobuf.Timestamp" => Some(scalar_schema(InstanceType::String, Some("date-time"))),
        "google.protobuf.Duration" => Some(scalar_schema(InstanceType::String, None)),
        "google.protobuf.Struct" => Some(Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Object))),
            object: Some(Box::new(ObjectValidation {
                additional_properties: Some(Box::new(Schema::Bool(true))),
                ..Default::default()
            })),
            ..Default::default()
        })),
        "google.protobuf.Value" => Some(Schema::Bool(true)),
        "google.protobuf.ListValue" => Some(Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Array))),
            array: Some(Box::new(ArrayValidation {
                items: Some(SingleOrVec::Single(Box::new(Schema::Bool(true)))),
                ..Default::default()
            })),
            ..Default::default()
        })),
        "google.protobuf.Empty" => Some(Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Object))),
            ..Default::default()
        })),
        "google.protobuf.StringValue" => Some(scalar_schema(InstanceType::String, None)),
        "google.protobuf.BoolValue" => Some(scalar_schema(InstanceType::Boolean, None)),
        "google.protobuf.Int32Value" => Some(scalar_schema(InstanceType::Integer, Some("int32"))),
        "google.protobuf.UInt32Value" => Some(scalar_schema(InstanceType::Integer, Some("uint32"))),
        "google.protobuf.Int64Value" => Some(scalar_schema(InstanceType::String, Some("int64"))),
        "google.protobuf.UInt64Value" => Some(scalar_schema(InstanceType::String, Some("uint64"))),
        "google.protobuf.FloatValue" | "google.protobuf.DoubleValue" => {
            Some(scalar_schema(InstanceType::Number, None))
        }
        "google.protobuf.BytesValue" => Some(scalar_schema(InstanceType::String, Some("byte"))),
        _ => None,
    }
}

fn enum_ref_schema(enum_desc: &EnumDescriptor, generator: &mut SchemaGenerator) -> Schema {
    if enum_desc.full_name() == "google.protobuf.NullValue" {
        return scalar_schema(InstanceType::Null, None);
    }
    let name = proto_schema_name(enum_desc.full_name(), enum_desc.package_name());
    if !generator.definitions().contains_key(&name) {
        let values = enum_desc
            .values()
            .map(|value| serde_json::Value::String(value.name().to_owned()))
            .collect();
        let schema = Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::String))),
            enum_values: Some(values),
            ..Default::default()
        });
        generator.definitions_mut().insert(name.clone(), schema);
    }
    Schema::new_ref(format!("{}{}", generator.settings().definitions_path, name))
}

fn message_ref_or_well_known(
    message: &MessageDescriptor,
    generator: &mut SchemaGenerator,
) -> Schema {
    if let Some(well_known) = well_known_message_schema(message) {
        return well_known;
    }
    let name = proto_schema_name(message.full_name(), message.package_name());
    if !generator.definitions().contains_key(&name) {
        generator
            .definitions_mut()
            .insert(name.clone(), Schema::Bool(true));
        let built = build_message_schema(message, generator);
        generator.definitions_mut().insert(name.clone(), built);
    }
    Schema::new_ref(format!("{}{}", generator.settings().definitions_path, name))
}

fn singular_kind_schema(kind: &Kind, generator: &mut SchemaGenerator) -> Schema {
    match kind {
        Kind::Bool => scalar_schema(InstanceType::Boolean, None),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            scalar_schema(InstanceType::Integer, Some("int32"))
        }
        Kind::Uint32 | Kind::Fixed32 => scalar_schema(InstanceType::Integer, Some("uint32")),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            scalar_schema(InstanceType::String, Some("int64"))
        }
        Kind::Uint64 | Kind::Fixed64 => scalar_schema(InstanceType::String, Some("uint64")),
        Kind::Float | Kind::Double => scalar_schema(InstanceType::Number, None),
        Kind::String => scalar_schema(InstanceType::String, None),
        Kind::Bytes => scalar_schema(InstanceType::String, Some("byte")),
        Kind::Enum(enum_desc) => enum_ref_schema(enum_desc, generator),
        Kind::Message(msg_desc) => message_ref_or_well_known(msg_desc, generator),
    }
}

fn field_schema(field: &FieldDescriptor, generator: &mut SchemaGenerator) -> Schema {
    if field.is_map() {
        let value_schema = match field.kind() {
            Kind::Message(entry) => {
                singular_kind_schema(&entry.map_entry_value_field().kind(), generator)
            }
            other => singular_kind_schema(&other, generator),
        };
        return Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Object))),
            object: Some(Box::new(ObjectValidation {
                additional_properties: Some(Box::new(value_schema)),
                ..Default::default()
            })),
            ..Default::default()
        });
    }
    let item_schema = singular_kind_schema(&field.kind(), generator);
    if field.is_list() {
        return Schema::Object(SchemaObject {
            instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Array))),
            array: Some(Box::new(ArrayValidation {
                items: Some(SingleOrVec::Single(Box::new(item_schema))),
                ..Default::default()
            })),
            ..Default::default()
        });
    }
    item_schema
}

fn build_message_schema(message: &MessageDescriptor, generator: &mut SchemaGenerator) -> Schema {
    if let Some(well_known) = well_known_message_schema(message) {
        return well_known;
    }
    let mut object = ObjectValidation::default();
    for field in message.fields() {
        object.properties.insert(
            field.json_name().to_owned(),
            field_schema(&field, generator),
        );
    }
    Schema::Object(SchemaObject {
        instance_type: Some(SingleOrVec::Single(Box::new(InstanceType::Object))),
        object: Some(Box::new(object)),
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{execution::v1 as execution, run::v1 as run};
    use serde_json::json;

    #[test]
    fn empty_pages_emit_their_typed_collection_fields() {
        assert_eq!(
            to_value(&run::GateList::default()).unwrap(),
            json!({"gates": [], "total": "0", "hasMore": false})
        );
        assert_eq!(
            to_value(&run::GateFiringList::default()).unwrap(),
            json!({"firings": [], "hasMore": false})
        );
    }

    #[test]
    fn optional_zero_and_explicit_clear_survive_json() {
        let policy = execution::PlacementPolicy {
            priority: Some(0),
            max_execution_setting: Some(
                execution::placement_policy::MaxExecutionSetting::ClearMaxExecution(
                    crate::value::v1::NullValue {},
                ),
            ),
            ..Default::default()
        };
        let value = to_value(&policy).unwrap();
        assert_eq!(value, json!({"priority": 0, "clearMaxExecution": {}}));
        assert_eq!(
            from_value::<execution::PlacementPolicy>(value).unwrap(),
            policy
        );
    }

    #[test]
    fn scalar_null_is_absent_but_supplied_defaults_and_clear_variants_are_present() {
        let session: crate::session::v1::Session = from_value(json!({
            "authoringComputePoolId": null
        }))
        .unwrap();
        assert_eq!(session.authoring_compute_pool_id, None);
        let policy: execution::WorkflowLaunchPolicy = from_value(json!({
            "defaults": {"placement": {"priority": null, "maxExecutionSeconds": null,
                "clearMaxExecution": {}}},
            "overrides": [{"placement": {"priority": 0}}]
        }))
        .unwrap();
        let placement = policy.defaults.unwrap().placement.unwrap();
        assert_eq!(placement.priority, None);
        assert!(matches!(
            placement.max_execution_setting,
            Some(execution::placement_policy::MaxExecutionSetting::ClearMaxExecution(_))
        ));
        assert_eq!(
            policy.overrides[0].placement.as_ref().unwrap().priority,
            Some(0)
        );
        assert!(from_value::<execution::PlacementPolicy>(json!({"priorty": null})).is_err());
    }

    #[test]
    fn malformed_json_never_silently_drops_fields_or_selectors() {
        for value in [
            json!({"priority": true}),
            json!({"priorty": 5}),
            json!({"maxExecutionSeconds": 1, "clearMaxExecution": {}}),
        ] {
            assert!(from_value::<execution::PlacementPolicy>(value).is_err());
        }
    }

    #[test]
    fn budget_encoding_is_lossless_beyond_javascript_integer_precision() {
        let budget = run::GateBudget {
            budget: Some(run::gate_budget::Budget::Remaining(u64::MAX)),
        };
        let value = to_value(&budget).unwrap();
        assert_eq!(value, json!({"remaining": u64::MAX.to_string()}));
        assert_eq!(from_value::<run::GateBudget>(value).unwrap(), budget);
    }

    #[test]
    fn proto_json_derives_descriptor_schema() {
        let root = schemars::schema_for!(ProtoJson<run::GateList>);
        let value = serde_json::to_value(root).unwrap();
        assert_eq!(value["title"], "GateList");
        assert_eq!(value["properties"]["gates"]["type"], "array");
        assert_eq!(value["properties"]["total"]["type"], "string");
        assert_eq!(value["properties"]["total"]["format"], "uint64");
        assert_eq!(value["properties"]["hasMore"]["type"], "boolean");
        assert!(value["definitions"]["Gate"].is_object());
    }
}
