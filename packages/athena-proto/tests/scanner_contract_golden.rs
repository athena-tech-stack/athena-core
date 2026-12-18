use athena_proto::runtime::scanner::v1::{scanner_frame, ScannerFrame, ScannerHello};
use prost::Message;

const SCANNER_HELLO_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/scanner_hello.hex");

#[test]
fn scanner_hello_matches_the_python_wire_fixture() {
    let message = ScannerFrame {
        body: Some(scanner_frame::Body::Hello(ScannerHello {
            protocol_revision: 8,
            language: "python".to_owned(),
            sdk_version: "0.1.0".to_owned(),
        })),
    };
    let wire_hex = message
        .encode_to_vec()
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();

    assert_eq!(wire_hex, SCANNER_HELLO_WIRE_HEX.trim());
}
