use super::*;

#[test]
fn placement_strategy_wire_values_are_exact() {
    assert_eq!(
        AttachmentPlacementStrategy::ReuseExisting.as_str(),
        "reuse_existing"
    );
    assert_eq!(AttachmentPlacementStrategy::Portable.as_str(), "portable");
    assert_eq!(
        AttachmentPlacementStrategy::PublishedHead.as_str(),
        "published_head"
    );
}
