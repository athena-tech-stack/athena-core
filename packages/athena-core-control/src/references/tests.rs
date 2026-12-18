use super::*;

fn urls() -> ReferenceUrls {
    ReferenceUrls::new("https://athena.example/research").unwrap()
}
fn link(kind: ReferenceType) -> ReferenceLink {
    ReferenceLink::resource(
        Uuid::from_u128(1),
        ReferenceTarget {
            kind,
            id: Uuid::from_u128(2),
        },
    )
}

#[test]
fn every_resource_round_trips_on_the_configured_deployment() {
    for kind in [
        ReferenceType::Note,
        ReferenceType::Session,
        ReferenceType::Agent,
        ReferenceType::Run,
        ReferenceType::Artifact,
        ReferenceType::Gate,
    ] {
        let link = link(kind);
        let url = urls().url(&link).unwrap();
        assert!(url.starts_with("https://athena.example/research/app/labs/"));
        assert_eq!(urls().parse(&url).unwrap(), Some(link));
    }
}

#[test]
fn inspector_links_require_an_explicit_run_selection() {
    let base = link(ReferenceType::Inspector);
    assert!(base.clone().normalize().is_err());
    assert!(urls().url(&base).is_err());
    assert!(urls()
        .parse(&format!(
            "https://athena.example/research/app/labs/{}/open/inspector/{}",
            base.lab_id, base.target.id
        ))
        .is_err());
}

#[test]
fn inspector_selection_round_trips_without_changing_identity_or_order() {
    let mut selected = link(ReferenceType::Inspector);
    selected.view = Some(ReferenceView::Inspector(InspectorReferenceView {
        run_ids: vec![Uuid::from_u128(4), Uuid::from_u128(3), Uuid::from_u128(4)],
    }));
    let selected = selected.normalize().unwrap();
    assert_eq!(selected.target, link(ReferenceType::Inspector).target);
    assert_eq!(
        selected.run_ids(),
        &[Uuid::from_u128(4), Uuid::from_u128(3)]
    );
    assert_eq!(
        urls().parse(&urls().url(&selected).unwrap()).unwrap(),
        Some(selected)
    );
}

#[test]
fn unsupported_views_and_ambiguous_urls_are_rejected() {
    let selected = ReferenceView::Inspector(InspectorReferenceView {
        run_ids: vec![Uuid::from_u128(4)],
    });
    let mut run = link(ReferenceType::Run);
    run.view = Some(selected);
    assert!(run.normalize().is_err());
    let url = urls().url(&link(ReferenceType::Run)).unwrap();
    for input in [
        format!("{url}/"),
        format!("{url}#node"),
        format!("{url}?tab=notes"),
        url.replace("/run/", "/Run/"),
        format!("athena://run/{}", Uuid::from_u128(2)),
    ] {
        assert!(urls().parse(&input).is_err(), "{input}");
    }
    assert!(serde_json::from_value::<ReferenceView>(
        serde_json::json!({"run_ids": [], "session_id": Uuid::nil()})
    )
    .is_err());
    assert!(serde_json::from_value::<ReferenceTarget>(
        serde_json::json!({"type":"gate", "id":Uuid::nil(), "run_id":Uuid::nil()})
    )
    .is_err());
}

#[test]
fn foreign_deployments_and_ordinary_web_paths_are_not_native_references() {
    for input in [
        "https://other.example/research/app/labs/1/open/run/2",
        "https://athena.example/research/docs",
        "https://athena.example/app/labs/1/open/run/2",
        "relative.md",
    ] {
        assert_eq!(urls().parse(input).unwrap(), None);
    }
    let foreign_lab = link(ReferenceType::Run);
    assert_eq!(
        urls()
            .parse(&urls().url(&foreign_lab).unwrap())
            .unwrap()
            .unwrap()
            .lab_id,
        foreign_lab.lab_id
    );
}
