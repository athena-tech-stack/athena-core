use super::*;
use athena_core_control_service::store::{MetricSeriesKey, MetricSeriesListFilter};

#[tokio::test]
async fn metric_samples_preserve_rounding_snapshots_and_selected_payloads() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let writer = PgCoreControlStore::new(pool);
    let mut events = Vec::new();
    for index in 0..8 {
        events.push(
            writer
                .append_event(
                    &Uuid::new_v4().to_string(),
                    EventAppend {
                        run_id: seed.run_a,
                        execution_attempt_id: Some(seed.metric_attempt_id),
                        event_type: "metric".into(),
                        event_name: Some("sampled".into()),
                        node_id: Some("metrics".into()),
                        payload: serde_json::json!({
                            "value": index as f64 / 8.0,
                            "step": index * 10,
                        }),
                    },
                )
                .await
                .unwrap()
                .event,
        );
    }
    let reads = generic_pool().await;
    let store = PgCoreControlStore::new(reads.clone());
    let key = MetricSeriesKey {
        run_id: seed.run_a,
        node_id: Some("metrics".into()),
        name: "sampled".into(),
    };
    for (source_count, max_points, indices) in [
        (0, 2, vec![]),
        (1, 2, vec![0]),
        (8, 2, vec![0, 7]),
        (8, 3, vec![0, 4, 7]),
        (8, 4, vec![0, 2, 5, 7]),
        (8, 5, vec![0, 2, 4, 5, 7]),
        (8, 20, (0..8).collect()),
        (5, 3, vec![0, 2, 4]),
    ] {
        let snapshot = if source_count == 0 {
            events[0].run_sequence - 1
        } else {
            events[source_count - 1].run_sequence
        };
        let sample = store
            .sample_metric_points(key.clone(), snapshot, max_points)
            .await
            .unwrap();
        assert_eq!(sample.source_point_count, source_count as i64);
        assert_eq!(sample.points.len(), indices.len());
        for (point, index) in sample.points.iter().zip(indices) {
            let event = &events[index];
            assert_eq!(point.event_id, event.id);
            assert_eq!(point.run_id, seed.run_a);
            assert_eq!(point.run_sequence, event.run_sequence);
            assert_eq!(point.execution_attempt_id, Some(seed.metric_attempt_id));
            assert_eq!(point.node_id, key.node_id);
            assert_eq!(point.metric_name, key.name);
            assert_eq!(point.value, event.payload["value"]);
            assert_eq!(point.step, event.payload["step"]);
            assert_eq!(point.created_at, event.created_at);
        }
    }
    for missing in [
        MetricSeriesKey {
            run_id: seed.run_b,
            ..key.clone()
        },
        MetricSeriesKey {
            node_id: None,
            ..key.clone()
        },
        MetricSeriesKey {
            name: "missing".into(),
            ..key
        },
    ] {
        let sample = store
            .sample_metric_points(missing, i64::MAX, 2)
            .await
            .unwrap();
        assert_eq!(sample.source_point_count, 0);
        assert!(sample.points.is_empty());
    }
    assert_generic_reuse(&reads, "selected_ordinals").await;
    reads.close().await;
}

#[tokio::test]
async fn named_metric_generic_plans_preserve_summaries_targets_and_cursors() {
    let Some(pool) = connect().await else { return };
    let seed = seed(&pool).await;
    let writer = PgCoreControlStore::new(pool);
    writer
        .append_event(
            &format!("rare-metric-{}", Uuid::new_v4()),
            EventAppend {
                run_id: seed.run_a,
                execution_attempt_id: Some(seed.metric_attempt_id),
                event_type: "metric".into(),
                event_name: Some("rare".into()),
                node_id: Some("metrics".into()),
                payload: serde_json::json!({"value": 0.75, "step": 9}),
            },
        )
        .await
        .unwrap();
    let reads = generic_pool().await;
    let store = PgCoreControlStore::new(reads.clone());
    let filter = MetricSeriesListFilter {
        run_ids: vec![seed.run_a, seed.run_b],
        metric_names: vec![],
        node_id: None,
        node_targets: None,
        after: None,
        limit: 100,
    };
    let all = store.list_metric_series(filter.clone()).await.unwrap();
    assert_eq!(all.len(), 3);
    let loss = all.iter().find(|s| s.key.name == "loss").unwrap();
    assert_eq!(loss.point_count, 2);
    assert_eq!(loss.first.value, 0.0);
    assert_eq!(loss.latest.value, 2.0);
    assert!(loss.first.run_sequence < loss.latest.run_sequence);
    let rare = all.iter().find(|s| s.key.name == "rare").unwrap();
    assert_eq!(rare.point_count, 1);
    assert_eq!(rare.first, rare.latest);
    assert_eq!(rare.latest.step, 9);
    assert_eq!(rare.latest.value, 0.75);
    for _ in 0..7 {
        for names in [
            vec![],
            vec![" "],
            vec!["loss"],
            vec![" rare ", "rare"],
            vec!["accuracy", "loss"],
            vec!["missing"],
        ] {
            let expected = all
                .iter()
                .filter(|row| {
                    names.iter().all(|name| name.trim().is_empty())
                        || names.iter().any(|name| name.trim() == row.key.name)
                })
                .cloned()
                .collect::<Vec<_>>();
            let page = store
                .list_metric_series(MetricSeriesListFilter {
                    metric_names: names.into_iter().map(str::to_owned).collect(),
                    ..filter.clone()
                })
                .await
                .unwrap();
            assert_eq!(page, expected);
        }
    }
    for names in [vec![], vec!["loss".to_owned(), "rare".to_owned()]] {
        let expected = all
            .iter()
            .filter(|row| names.is_empty() || names.contains(&row.key.name))
            .cloned()
            .collect::<Vec<_>>();
        let mut paged = vec![];
        let mut after: Option<MetricSeriesKey> = None;
        loop {
            let page = store
                .list_metric_series(MetricSeriesListFilter {
                    metric_names: names.clone(),
                    after: after.clone(),
                    limit: 1,
                    ..filter.clone()
                })
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            after = Some(page[0].key.clone());
            paged.extend(page);
            assert!(paged.len() <= expected.len());
        }
        assert_eq!(paged, expected);
        for (node, targets, matched) in [
            (Some("metrics"), None, true),
            (Some("absent"), None, false),
            (None, Some(vec![]), false),
            (None, Some(vec![(seed.run_b, "metrics".to_owned())]), false),
            (None, Some(vec![(seed.run_a, "metrics".to_owned())]), true),
        ] {
            let page = store
                .list_metric_series(MetricSeriesListFilter {
                    metric_names: names.clone(),
                    node_id: node.map(str::to_owned),
                    node_targets: targets,
                    ..filter.clone()
                })
                .await
                .unwrap();
            assert_eq!(page, if matched { expected.clone() } else { vec![] });
        }
    }
    assert_generic_reuse(&reads, "event_name = ANY($2)").await;
    assert_generic_reuse(&reads, "cardinality($2::text[]) = 0").await;
    reads.close().await;
}
