// Athena Inspector Bridge public type contracts. Documentation only.

/**
 * Artifact search filter. Omitted run_ids selects all admitted runs; [] selects none.
 *
 * @typedef {Object} InspectorArtifactFilter
 * @property {NodeTarget=} target Mutually exclusive with node_id.
 * @property {'page'|'latest_per_run'=} selection Defaults to page; latest_per_run rejects limit/cursor.
 * @property {string[]=} run_ids
 * @property {string=} node_id
 * @property {string[]=} tags
 * @property {string=} name_pattern Case-insensitive SQL LIKE pattern within the name; % and _ are wildcards.
 * @property {string=} mime_type
 * @property {number=} limit Defaults to 1000 and is clamped to 1–1000.
 * @property {string=} cursor Opaque next_cursor from a previous search.
 */

/**
 * Parent-admitted run.
 *
 * @typedef {Object} InspectorRunContext
 * @property {string} id
 * @property {number} run_number Displayed run number.
 * @property {string} name
 * @property {string|null} branch
 * @property {string} status
 * @property {string} color
 */

/**
 * Initial parent-owned inspector context delivered after ready().
 *
 * @typedef {Object} InspectorInitMessage
 * @property {'init'} type
 * @property {number} subscription_generation Parent subscription lifetime.
 * @property {string} inspector_id
 * @property {string} lab_id
 * @property {Object} inputs
 * @property {InspectorRunContext[]} runs
 * @property {Object|null} saved_state
 */

/**
 * Metadata for one artifact with its original producer identity.
 *
 * @typedef {Object} InspectorArtifactMeta
 * @property {string} [matched_run_id] Query run selected by selection: latest_per_run.
 * @property {string} id
 * @property {string} name
 * @property {string|null} run_id
 * @property {string|null} format
 * @property {string|null} mime_type
 * @property {string|null} node_id
 * @property {string[]} tags
 * @property {Object} metadata
 * @property {number|null} size_bytes
 * @property {string|null} content_hash
 * @property {string|null} created_at
 */

/**
 * Artifact metadata response.
 *
 * @typedef {Object} InspectorArtifactMetaResponse
 * @property {'artifact_meta'} type
 * @property {string} request_id
 * @property {InspectorArtifactMeta} artifact
 */

/**
 * Result of fetching one artifact. JSON artifacts are decoded; every other
 * format is returned as an ArrayBuffer. All failures reject the request.
 *
 * @typedef {Object} InspectorArtifactDataResponse
 * @property {InspectorArtifactMeta} artifact
 * @property {*} data
 */

/**
 * Cursor-paginated artifact metadata across admitted runs.
 *
 * @typedef {Object} InspectorArtifactSearchResult
 * @property {InspectorArtifactMeta[]} artifacts
 * @property {string|null} next_cursor
 */

/**
 * Durable event query result for admitted runs.
 *
 * @typedef {Object} InspectorEventQueryResult
 * @property {Object[]} events
 */

/**
 * Public event filter accepted by queryEvents.
 *
 * @typedef {Object} InspectorEventQueryFilter
 * @property {string=} event_type
 * @property {string=} event_name
 * @property {string=} node_id
 */

/**
 * Public event filter accepted by subscribeEvents.
 *
 * @typedef {Object} InspectorEventSubscriptionFilter
 * @property {string=} event_type
 * @property {string[]=} names
 * @property {string=} node_id
 */

/**
 * @typedef {Object} MetricPoint
 * @property {string} event_id
 * @property {string} run_sequence
 * @property {string|null} execution_attempt_id
 * @property {number} value
 * @property {number|null} step
 * @property {string} created_at
 */

/**
 * @typedef {Object} MetricSeriesKey
 * @property {string} run_id
 * @property {string|null} node_id
 * @property {string} name
 */

/**
 * @typedef {Object} MetricSeriesSummary
 * @property {MetricSeriesKey} key
 * @property {number} point_count
 * @property {MetricPoint} first
 * @property {MetricPoint} latest
 */

/**
 * @typedef {Object} MetricSeriesListOptions
 * @property {NodeTarget=} target Mutually exclusive with node_id.
 * @property {string[]} run_ids Up to 1000 admitted run IDs; [] selects none.
 * @property {string[]=} metric_names
 * @property {string|null=} node_id
 * @property {number=} limit Defaults to 100; maximum 1000.
 * @property {string=} cursor
 */

/**
 * @typedef {Object} MetricSeriesListResult
 * @property {MetricSeriesSummary[]} series
 * @property {string|null} next_cursor
 */

/**
 * @typedef {Object} SampledMetricPointReadMode
 * @property {'sampled'} kind
 * @property {number=} max_points Defaults to 1000; range 2–1000.
 */

/**
 * @typedef {Object} MetricSnapshotUpdate
 * @property {'snapshot'} type
 * @property {MetricPointPage[]} series
 */

/**
 * @typedef {Object} MetricLivePointUpdate
 * @property {'point'} type
 * @property {MetricSeriesKey} series
 * @property {MetricPoint} point
 */

/**
 * @typedef {Object} MetricWatchLoadingUpdate
 * @property {'loading'} type
 */

/**
 * @typedef {Object} MetricWatchErrorUpdate
 * @property {'error'} type
 * @property {*} error
 * @property {MetricSeriesKey=} series Failed series; omitted for watch-wide authorization/handoff failure.
 */

/**
 * @typedef {Object} MetricSeriesHookOptions
 * @property {NodeTarget=} target Mutually exclusive with node_id.
 * @property {string[]} run_ids
 * @property {string[]=} metric_names
 * @property {string|null=} node_id
 * @property {number=} max_points Sample cap (2–1000, default 1000); view holds up to 20% extra live points (at least one).
 */

/**
 * @typedef {Object} RawMetricPointReadMode
 * @property {'raw'} kind
 * @property {number=} step Exact recorded step; omit for all steps. Repeated samples and retries remain distinct. Keep unchanged when continuing a cursor.
 * @property {number=} limit Defaults to 1000; maximum 1000.
 * @property {string=} cursor
 * @property {'forward'|'backward'=} direction Defaults to backward, starting latest-first and paging toward older points.
 */

/**
 * @typedef {Object} MetricPointReadRequest
 * @property {MetricSeriesKey} series
 * @property {SampledMetricPointReadMode|RawMetricPointReadMode} mode
 */

/**
 * @typedef {Object} MetricPointPage
 * @property {MetricSeriesKey} series
 * @property {MetricPoint[]} points
 * @property {number} source_point_count
 * @property {string} snapshot_upper_sequence
 * @property {boolean} sampled
 * @property {boolean} has_more
 * @property {string|null} next_cursor
 */

/**
 * @typedef {Object} MetricWatchOptions
 * @property {MetricSeriesKey[]} series
 * @property {SampledMetricPointReadMode=} mode Defaults to sampled history.
 */

/**
 * Canonical server-side selector. Node patterns are full-node Rust regular expressions;
 * block references match frozen repository identity and complete block key.
 *
 * @typedef {Object} NodeTarget
 * @property {string=} node Full-node pattern; supply exactly one of node or block.
 * @property {{repoUrl: string, blockKey: string}=} block Frozen block identity (athena.workflow.v1.BlockRef).
 */
