# Events

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/events/progress/latest` | Get latest progress events for a run |
| `POST` | `/api/v1/metrics/points` | Read metric data points |
| `POST` | `/api/v1/metrics/series` | List metric series across runs |

## `GET /api/v1/events/progress/latest`

**Get latest progress events for a run**

Retrieve the latest per-node progress snapshot for a run.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `run_id` | `query` | `string` | yes |  |

#### Responses

- `200` — [`LatestProgressResponse`](#latestprogressresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/events/progress/latest" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/metrics/points`

**Read metric data points**

Read paginated scalar metric points for a selected run/node/metric series.

#### Request Body (`application/json`)

Schema: [`ReadMetricPointsRequest`](#readmetricpointsrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `mode` | [`MetricPointReadMode`](#metricpointreadmode) | yes |  |
| `series` | [`MetricSeriesRequestKey`](#metricseriesrequestkey) | yes |  |

#### Responses

- `200` — [`MetricPointPage`](#metricpointpage)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/metrics/points" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "mode": {
    "kind": "sampled",
    "max_points": 0
  },
  "series": {
    "name": "string",
    "node_id": "string",
    "run_id": "string"
  }
}'
```

## `POST /api/v1/metrics/series`

**List metric series across runs**

Discover available scalar metric series across one or more runs.

#### Request Body (`application/json`)

Schema: [`ListMetricSeriesRequest`](#listmetricseriesrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `metric_names` | `array` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `run_ids` | array<`string`> | no |  |
| `target` | [`NodeTarget`](#nodetarget) \| `null` | no |  |

#### Responses

- `200` — [`MetricSeriesListResult`](#metricserieslistresult)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/metrics/series" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "cursor": "string",
  "limit": 0,
  "metric_names": [
    "string"
  ],
  "node_id": "string",
  "run_ids": [],
  "target": null
}'
```

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `BlockRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blockKey` | `string` | no |  |
| `repoUrl` | `string` | no |  |

### `LatestProgressItemResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` (date-time) | yes |  |
| `current` | any JSON | yes |  |
| `event_id` | `string` | yes |  |
| `message` | any JSON | yes |  |
| `total` | any JSON | yes |  |

### `LatestProgressResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `progress` | `object` | yes |  |

### `ListMetricSeriesRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `metric_names` | `array` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `run_ids` | array<`string`> | no |  |
| `target` | [`NodeTarget`](#nodetarget) \| `null` | no |  |

### `MetricPoint`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` | yes |  |
| `event_id` | `string` | yes |  |
| `execution_attempt_id` | `string` \| `null` | yes |  |
| `run_sequence` | `string` | yes |  |
| `step` | `number` \| `null` | yes |  |
| `value` | `number` (double) | yes |  |

### `MetricPointPage`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `has_more` | `boolean` | yes |  |
| `next_cursor` | `string` \| `null` | yes |  |
| `points` | array<[`MetricPoint`](#metricpoint)> | yes |  |
| `sampled` | `boolean` | yes |  |
| `series` | [`MetricSeriesKey`](#metricserieskey) | yes |  |
| `snapshot_upper_sequence` | `string` | yes |  |
| `source_point_count` | `integer` (uint64) | yes |  |

### `MetricPointReadMode`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `kind` | `"sampled"` | yes |  |
| `max_points` | `integer` \| `null` | no |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `direction` | [`RunEventQueryDirection`](#runeventquerydirection) | no |  |
| `kind` | `"raw"` | yes |  |
| `limit` | `integer` \| `null` | no |  |
| `step` | `number` \| `null` | no |  |

### `MetricSeriesKey`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | yes |  |
| `run_id` | `string` | yes |  |

### `MetricSeriesListResult`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `next_cursor` | `string` \| `null` | yes |  |
| `series` | array<[`MetricSeriesSummary`](#metricseriessummary)> | yes |  |

### `MetricSeriesRequestKey`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | no |  |
| `run_id` | `string` | yes |  |

### `MetricSeriesSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `first` | [`MetricPoint`](#metricpoint) | yes |  |
| `key` | [`MetricSeriesKey`](#metricserieskey) | yes |  |
| `latest` | [`MetricPoint`](#metricpoint) | yes |  |
| `point_count` | `integer` (uint64) | yes |  |

### `NodeTarget`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node` | `string` | yes |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | yes |  |

### `ReadMetricPointsRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `mode` | [`MetricPointReadMode`](#metricpointreadmode) | yes |  |
| `series` | [`MetricSeriesRequestKey`](#metricseriesrequestkey) | yes |  |

### `RunEventQueryDirection`

Schema: `"forward"` \| `"backward"`
