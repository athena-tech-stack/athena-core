// Athena Inspector Bridge — postMessage protocol client + Preact hooks
// Requires: window.athena (from core.js)


function isBridgeRecord(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isBridgeString(value) {
  return typeof value === 'string' && value.length > 0;
}

function isBridgeNullableString(value) {
  return value === null || isBridgeString(value);
}

/**
 * Validate one parent-to-inspector message before the bridge consumes it.
 *
 * @private
 * @param {*} value
 * @returns {Object|null}
 */
function parseParentMessage(value) {
  if (!isBridgeRecord(value) || typeof value.type !== 'string') return null;

  switch (value.type) {
    case 'init':
      return Number.isSafeInteger(value.subscription_generation)
        && value.subscription_generation >= 0
        && isBridgeString(value.inspector_id)
        && isBridgeString(value.lab_id)
        && isBridgeRecord(value.inputs)
        && Array.isArray(value.runs)
        && (value.saved_state === null || isBridgeRecord(value.saved_state))
        ? value : null;
    case 'run_context':
      return Number.isSafeInteger(value.subscription_generation)
        && value.subscription_generation >= 0 && Array.isArray(value.runs) ? value : null;
    case 'series_list':
      return isBridgeString(value.request_id)
        && Array.isArray(value.series)
        && isBridgeNullableString(value.next_cursor)
        ? value : null;
    case 'point_page':
      return isBridgeString(value.request_id)
        && isBridgeRecord(value.series)
        && Array.isArray(value.points)
        && typeof value.source_point_count === 'number'
        && isBridgeString(value.snapshot_upper_sequence)
        && typeof value.sampled === 'boolean'
        && typeof value.has_more === 'boolean'
        && isBridgeNullableString(value.next_cursor)
        ? value : null;
    case 'event_query':
      return isBridgeString(value.request_id) && Array.isArray(value.events) ? value : null;
    case 'run_profile':
      return isBridgeString(value.request_id) && (value.profile === null || isBridgeRecord(value.profile)) ? value : null;
    case 'artifact_data':
      return isBridgeString(value.request_id) && isBridgeRecord(value.artifact) ? value : null;
    case 'artifact_meta':
      return isBridgeString(value.request_id) && isBridgeRecord(value.artifact) ? value : null;
    case 'artifact_search':
      return isBridgeString(value.request_id)
        && Array.isArray(value.artifacts)
        && isBridgeNullableString(value.next_cursor)
        ? value : null;
    case 'metric_watch':
      if (!isBridgeString(value.subscription_id) || !isBridgeRecord(value.update)) return null;
      var update = value.update;
      if (update.type === 'loading') return value;
      if (update.type === 'error' && typeof update.error === 'string'
          && (update.series === undefined || isBridgeRecord(update.series))) return value;
      if (update.type === 'point' && isBridgeRecord(update.series) && isBridgeRecord(update.point)) return value;
      if (update.type === 'snapshot' && Array.isArray(update.series)) return value;
      return null;
    case 'artifacts_loaded':
      return isBridgeString(value.request_id) ? value : null;
    case 'artifact_watch':
      return isBridgeString(value.subscription_id) && Array.isArray(value.artifacts)
        && isBridgeNullableString(value.next_cursor) && typeof value.loading === 'boolean'
        && (value.error === null || typeof value.error === 'string') ? value : null;
    case 'event':
      return isBridgeString(value.subscription_id) && isBridgeRecord(value.event) ? value : null;
    case 'subscription_handoff':
      return isBridgeString(value.subscription_id) && isBridgeString(value.generation)
        && typeof value.ready === 'boolean'
        && (value.error === null || typeof value.error === 'string') ? value : null;
    case 'update_state':
      return isBridgeRecord(value.state) ? value : null;
    case 'error':
      return isBridgeString(value.code)
        && typeof value.message === 'string'
        && (value.request_id === undefined || isBridgeString(value.request_id))
        ? value : null;
    default:
      return null;
  }
}

// ============================================================
// AthenaBridge Class
// ============================================================

/**
 * Canonical inspector-to-parent protocol client.
 *
 * @public
 * @constructor
 * @property {InspectorRunContext[]} runs Admitted runs, populated by init.
 * @property {Object} inputs Inspector inputs, populated by init.
 * @property {string[]} artifactIds Artifact IDs supplied through inputs.artifacts.
 * @property {string|null} labId
 * @property {string|null} inspectorId
 * @property {Object|null} savedState
 */
function AthenaBridge() {
  this._handlers = {};
  this._pending = {};
  this._subscriptions = {};
  this._subscriptionRequests = {};
  this._subscriptionGeneration = null;
  this._subscriptionHandoffs = {};
  this._reqId = 0;
  this._reportedErrors = new WeakSet();
  this.runs = [];
  this.inputs = {};
  this.artifactIds = [];
  this.labId = null;
  this.inspectorId = null;
  this.savedState = null;

  var self = this;
  window.addEventListener('message', function(e) {
    if (e.source !== window.parent) return;
    var msg = parseParentMessage(e.data);
    if (!msg) return;
    self._dispatch(msg);
  });
}

AthenaBridge.prototype._genId = function(prefix) {
  return (prefix || 'req') + '_' + (++this._reqId) + '_' + Date.now();
};

AthenaBridge.prototype._dispatch = function(msg) {
  // The parent already presents every error response locally.
  if (msg.type === 'error') this._reportedErrors.add(msg);
  if (msg.request_id && this._pending[msg.request_id]) {
    var pending = this._pending[msg.request_id];
    delete this._pending[msg.request_id];
    if (msg.type === 'error') pending.reject(msg.code === 'REQUEST_CANCELLED' ? new DOMException(msg.message, 'AbortError') : msg);
    else pending.resolve(msg);
    return;
  }

  function emitHandlers(handlers, payload) {
    if (!handlers || handlers.length === 0) return;
    for (var i = 0; i < handlers.length; i++) {
      handlers[i](payload);
    }
  }

  // Route by type
  switch (msg.type) {
    case 'init':
      var resetSubscriptions = this._subscriptionGeneration !== msg.subscription_generation;
      if (resetSubscriptions) {
        // Responses from the previous context are deliberately discarded by the parent.
        // Settle their callers before init handlers can create replacement requests.
        var pendingRequests = this._pending;
        this._pending = {};
        var cancellation = new DOMException('Inspector request context changed', 'AbortError');
        Object.values(pendingRequests).forEach(function(request) { request.reject(cancellation); });
      }
      this._subscriptionGeneration = msg.subscription_generation;
      var subscriptions = Object.values(this._subscriptionRequests);
      this.inspectorId = msg.inspector_id;
      this.labId = msg.lab_id;
      var previousRuns = this.runs.map(function(run) { return run.id; }).sort();
      this.runs = msg.runs || [];
      var admittedRunIds = this.runs.map(function(run) { return run.id; });
      var selectionChanged = JSON.stringify(previousRuns) !== JSON.stringify(admittedRunIds.slice().sort());
      this.inputs = msg.inputs || {};
      this.artifactIds = Array.isArray(msg.inputs && msg.inputs.artifacts)
        ? msg.inputs.artifacts.slice()
        : [];
      this.savedState = msg.saved_state || null;
      emitHandlers(this._handlers.init, msg);
      if (resetSubscriptions || selectionChanged) {
        for (var i = 0; i < subscriptions.length; i++) {
          var request = subscriptions[i];
          // Init handlers may replace subscriptions synchronously. Replay only
          // surviving requests whose complete scope is still admitted.
          if (this._subscriptionRequests[request.subscription_id] !== request) continue;
          var runIds = request.type === 'watch_points'
            ? request.series.map(function(series) { return series.run_id; })
            : request.type === 'watch_artifacts'
              ? request.filter.run_ids : request.run_ids;
          if (!resetSubscriptions && runIds !== undefined) continue;
          if (runIds === undefined || runIds.every(function(id) { return admittedRunIds.indexOf(id) !== -1; })) {
            // Only an omitted scope follows the whole selection.
            if (!resetSubscriptions) this.send({ type: 'unsubscribe_events', subscription_id: request.subscription_id });
            this.send(request);
          }
        }
      }
      break;
    case 'run_context':
      if (msg.subscription_generation !== this._subscriptionGeneration) break;
      this.runs = msg.runs;
      emitHandlers(this._handlers.run_context, msg);
      break;
    case 'metric_watch':
      if (this._subscriptions[msg.subscription_id]) this._subscriptions[msg.subscription_id](msg.update);
      break;
    case 'artifact_watch':
      if (this._subscriptions[msg.subscription_id]) this._subscriptions[msg.subscription_id](msg);
      break;
    case 'event':
      var subId = msg.subscription_id;
      if (subId && this._subscriptions[subId]) {
        this._subscriptions[subId](msg.event);
      }
      emitHandlers(this._handlers.event, msg);
      break;
    case 'subscription_handoff':
      if (this._subscriptionHandoffs[msg.subscription_id]) {
        this._subscriptionHandoffs[msg.subscription_id](msg);
      }
      break;
    case 'artifact_data':
      emitHandlers(this._handlers.artifact_data, msg);
      break;
    case 'artifact_meta':
      emitHandlers(this._handlers.artifact_meta, msg);
      break;
    case 'update_state':
      emitHandlers(this._handlers.update_state, msg);
      break;
    case 'error':
      emitHandlers(this._handlers.error, msg);
      break;
  }
};

/**
 * Register a handler for one bridge response or lifecycle message type.
 *
 * @public
 * @param {string} type
 * @param {Function} handler
 * @returns {AthenaBridge}
 */
AthenaBridge.prototype.on = function(type, handler) {
  if (!this._handlers[type]) this._handlers[type] = [];
  this._handlers[type].push(handler);
  return this;
};

/**
 * Remove one handler, or every handler for the type when handler is omitted.
 *
 * @public
 * @param {string} type
 * @param {Function=} handler
 * @returns {AthenaBridge}
 */
AthenaBridge.prototype.off = function(type, handler) {
  var handlers = this._handlers[type];
  if (!handlers || handlers.length === 0) return this;
  if (!handler) {
    delete this._handlers[type];
    return this;
  }
  this._handlers[type] = handlers.filter(function(h) { return h !== handler; });
  if (this._handlers[type].length === 0) delete this._handlers[type];
  return this;
};

/**
 * Announce that the inspector is ready to receive its init message.
 *
 * @public
 * @returns {AthenaBridge}
 */
AthenaBridge.prototype.ready = function() {
  window.parent.postMessage({
    type: 'ready'
  }, '*');
  return this;
};

/**
 * Send one canonical protocol message to the inspector parent.
 *
 * @private
 * @param {Object} message
 * @returns {AthenaBridge}
 */
AthenaBridge.prototype.send = function(message) {
  window.parent.postMessage(message, '*');
  return this;
};

function isRequestCancelled(error) {
  return error && error.name === 'AbortError';
}

function requestBridge(bridge, id, message, signal) {
  // The parent owns deadlines and Retry-After waits. The iframe does not run a second recovery timer.
  return new Promise(function(resolve, reject) {
    function cleanup() { if (signal) signal.removeEventListener('abort', cancel); }
    function cancel() {
      if (bridge._pending[id] !== pending) return;
      delete bridge._pending[id];
      bridge.send({ type: 'cancel_request', request_id: id });
      pending.reject(signal.reason || new DOMException('Inspector request cancelled', 'AbortError'));
    }
    var pending = {
      resolve: function(value) { cleanup(); resolve(value); },
      reject: function(error) {
        cleanup();
        bridge.reportError(error, true, 'data');
        reject(error);
      }
    };
    if (signal && signal.aborted) {
      pending.reject(signal.reason || new DOMException('Inspector request cancelled', 'AbortError'));
      return;
    }
    bridge._pending[id] = pending;
    if (signal) signal.addEventListener('abort', cancel, { once: true });
    window.parent.postMessage(message, '*');
  });
}

/**
 * Read the persisted launch profile of one admitted run. Returns null when the
 * run has no recorded profile. Profiles are fetched on demand without caching.
 *
 * @public
 * @param {string} runId
 * @param {{signal?: AbortSignal}=} options
 * @returns {Promise<Object|null>}
 */
AthenaBridge.prototype.getRunProfile = function(runId, options) {
  if (!isBridgeString(runId)) return Promise.reject(new Error('getRunProfile requires a run ID'));
  var id = this._genId('profile');
  return requestBridge(this, id, {type: 'get_run_profile', request_id: id, run_id: runId}, options && options.signal)
    .then(function(response) { return response.profile; });
};

/**
 * List metric-series summaries for the admitted runs.
 *
 * @public
 * @param {MetricSeriesListOptions} options
 * @returns {Promise<MetricSeriesListResult>}
 */
AthenaBridge.prototype.listSeries = function(options) {
  if (!options || !Array.isArray(options.run_ids)) {
    return Promise.reject(new Error('listSeries requires a run ID array'));
  }
  if (options.run_ids.length === 0) return Promise.resolve({ series: [], next_cursor: null });
  var id = this._genId('ls');
  return requestBridge(this, id, {
      type: 'list_series',
      request_id: id,
      options: options
  }).then(function(msg) {
    return {
      series: msg.series || [],
      next_cursor: msg.next_cursor || null
    };
  });
};

/**
 * Read one page or sample of points for an exact metric-series key.
 *
 * @public
 * @param {MetricPointReadRequest} request
 * @returns {Promise<MetricPointPage>}
 */
AthenaBridge.prototype.readPoints = function(request) {
  var id = this._genId('rp');
  return requestBridge(this, id, {
    type: 'read_points',
    request_id: id,
    request: request
  });
};

/**
 * Fetch one admitted artifact's whole content; range and streaming reads are not supported.
 *
 * @public
 * @param {string} artifactId
 * @param {{signal?: AbortSignal}=} options Cancels this consumer's read.
 * @returns {Promise<InspectorArtifactDataResponse>}
 */
AthenaBridge.prototype.fetchArtifact = function(artifactId, options) {
  var id = this._genId('fa');
  return requestBridge(this, id, {
    type: 'fetch_artifact',
    request_id: id,
    artifact_id: artifactId
  }, options && options.signal).then(function(msg) {
    return { artifact: msg.artifact, data: msg.data };
  });
};

/**
 * Fetch metadata for one admitted artifact.
 *
 * @public
 * @param {string} artifactId
 * @returns {Promise<InspectorArtifactMeta>}
 */
AthenaBridge.prototype.getArtifactMeta = function(artifactId) {
  var id = this._genId('am');
  return requestBridge(this, id, {
    type: 'get_artifact_meta',
    request_id: id,
    artifact_id: artifactId
  }).then(function(msg) {
    return msg.artifact;
  });
};

/**
 * Query durable events for admitted runs; [] returns no events.
 *
 * @public
 * @param {string|string[]} runIds
 * @param {InspectorEventQueryFilter=} filter
 * @param {number=} limit Defaults to 1000 and is clamped to 1–1000.
 * @returns {Promise<InspectorEventQueryResult>}
 */
AthenaBridge.prototype.queryEvents = function(runIds, filter, limit) {
  if (Array.isArray(runIds) && runIds.length === 0) return Promise.resolve({ events: [] });
  var id = this._genId('qe');
  return requestBridge(this, id, {
    type: 'query_events',
    request_id: id,
    run_ids: Array.isArray(runIds) ? runIds : [runIds],
    filter: filter || {},
    limit: typeof limit === 'number' ? limit : 1000
  }).then(function(msg) {
    return { events: msg.events || [] };
  });
};

/**
 * Search admitted artifacts with one filter object.
 *
 * @public
 * @param {InspectorArtifactFilter=} filter
 * @returns {Promise<InspectorArtifactSearchResult>}
 */
AthenaBridge.prototype.searchArtifacts = function(filter) {
  if (filter && Array.isArray(filter.run_ids) && filter.run_ids.length === 0) {
    return Promise.resolve({ artifacts: [], next_cursor: null });
  }
  var id = this._genId('sa');
  return requestBridge(this, id, {
    type: 'search_artifacts',
    request_id: id,
    filter: filter || {}
  }).then(function(msg) {
    return {
      artifacts: msg.artifacts || [],
      next_cursor: msg.next_cursor || null
    };
  });
};

/**
 * Subscribe to admitted runs; an empty run list creates no subscription.
 *
 * @public
 * @param {string|string[]} runIds
 * @param {InspectorEventSubscriptionFilter=} filter
 * @param {function(Object): void} callback
 * @param {function(Object): void=} onHandoff Reconcile snapshots when ready; retain data while catching up.
 * @returns {string} Subscription ID.
 */
AthenaBridge.prototype.subscribeEvents = function(runIds, filter, callback, onHandoff) {
  if (typeof runIds === 'string') runIds = [runIds];
  var subId = this._genId('sub');
  if (runIds.length === 0) return subId;
  this._subscriptions[subId] = callback;
  if (onHandoff) this._subscriptionHandoffs[subId] = onHandoff;
  this._startSubscription({
    type: 'subscribe_events',
    subscription_id: subId,
    run_ids: runIds,
    filter: filter || {}
  });
  return subId;
};

// Retain the exact request so parent-owned resets can restore imperative and
// hook-owned subscriptions alike, even when the query itself has not changed.
AthenaBridge.prototype._startSubscription = function(request) {
  this._subscriptionRequests[request.subscription_id] = request;
  this.send(request);
};

/**
 * End one live event subscription.
 *
 * @public
 * @param {string} subscriptionId
 */
AthenaBridge.prototype.unsubscribeEvents = function(subscriptionId) {
  if (!this._subscriptionRequests[subscriptionId]) return;
  delete this._subscriptionRequests[subscriptionId];
  delete this._subscriptions[subscriptionId];
  delete this._subscriptionHandoffs[subscriptionId];
  window.parent.postMessage({
    type: 'unsubscribe_events',
    subscription_id: subscriptionId
  }, '*');
};

function metricSeriesKeyId(series) {
  return JSON.stringify([series.run_id, series.node_id == null ? null : series.node_id, series.name]);
}


function metricLiveHeadroom(maxPoints) {
  return Math.max(1, Math.floor(maxPoints / 5));
}

function sequenceAfter(value, previous) {
  var left = String(value || '0').replace(/^0+(?=\d)/, '');
  var right = String(previous || '0').replace(/^0+(?=\d)/, '');
  return left.length !== right.length ? left.length > right.length : left > right;
}

function metricPointFromEvent(event) {
  if (!event || event.event_type !== 'metric' || !event.payload) return null;
  if (typeof event.payload.value !== 'number' || !isFinite(event.payload.value)) return null;
  return {
    event_id: String(event.id),
    run_sequence: String(event.run_sequence),
    execution_attempt_id: event.execution_attempt_id || null,
    value: event.payload.value,
    step: typeof event.payload.step === 'number' && isFinite(event.payload.step)
      ? event.payload.step
      : null,
    created_at: event.created_at || ''
  };
}

function metricSeriesKeyFromEvent(event) {
  if (!metricPointFromEvent(event) || !event.run_id || !event.event_name) return null;
  return {
    run_id: event.run_id,
    node_id: event.node_id == null ? null : event.node_id,
    name: event.event_name
  };
}

/**
 * Watch sampled history and immediate live points. The parent owns automatic
 * resampling, reconnect recovery, and rate-limit waiting; authors do not schedule reads.
 *
 * @public
 * @param {MetricWatchOptions} options Exact series; max_points defaults to 1000 and is clamped to 2–1000.
 * @param {function(MetricSnapshotUpdate|MetricLivePointUpdate|MetricWatchLoadingUpdate|MetricWatchErrorUpdate): void} callback Snapshots replace a series and may include live tail; background errors retain the stream.
 * @returns {string} Subscription ID.
 */
AthenaBridge.prototype.watchPoints = function(options, callback) {
  var series = options && Array.isArray(options.series) ? options.series.slice() : [];
  if (series.length === 0) throw new Error('watchPoints requires at least one metric series');
  if (typeof callback !== 'function') throw new Error('watchPoints requires a callback');
  if (options.max_points !== undefined) throw new Error('Use mode.max_points for watchPoints');
  var mode = options.mode || { kind: 'sampled' };
  if (mode.kind !== 'sampled') throw new Error('watchPoints requires sampled mode; raw history uses readPoints');
  var maxPoints = typeof mode.max_points === 'number'
    ? Math.min(Math.max(Math.floor(mode.max_points), 2), 1000) : 1000;
  var id = 'metrics_' + (++this._reqId);
  var self = this;
  this._subscriptions[id] = function(update) {
    if (update.type === 'error') {
      var error = Object.assign(new Error(update.error), { failure: update.failure, retry_after_ms: update.retry_after_ms });
      // The trusted parent owns this failure observation. Callers may still render it.
      self._reportedErrors.add(error);
      callback({ type: 'error', error: error, series: update.series });
    } else callback(update);
  };
  this._startSubscription({ type: 'watch_points', subscription_id: id, series: series, mode: { kind: 'sampled', max_points: maxPoints } });
  return id;
};

/**
 * Report an inspector-rendering error to the parent.
 *
 * @public
 * @param {*} error
 * @param {boolean=} recoverable Defaults to true; false means terminal.
 * @param {string=} kind Defaults to runtime; bridge and data identify failed requests.
 */
AthenaBridge.prototype.reportError = function(error, recoverable, kind) {
  if (isRequestCancelled(error)) return;
  if (error && (typeof error === 'object' || typeof error === 'function')) {
    if (this._reportedErrors.has(error)) return;
    this._reportedErrors.add(error);
  }
  var failure = {
    type: 'inspector_error', kind: kind || 'runtime',
    message: String(error && error.message || error).slice(0, 4096).replace(/[\uD800-\uDBFF]$/, ''),
    recoverable: recoverable !== false
  };
  if (error && error.stack) failure.stack = String(error.stack).slice(0, 8192).replace(/[\uD800-\uDBFF]$/, '');
  window.parent.postMessage(failure, '*');
};

/**
 * Persist lightweight UI state in the trusted parent's browser localStorage.
 * State must be JSON-serializable and no larger than 512 KiB. Persistence
 * failures are delivered to handlers registered for bridge `error` messages.
 *
 * @public
 * @param {Object} state
 */
AthenaBridge.prototype.saveState = function(state) {
  window.parent.postMessage({ type: 'save_state', state: state }, '*');
};

/** Clear persisted inspector UI state. @public */
AthenaBridge.prototype.clearState = function() {
  window.parent.postMessage({ type: 'clear_state' }, '*');
};

/**
 * Return the exact run IDs admitted to this inspector session.
 *
 * @public
 * @returns {string[]}
 */
AthenaBridge.prototype.getRunIds = function() {
  return this.runs.map(function(r) { return r.id; });
};

/**
 * Return the canonical color supplied for an admitted run.
 *
 * @public
 * @param {string} runId
 * @returns {string}
 */
AthenaBridge.prototype.getRunColor = function(runId) {
  for (var i = 0; i < this.runs.length; i++) {
    if (this.runs[i].id === runId) return this.runs[i].color;
  }
  throw new Error('Run is not admitted to this inspector: ' + runId);
};

/**
 * Return the admitted name, a numbered fallback, an unknown ID's first eight
 * characters, or "unknown" without an ID.
 *
 * @public
 * @param {string} runId
 * @returns {string}
 */
AthenaBridge.prototype.getRunName = function(runId) {
  for (var i = 0; i < this.runs.length; i++) {
    if (this.runs[i].id === runId) return this.runs[i].name || 'Run ' + (i + 1);
  }
  return runId ? String(runId).slice(0, 8) : 'unknown';
};

// ============================================================
// Preact Hooks
// ============================================================

// Data and status belong to one bridge/query. A new query gets its initial
// projection synchronously, before passive effects run. Retained subscriptions
// use identity-owned resources below; unrelated query status never carries over.
function useQueryState(bridge, query, initial) {
  var stored = athena.useState(null);
  function valueFor(owner) {
    if (owner && owner.bridge === bridge && owner.query === query) return owner.value;
    return initial(owner && owner.bridge === bridge ? owner.value : null);
  }
  return [valueFor(stored[0]), function(update) {
    stored[1](function(owner) {
      var value = valueFor(owner);
      var patch = typeof update === 'function' ? update(value) : update;
      return { bridge: bridge, query: query, value: Object.assign({}, value, patch) };
    });
  }];
}

/**
 * Return the component's singleton bridge and announce readiness once.
 *
 * @public
 * @returns {AthenaBridge}
 */
function useBridge() {
  var ref = athena.useRef(null);
  if (!ref.current) {
    ref.current = new AthenaBridge();
    ref.current.ready();
  }
  return ref.current;
}

/**
 * Return init data after the bridge receives the parent init message.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @returns {InspectorInitMessage|null}
 */
function useInit(bridge) {
  var _s = athena.useState(null);
  var initData = _s[0], setInitData = _s[1];

  athena.useEffect(function() {
    if (!bridge) return;

    // Handle race where init arrived before this effect registered.
    if (bridge.inspectorId || bridge.labId || (bridge.runs && bridge.runs.length > 0)) {
      setInitData({
        type: 'init',
        subscription_generation: bridge._subscriptionGeneration,
        inspector_id: bridge.inspectorId || null,
        lab_id: bridge.labId || null,
        runs: bridge.runs || [],
        inputs: bridge.inputs || {},
        saved_state: bridge.savedState || null,
      });
    }

    function receiveInit(msg) {
      setInitData(msg);
    }
    function receiveRunContext(msg) {
      setInitData(function(previous) {
        return previous ? Object.assign({}, previous, { runs: msg.runs }) : previous;
      });
    }
    bridge.on('init', receiveInit);
    bridge.on('run_context', receiveRunContext);
    return function() {
      bridge.off('init', receiveInit);
      bridge.off('run_context', receiveRunContext);
    };
  }, [bridge]);

  return initData;
}

// Retained resources belong to one bridge and filter, and are reconciled by identity.
// The render projection excludes removed resources before passive cleanup runs.
function useResources(bridge, identity, keys, start, initial) {
  var current = athena.useRef(null);
  var revision = athena.useState(0);
  if (!current.current || current.current.bridge !== bridge || current.current.identity !== identity) {
    current.current = { bridge: bridge, identity: identity, entries: new Map() };
  }
  var owner = current.current;
  var selected = new Map(keys.map(function(key) { return [JSON.stringify(key), key]; }));
  owner.selected = selected;
  function changed() { if (current.current === owner) revision[1](function(n) { return n + 1; }); }
  athena.useEffect(function() {
    return function() {
      owner.entries.forEach(function(entry) { if (entry.stop) entry.stop(); });
      owner.entries.clear();
    };
  }, [owner]);
  athena.useEffect(function() {
    var mutated = false;
    owner.entries.forEach(function(entry, id) {
      if (selected.has(id)) return;
      owner.entries.delete(id);
      if (entry.stop) entry.stop();
      mutated = true;
    });
    if (bridge) selected.forEach(function(key, id) {
      if (owner.entries.has(id)) return;
      var entry = { value: initial(key), stop: null };
      owner.entries.set(id, entry);
      function isCurrent() { return current.current === owner && owner.selected.has(id) && owner.entries.get(id) === entry; }
      entry.stop = start(key, function(change) {
        if (!isCurrent()) return;
        entry.value = Object.assign({}, entry.value, typeof change === 'function' ? change(entry.value) : change);
        changed();
      }, isCurrent);
      mutated = true;
    });
    if (mutated) changed();
  });
  return Array.from(selected, function(pair) {
    var entry = owner.entries.get(pair[0]);
    return entry ? entry.value : initial(pair[1]);
  });
}

function observeSeriesList(bridge, options, update) {
  var cancelled = false;
  var subscriptionId = null;
  var snapshotReady = false;
  var buffered = {};
  var knownSeries = {};
  var discoveryInFlight = {};
  var handoffError = null;
  var ready = false;
  var reading = false;
  var refreshPending = false;
  function rememberSeries(summaries) {
    for (var i = 0; i < summaries.length; i++) {
      knownSeries[metricSeriesKeyId(summaries[i].key)] = true;
    }
  }

  function discoverSeries(event) {
    if (cancelled || !snapshotReady) return;
    var key = metricSeriesKeyFromEvent(event);
    if (!key) return;
    var keyId = metricSeriesKeyId(key);
    if (knownSeries[keyId] || discoveryInFlight[keyId]) return;
    discoveryInFlight[keyId] = true;
    async function readDiscoveredSeries() {
      var cursor;
      do {
        var page = await bridge.listSeries({
          run_ids: [key.run_id], metric_names: [key.name],
          node_id: options.target ? undefined : key.node_id,
          target: options.target, limit: 1000, cursor: cursor
        });
        if (cancelled) return null;
        var summary = (page.series || []).find(function(item) { return metricSeriesKeyId(item.key) === keyId; });
        if (summary) return summary;
        cursor = page.next_cursor;
      } while (cursor);
      return null;
    }
    readDiscoveredSeries().then(function(summary) {
      if (cancelled) return;
      delete discoveryInFlight[keyId];
      // Frozen identities do not change. Remember excluded keys for this query.
      knownSeries[keyId] = true;
      if (!summary) return;
      update(function(previous) {
        var current = previous && Array.isArray(previous.series) ? previous.series : [];
        for (var i = 0; i < current.length; i++) {
          if (metricSeriesKeyId(current[i].key) === keyId) return previous;
        }
        return {
          series: current.concat([summary]),
          next_cursor: previous ? previous.next_cursor : null
        };
      });
    }).catch(function(error) {
      if (cancelled || isRequestCancelled(error)) return;
      delete discoveryInFlight[keyId];
      update({ error: error, loading: false });
      bridge.reportError(error, true, 'data');
    });
  }

  var filter = { event_type: 'metric' };
  if (options.metric_names) filter.names = options.metric_names;
  if (options.node_id != null) filter.node_id = options.node_id;
  function receiveEvent(event) {
    if (snapshotReady) {
      discoverSeries(event);
      return;
    }
    var key = metricSeriesKeyFromEvent(event);
    if (!key) return;
    var keyId = metricSeriesKeyId(key);
    if (buffered[keyId]) return;
    buffered[keyId] = event;
  }
  function fail(error) {
    if (cancelled || isRequestCancelled(error)) return;
    update({ error: error, loading: false });
    bridge.reportError(error, true, 'data');
  }
  function readWhenReady() {
    if (cancelled || !ready || reading) return;
    reading = true;
    refreshPending = false;
    snapshotReady = false;
    update({ loading: true, error: null });
    async function readCatalog() {
      var series = [], cursor = options.cursor;
      do {
        var page = await bridge.listSeries(Object.assign({}, options, { cursor: cursor }));
        if (cancelled) return null;
        series = series.concat((page.series || []).filter(function(summary) { return options.run_ids.indexOf(summary.key.run_id) !== -1; }));
        cursor = page.next_cursor;
      } while (cursor);
      return { series: series, next_cursor: null };
    }
    readCatalog().then(function(next) {
      if (cancelled || handoffError) return;
      rememberSeries(next.series || []);
      snapshotReady = true;
      update(Object.assign({}, next, { loading: false, error: null }));
      var pendingEvents = buffered;
      buffered = {};
      var pendingKeys = Object.keys(pendingEvents);
      for (var i = 0; i < pendingKeys.length; i++) {
        discoverSeries(pendingEvents[pendingKeys[i]]);
      }
    }).catch(function(error) {
      fail(error);
    }).finally(function() {
      reading = false;
      if (refreshPending) readWhenReady();
    });
  }
  function handoffChanged(handoff) {
    handoffError = handoff.error;
    ready = handoff.ready && !handoff.error;
    refreshPending = true;
    if (handoff.error) { fail(new Error(handoff.error)); return; }
    readWhenReady();
  }
  subscriptionId = bridge.subscribeEvents(options.run_ids, filter, receiveEvent, handoffChanged);
  return function() {
    cancelled = true;
    if (subscriptionId) bridge.unsubscribeEvents(subscriptionId);
  };
}

/**
 * Discover every catalog page, then newly emitted series. limit is a page size.
 * The hook subscribes before listing to avoid a discovery gap and unsubscribes on cleanup.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @param {MetricSeriesListOptions} options
 * @returns {[MetricSeriesListResult, boolean, *]} [result, loading, error]
 */
function useSeriesList(bridge, options) {
  var filters = Object.assign({}, options); delete filters.run_ids;
  var ids = options && options.run_ids || [];
  // A supplied cursor is scoped to its whole query. Ordinary discovery is per Run.
  var scopes = ids.length === 0 ? [] : options && options.cursor ? [ids] : ids.map(function(id) { return [id]; });
  var states = useResources(bridge, JSON.stringify(filters), scopes, function(runIds, update) {
    return observeSeriesList(bridge, Object.assign({}, filters, { run_ids: runIds }), update);
  }, function() { return { series: [], loading: !!bridge, error: null }; });
  return [{ series: states.flatMap(function(state) { return state.series; }), next_cursor: null },
    states.some(function(state) { return state.loading; }),
    (states.find(function(state) { return state.error; }) || {}).error || null];
}

/**
 * Return bounded whole-run samples plus live points; refresh instead of sliding.
 * Discovers all matching series through pagination; max_points is clamped to 2–1000.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @param {MetricSeriesHookOptions} options
 * @returns {[Array<{key: MetricSeriesKey, points: MetricPoint[]}>, boolean, *]} [series, loading, error]
 */
function useMetricSeries(bridge, options) {
  var catalog = useSeriesList(bridge, options ? {
    run_ids: options.run_ids, metric_names: options.metric_names, node_id: options.node_id, target: options.target
  } : null);
  var maxPoints = options && typeof options.max_points === 'number'
    ? Math.min(Math.max(Math.floor(options.max_points), 2), 1000) : 1000;
  var headroom = metricLiveHeadroom(maxPoints);
  var states = useResources(bridge, JSON.stringify([maxPoints, options && options.target]),
    catalog[0].series.map(function(summary) { return { run_id: summary.key.run_id, node_id: summary.key.node_id, name: summary.key.name }; }), function(key, updateState) {
      var id = bridge.watchPoints({ series: [key], mode: { kind: 'sampled', max_points: maxPoints } }, function(update) {
        if (update.type === 'loading') updateState({ loading: true, error: null });
        else if (update.type === 'error') updateState({ loading: false, error: update.error });
        else if (update.type === 'snapshot') {
          var page = update.series.find(function(page) { return metricSeriesKeyId(page.series) === metricSeriesKeyId(key); });
          if (page) updateState({ points: page.points || [], loading: false, error: null });
        } else if (update.type === 'point') updateState(function(previous) {
          var points = previous.points.concat([update.point]);
          if (points.length > maxPoints + headroom) points.splice(maxPoints, points.length - maxPoints - headroom);
          return { points: points };
        });
      });
      return function() { bridge.unsubscribeEvents(id); };
    }, function(key) { return { key: key, points: [], loading: !!bridge, error: null }; });
  return [states.map(function(state) { return { key: state.key, points: state.points }; }),
    catalog[1] || states.some(function(state) { return state.loading; }),
    catalog[2] || (states.find(function(state) { return state.error; }) || {}).error || null];
}

function sortEventsOldestFirst(a, b) {
  // Global decimal IDs own bounded history order. Per-Run sequences continue
  // to own live coverage; timestamps and transport order do not define it.
  return sequenceAfter(a.id, b.id) ? 1 : (sequenceAfter(b.id, a.id) ? -1 : 0);
}

function mergeBoundedEvents(previous, incoming, limit) {
  var byId = {};
  previous.concat(incoming).forEach(function(event) {
    if (event && event.id) byId[event.id] = event;
  });
  var merged = Object.keys(byId).map(function(id) { return byId[id]; });
  merged.sort(sortEventsOldestFirst);
  return merged.slice(Math.max(0, merged.length - limit));
}

/**
 * Return bounded durable event history reconciled at each live handoff.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @param {string|string[]} runIds
 * @param {InspectorEventQueryFilter=} filter
 * @param {number=} limit Defaults to 1000 and is clamped to 1–1000.
 * @returns {{events: Object[], loading: boolean, error: *}}
 */
function useEvents(bridge, runIds, filter, limit) {
  var ids = typeof runIds === 'string' ? [runIds] : (runIds || []);
  var boundedLimit = typeof limit === 'number' ? Math.min(Math.max(Math.floor(limit), 1), 1000) : 1000;
  var states = useResources(bridge, JSON.stringify([filter, boundedLimit]), ids, function(runId, update) {
    var cancelled = false, ready = false, reading = false, dirty = false, handoffError = null;
    function fail(error) {
      if (cancelled || isRequestCancelled(error)) return;
      update({ error: error, loading: false });
      bridge.reportError(error, true, 'data');
    }
    function refresh() {
      if (cancelled || !ready || reading) return;
      reading = true; dirty = false;
      update({ loading: true, error: null });
      bridge.queryEvents([runId], filter, boundedLimit).then(function(result) {
        if (cancelled || handoffError) return;
        update(function(previous) {
          return { events: mergeBoundedEvents(result.events || [], previous.events, boundedLimit), loading: false, error: null };
        });
      }).catch(fail).finally(function() { reading = false; if (dirty) refresh(); });
    }
    var id = bridge.subscribeEvents([runId], {
      event_type: filter && filter.event_type,
      names: filter && filter.event_name ? [filter.event_name] : undefined,
      node_id: filter && filter.node_id
    }, function(event) {
      update(function(previous) { return { events: mergeBoundedEvents(previous.events, [event], boundedLimit) }; });
    }, function(handoff) {
      handoffError = handoff.error;
      ready = handoff.ready && !handoff.error; dirty = true;
      if (handoff.error) fail(new Error(handoff.error));
      else refresh();
    });
    return function() { cancelled = true; bridge.unsubscribeEvents(id); };
  }, function() { return { events: [], loading: !!bridge, error: null }; });
  return {
    events: mergeBoundedEvents([], states.flatMap(function(state) { return state.events; }), boundedLimit),
    loading: states.some(function(state) { return state.loading; }),
    error: (states.find(function(state) { return state.error; }) || {}).error || null
  };
}

/**
 * Return cursor-paginated artifact metadata and keep it current with live
 * artifact_written events. Artifact contents are fetched separately.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @param {InspectorArtifactFilter=} filter
 * @returns {{artifacts: InspectorArtifactMeta[], loading: boolean, error: *, next_cursor: string|null, loadMore: function(): Promise<void>}}
 */
function useArtifacts(bridge, filter) {
  var init = useInit(bridge);
  var ids = filter && filter.run_ids !== undefined ? filter.run_ids
    : (init ? init.runs : bridge && bridge.runs || []).map(function(run) { return run.id; });
  var filters = Object.assign({}, filter); delete filters.run_ids;
  var scopes = ids.length === 0 ? [] : filters.selection === 'latest_per_run' ? ids.map(function(id) { return [id]; }) : [ids];
  var states = useResources(bridge, JSON.stringify(filters), scopes, function(runIds, updateState, isCurrent) {
    var id = 'artifacts_' + (++bridge._reqId);
    bridge._subscriptions[id] = function(update) {
      var error = update.error ? Object.assign(new Error(update.error), { failure: update.failure, retry_after_ms: update.retry_after_ms }) : null;
      if (error) bridge._reportedErrors.add(error);
      updateState({ artifacts: update.artifacts, next_cursor: update.next_cursor, loading: update.loading, error: error });
    };
    updateState({ loadMore: function() {
      if (!isCurrent() || filters.selection === 'latest_per_run') return Promise.resolve();
      return requestBridge(bridge, 'load_' + (++bridge._reqId), {
        type: 'load_artifacts', request_id: 'load_' + bridge._reqId, subscription_id: id
      });
    } });
    bridge._startSubscription({ type: 'watch_artifacts', subscription_id: id, filter: Object.assign({}, filters, { run_ids: runIds }) });
    return function() { bridge.unsubscribeEvents(id); };
  }, function() { return { artifacts: [], next_cursor: null, loading: !!bridge, error: null }; });
  var paged = states[0];
  return {
    artifacts: states.flatMap(function(state) { return state.artifacts; }),
    next_cursor: filters.selection === 'latest_per_run' ? null : paged && paged.next_cursor || null,
    loading: states.some(function(state) { return state.loading; }),
    error: (states.find(function(state) { return state.error; }) || {}).error || null,
    loadMore: function() {
      return paged && !paged.loading && paged.next_cursor && paged.loadMore ? paged.loadMore() : Promise.resolve();
    }
  };
}

/**
 * Fetch one artifact using its canonical format and expose explicit state.
 * Cancels obsolete reads on artifact/context changes and unmount; cancellation is not an error state.
 *
 * @public
 * @param {AthenaBridge} bridge
 * @param {string} artifactId
 * @returns {{artifact: InspectorArtifactMeta|null, data: *, loading: boolean, error: *}}
 */
function useArtifact(bridge, artifactId) {
  var init = useInit(bridge);
  var generation = init ? init.subscription_generation : bridge && bridge._subscriptionGeneration;
  var query = JSON.stringify([artifactId, generation]);
  var enabled = !!(bridge && artifactId);
  var scoped = useQueryState(bridge, query, function() {
    return { artifact: null, data: null, loading: enabled, error: null };
  });
  var state = scoped[0], update = scoped[1];

  athena.useEffect(function() {
    update({ artifact: null, data: null, loading: enabled, error: null });
    if (!enabled) return;
    var controller = new AbortController();
    bridge.fetchArtifact(artifactId, { signal: controller.signal }).then(function(response) {
      if (controller.signal.aborted) return;
      update({ artifact: response.artifact, data: response.data, loading: false, error: null });
    }).catch(function(fetchError) {
      if (controller.signal.aborted || isRequestCancelled(fetchError)) return;
      update({ loading: false, error: fetchError });
      bridge.reportError(fetchError, true, 'data');
    });
    return function() { controller.abort(); };
  }, [bridge, query]);

  return state;
}
