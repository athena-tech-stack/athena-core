// Athena Inspector UI Components — shared Preact components
// Requires: window.athena (core.js), THEME (theme.js), useSeriesList (bridge.js), formatValue (charts.js)

/**
 * Compact view heading with room for the host's floating controls.
 *
 * @public
 * @param {Object} props
 * @param {string} props.title
 * @param {string=} props.subtitle
 * @param {string=} props.status Optional readiness text; not a run status.
 * @returns {*}
 */
function InspectorViewHeader(props) {
  return athena.html`<header class="inspector-view-header">
    <div class="inspector-view-heading">
      <h1 class="inspector-view-title">${props.title}</h1>
      ${props.subtitle ? athena.html`<p class="inspector-meta">${props.subtitle}</p>` : null}
    </div>
    ${props.status ? athena.html`<span class="inspector-view-status" data-status><i class="inspector-dot"></i>${props.status}</span>` : null}
  </header>`;
}

/**
 * Controlled image review gallery. Previews preserve natural image proportions
 * with a muted caption below. Four thumbnail columns become two beside
 * the expanded preview. Callers own artifact fetching and selection persistence.
 *
 * @public
 * @param {Object} props
 * @param {Object[]} props.items Entries with src, label, alt, and optional metadata text.
 * @param {number} props.selected Selected item index.
 * @param {Function} props.onSelect Receives the selected index.
 * @param {*} props.header View heading.
 * @param {*=} props.legend Optional domain-specific preview legend.
 * @returns {*}
 */
function ImageGallery(props) {
  var item = props.items[props.selected];
  if (!item) return null;
  return athena.html`<main class="inspector-view inspector-gallery">
    ${props.header}
    <figure class="inspector-gallery-preview">
      <img id="selected-image" src=${item.src} alt=${item.alt || item.label} />
      <figcaption class="inspector-gallery-label">${item.label}</figcaption>
      ${props.legend}
    </figure>
    <nav class="inspector-gallery-thumbnails" aria-label="Sample selection">
      ${props.items.map(function(entry, index) {
        return athena.html`<button key=${entry.src} type="button" class="inspector-gallery-thumbnail"
          data-sample-index=${index} aria-label=${'Select sample ' + (index + 1)}
          aria-pressed=${index === props.selected ? 'true' : 'false'} onClick=${function() { props.onSelect(index); }}>
          <img src=${entry.src} alt=${entry.alt || entry.label} />
          <span>${'#' + String(index + 1).padStart(2, '0')}</span>
        </button>`;
      })}
    </nav>
    <footer class="inspector-gallery-meta">
      <span class="inspector-meta">${item.metadata || ''}</span>
      <span class="inspector-meta">${item.detail || ''}</span>
      <span class="inspector-meta">${props.items.length + ' / ' + props.items.length}</span>
    </footer>
  </main>`;
}

/**
 * Compact data availability feedback. Keep usable content mounted alongside it.
 * Technical details stay collapsed; a failure never replaces the whole inspector.
 *
 * @public
 * @param {Object} props
 * @param {boolean=} props.loading
 * @param {*=} props.error
 * @param {boolean=} props.hasData Whether usable content remains visible.
 * @param {Function=} props.onRetry Explicit retry for an exhausted read.
 * @returns {*}
 */
function InspectorDataStatus(props) {
  if (!props.loading && !props.error) return null;
  var label = props.error ? (props.hasData ? 'Update unavailable · previous data shown' : 'Data unavailable')
    : props.hasData ? 'Refreshing · previous data shown' : 'Loading…';
  return athena.html`<div class="inspector-data-status" role="status">
    <span>${label}</span>
    ${props.error && props.onRetry ? athena.html`<button type="button" class="inspector-button" onClick=${props.onRetry}>Retry</button>` : null}
    ${props.error ? athena.html`<details><summary>Details</summary><span>${props.error.message || String(props.error)}</span></details>` : null}
  </div>`;
}

/**
 * Artifact image with a natural aspect ratio and a muted caption below it.
 * Retains the previous frame during selection loading/errors within scopeKey.
 * Change scopeKey when the run or view changes; never use the frame/iteration ID
 * as the scope. Selection is debounced 150ms. Object URLs are owned and cleaned
 * up by this component. Errors remain visible beside the retained frame.
 *
 * @public
 * @param {Object} props
 * @param {AthenaBridge} props.bridge
 * @param {string} props.scopeKey Run and view identity, shared by related frames.
 * @param {Object=} props.artifact Selected image metadata, including id.
 * @param {string} props.caption Selected frame caption.
 * @param {string=} props.alt Image description; defaults to caption.
 * @param {boolean=} props.pending Metadata is loading.
 * @param {Object=} props.error Metadata error with a message.
 * @param {string=} props.missing Empty-state message.
 * @returns {*}
 */
function ArtifactFigure(props) {
  return athena.html`<${ArtifactFigureFrame} key=${props.scopeKey} ...${props}/>`;
}

function ArtifactFigureFrame(props) {
  var id = props.artifact && props.artifact.id || '';
  var selection = athena.useState(id), settled = selection[0];
  athena.useEffect(function() {
    var timer = setTimeout(function() { selection[1](id); }, 150);
    return function() { clearTimeout(timer); };
  }, [id]);
  var result = useArtifact(props.bridge, settled);
  var data = settled === id && result.artifact && result.artifact.id === id ? result.data : null;
  var imageState = athena.useState(null), image = imageState[0];
  var decodeState = athena.useState(null), decodeError = decodeState[0];
  athena.useEffect(function() {
    if (!(data instanceof ArrayBuffer)) return;
    var url = URL.createObjectURL(new Blob([data], { type: result.artifact.mime_type || 'application/octet-stream' }));
    var preview = new Image(), cancelled = false, adopted = false;
    preview.onload = function() {
      if (cancelled) return;
      adopted = true;
      imageState[1]({ id: id, data: data, url: url, alt: props.alt || props.caption });
      decodeState[1](null);
    };
    preview.onerror = function() {
      if (!cancelled) decodeState[1]({ id: id, data: data, error: new Error('Could not decode selected image') });
    };
    preview.src = url;
    return function() {
      cancelled = true;
      preview.onload = preview.onerror = null;
      if (!adopted) URL.revokeObjectURL(url);
    };
  }, [id, data]);
  athena.useEffect(function() {
    return function() { if (image) URL.revokeObjectURL(image.url); };
  }, [image]);
  var failure = props.error || (settled === id && result.error)
    || (data != null && !(data instanceof ArrayBuffer) && new Error('Selected artifact is not image bytes'))
    || (decodeError && decodeError.id === id && decodeError.data === data && decodeError.error);
  var current = image && image.id === id && image.data === data;
  var loading = !failure && (props.pending || (id && !current));
  var retained = !current && image && (loading || failure);
  var displayed = current || retained ? image : null;
  var message = props.missing || 'No saved figure for this selection';
  return athena.html`<figure class="inspector-figure">
    <div class=${'inspector-figure-frame' + (displayed ? '' : ' inspector-figure-placeholder')} aria-busy=${Boolean(loading)}>
      ${displayed ? athena.html`<img src=${displayed.url} alt=${displayed.alt} data-previous=${retained ? 'true' : 'false'}/>` : !failure && !loading ? athena.html`<div class="inspector-notice" role="status">${message}</div>` : null}
      <${InspectorDataStatus} loading=${Boolean(loading)} error=${failure} hasData=${Boolean(displayed)} />
    </div>
    <figcaption>${props.caption}</figcaption>
  </figure>`;
}

/**
 * Toolbar container for inspector controls.
 *
 * @public
 * @param {Object} props
 * @param {*} props.children
 * @returns {*}
 */
function Header(props) {
  return athena.html`<div class="header">${props.children}</div>`;
}

/**
 * Compact status badge for a run or comparable entity.
 *
 * @public
 * @param {Object} props
 * @param {string=} props.status Used as the label when label is omitted.
 * @param {string=} props.label Defaults to status, then an empty string.
 * @param {string=} props.color Defaults to the status color, then THEME.accent.
 * @returns {*}
 */
function Badge(props) {
  var dotColor = props.color || (Object.prototype.hasOwnProperty.call(THEME.status, props.status)
    ? 'var(--athena-inspector-status-' + props.status + ')' : 'var(--athena-inspector-accent)');
  return athena.html`
    <span class="run-badge ${props.status || ''}">
      <span class="run-badge-dot" style=${'background:' + dotColor}></span>
      <span>${props.label || props.status || ''}</span>
    </span>
  `;
}

/**
 * Bottom status message. It is hidden when text is empty or visible is false.
 *
 * @public
 * @param {Object} props
 * @param {string=} props.text
 * @param {string=} props.label
 * @param {boolean=} props.visible Visible by default when text is nonempty.
 * @returns {*}
 */
function StatusBar(props) {
  var cls = 'status' + (props.visible !== false && props.text ? ' visible' : '');
  return athena.html`
    <div class=${cls}>
      <div class="status-pill">
        ${props.label ? athena.html`<span class="status-label">${props.label}</span>` : null}
        <span class="status-text">${props.text || ''}</span>
      </div>
    </div>
  `;
}

/**
 * Labeled numeric range control.
 *
 * @public
 * @param {Object} props
 * @param {string=} props.label
 * @param {number=} props.value Defaults to 0.
 * @param {number=} props.min Defaults to 0.
 * @param {number=} props.max Defaults to 100.
 * @param {number=} props.step Defaults to 1.
 * @param {string=} props.width Defaults to 80px.
 * @param {boolean=} props.showValue Defaults to true.
 * @param {Function=} props.formatValue
 * @param {Function=} props.onChange
 * @returns {*}
 */
function Slider(props) {
  var label = props.label || '';
  var value = props.value !== undefined ? props.value : 0;
  var min = props.min !== undefined ? props.min : 0;
  var max = props.max !== undefined ? props.max : 100;
  var step = props.step || 1;
  var width = props.width || '80px';

  return athena.html`
    <label class="control-inline" style="font-size:var(--athena-inspector-small-size);color:var(--athena-inspector-fg-subtle);cursor:pointer">
      ${label ? athena.html`<span class="control-label">${label}</span>` : null}
      <input type="range" min=${min} max=${max} step=${step} value=${value}
        style="width:${width};vertical-align:middle"
        onInput=${function(e) { props.onChange && props.onChange(parseFloat(e.target.value)); }} />
      ${props.showValue !== false ? athena.html`
        <span style="font-family:var(--athena-inspector-font-mono);font-size:var(--athena-inspector-small-size);color:var(--athena-inspector-fg);font-weight:500;min-width:28px;display:inline-block">
          ${typeof props.formatValue === 'function' ? props.formatValue(value) : value}
        </span>
      ` : null}
    </label>
  `;
}

/** @private */
function metricPickerSelectionId(metric) {
  return JSON.stringify([metric.node_id == null ? null : metric.node_id, metric.name]);
}

/**
 * Metric selector populated from the bridge's admitted metric-series catalog.
 * A value is `{node_id, name}`; multi mode uses an array of those values.
 *
 * @public
 * @param {Object} props
 * @param {AthenaBridge} props.bridge
 * @param {string|string[]} props.runId
 * @param {(Object|Object[])=} props.value
 * @param {Function=} props.onChange
 * @param {boolean=} props.multi
 * @param {string=} props.label Defaults to "Metric"; pass an empty string to hide it.
 * @param {string=} props.placeholder Defaults to "Select metric...".
 * @returns {*}
 * @description Discovers up to 1000 series. When empty, selects the first metric or every metric in multi mode if onChange is supplied.
 */
function MetricPicker(props) {
  var bridge = props.bridge;
  var runId = props.runId;
  var runIds = Array.isArray(runId) ? runId : (runId ? [runId] : []);
  var _catalog = useSeriesList(bridge, { run_ids: runIds, limit: 1000 });
  var summaries = _catalog[0].series || [];
  var seenMetrics = {};
  var metrics = [];
  for (var i = 0; i < summaries.length; i++) {
    var summary = summaries[i];
    var key = summary.key;
    var metricId = metricPickerSelectionId(key);
    if (seenMetrics[metricId]) continue;
    seenMetrics[metricId] = true;
    metrics.push({
      id: metricId,
      name: key.name,
      node_id: key.node_id,
      latest_value: summary.latest ? summary.latest.value : null
    });
  }
  var multi = props.multi || false;
  var selected = multi
    ? (props.value || []).map(metricPickerSelectionId)
    : (props.value ? metricPickerSelectionId(props.value) : '');
  var label = props.label !== undefined ? props.label : 'Metric';
  var metricsById = {};
  for (var i = 0; i < metrics.length; i++) metricsById[metrics[i].id] = metrics[i];

  // Group by node_id
  var groups = {};
  var ungrouped = [];
  for (var i = 0; i < metrics.length; i++) {
    var m = metrics[i];
    if (m.node_id) {
      if (!groups[m.node_id]) groups[m.node_id] = [];
      groups[m.node_id].push(m);
    } else {
      ungrouped.push(m);
    }
  }

  // Auto-select first metric (or all metrics for multi-select)
  var isEmpty = Array.isArray(selected) ? selected.length === 0 : !selected;
  athena.useEffect(function() {
    if (metrics.length > 0 && isEmpty && props.onChange) {
      props.onChange(multi
        ? metrics.map(function(m) { return { node_id: m.node_id, name: m.name }; })
        : { node_id: metrics[0].node_id, name: metrics[0].name });
    }
  }, [metrics.length]);

  function handleChange(e) {
    if (!props.onChange) return;
    if (multi) {
      var selected = [];
      for (var i = 0; i < e.target.options.length; i++) {
        if (e.target.options[i].selected && e.target.options[i].value) {
          var metric = metricsById[e.target.options[i].value];
          if (metric) selected.push({ node_id: metric.node_id, name: metric.name });
        }
      }
      props.onChange(selected);
    } else {
      var metric = metricsById[e.target.value];
      if (metric) props.onChange({ node_id: metric.node_id, name: metric.name });
    }
  }

  var nodeIds = Object.keys(groups).sort();

  return athena.html`
    <div class="metric-picker">
      ${label ? athena.html`<span class="control-label">${label}</span>` : null}
      <select value=${selected} multiple=${multi} onChange=${handleChange} style="max-width:180px">
        <option value="" disabled>${props.placeholder || 'Select metric...'}</option>
        ${ungrouped.map(function(m) {
          var text = m.name + (m.latest_value !== undefined ? ' (' + formatValue(m.latest_value) + ')' : '');
          return athena.html`<option value=${m.id}>${text}</option>`;
        })}
        ${nodeIds.map(function(nid) {
          return athena.html`
            <optgroup label=${nid}>
              ${groups[nid].map(function(m) {
                var text = m.name + (m.latest_value !== undefined ? ' (' + formatValue(m.latest_value) + ')' : '');
                return athena.html`<option value=${m.id}>${text}</option>`;
              })}
            </optgroup>
          `;
        })}
      </select>
    </div>
  `;
}

/**
 * Checkbox controls for toggling visibility across multiple runs.
 *
 * @public
 * @param {Object} props
 * @param {Array<{id: string, name: string, color: string}>} props.runs
 * @param {Set<string>=} props.visible Defaults to every run visible. Renders nothing for zero or one run.
 * @param {Function=} props.onToggle
 * @returns {*}
 */
function RunToggles(props) {
  var runs = props.runs || [];
  if (runs.length <= 1) return null;

  return athena.html`
    <div style="display:flex;gap:8px;flex-wrap:wrap">
      ${runs.map(function(run) {
        var color = run.color;
        var checked = props.visible ? props.visible.has(run.id) : true;
        var checkBg = checked ? color + '40' : 'var(--athena-inspector-surface)';
        var checkBorder = checked ? color : 'var(--athena-inspector-line)';
        return athena.html`
          <label class="athena-checkbox" style="font-size:var(--athena-inspector-small-size);color:${color};gap:4px">
            <input type="checkbox" checked=${checked}
              onChange=${function(e) { props.onToggle && props.onToggle(run.id, e.target.checked); }} />
            <span class="checkmark" style="border-color:${checkBorder};background:${checkBg};color:${color}"></span>
            <span style="width:8px;height:8px;border-radius:50%;background:${color};display:inline-block"></span>
            ${' ' + run.name}
          </label>
        `;
      })}
    </div>
  `;
}

/**
 * Render one status badge for every run admitted to the bridge.
 *
 * @public
 * @param {Object} props
 * @param {AthenaBridge} props.bridge
 * @returns {*}
 * @description Renders nothing before the bridge has admitted at least one run.
 */
function RunBadges(props) {
  var bridge = props.bridge;
  if (!bridge || !bridge.runs || bridge.runs.length === 0) return null;

  return athena.html`
    <div class="run-badge-row">
      ${bridge.runs.map(function(run) {
        var color = bridge.getRunColor(run.id);
        return athena.html`<${Badge} status=${run.status} label=${run.name} color=${color} />`;
      })}
    </div>
  `;
}

/**
 * Styled single-value select control.
 *
 * @public
 * @param {Object} props
 * @param {*} props.value
 * @param {Array<{value: *, label: string=}>} props.options Defaults to an empty list; labels default to values.
 * @param {string=} props.label
 * @param {string=} props.style
 * @param {Function=} props.onChange Receives the selected DOM string value.
 * @returns {*}
 */
function Select(props) {
  if (props.label) {
    return athena.html`
      <div class="metric-picker">
        <span class="control-label">${props.label}</span>
        <select value=${props.value} onChange=${function(e) { props.onChange && props.onChange(e.target.value); }}
          style=${props.style || ''}>
          ${(props.options || []).map(function(opt) {
            return athena.html`<option value=${opt.value}>${opt.label || opt.value}</option>`;
          })}
        </select>
      </div>
    `;
  }

  return athena.html`
    <select value=${props.value} onChange=${function(e) { props.onChange && props.onChange(e.target.value); }}
      style=${props.style || ''}>
      ${(props.options || []).map(function(opt) {
        return athena.html`<option value=${opt.value}>${opt.label || opt.value}</option>`;
      })}
    </select>
  `;
}

/**
 * Button with an active visual state.
 *
 * @public
 * @param {Object} props
 * @param {string} props.label
 * @param {boolean=} props.active
 * @param {Function=} props.onClick
 * @returns {*}
 */
function ToggleButton(props) {
  return athena.html`
    <button class=${'toggle-button' + (props.active ? ' active' : '')} onClick=${props.onClick}>
      ${props.label}
    </button>
  `;
}

/**
 * Positioned tooltip overlay.
 *
 * @public
 * @param {Object} props
 * @param {boolean} props.visible
 * @param {number=} props.x Defaults to 0.
 * @param {number=} props.y Defaults to 0.
 * @param {*} props.children
 * @returns {*}
 */
function Tooltip(props) {
  if (!props.visible) return null;
  var style = 'display:block;left:' + (props.x || 0) + 'px;top:' + (props.y || 0) + 'px';
  return athena.html`<div class="tooltip" style=${style}>${props.children}</div>`;
}
