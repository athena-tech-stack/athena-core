// Athena Inspector Chart Components — Preact canvas chart components
// Requires: window.athena (from core.js), readTheme (from theme.js)

// ============================================================
// Canvas Drawing Utilities
// ============================================================

/**
 * Size a canvas to its parent's current bounds at the current device pixel
 * ratio. Returned width and height are CSS pixels.
 *
 * @public
 * @param {HTMLCanvasElement} canvas
 * @returns {{ctx: CanvasRenderingContext2D, w: number, h: number}}
 */
function setupCanvas(canvas) {
  var rect = canvas.parentElement.getBoundingClientRect();
  var dpr = window.devicePixelRatio || 1;
  canvas.width = rect.width * dpr;
  canvas.height = rect.height * dpr;
  var ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  canvas.style.width = rect.width + 'px';
  canvas.style.height = rect.height + 'px';
  return { ctx: ctx, w: rect.width, h: rect.height };
}

/**
 * Add five-percent display padding to a numeric range. A constant range is
 * expanded by 0.5 on each side before padding.
 *
 * @public
 * @param {number} min
 * @param {number} max
 * @returns {{min: number, max: number}}
 */
function niceRange(min, max) {
  if (min === max) { min -= 0.5; max += 0.5; }
  var range = max - min;
  var pad = range * 0.05;
  return { min: min - pad, max: max + pad };
}

function niceStep(range, maxTicks) {
  maxTicks = maxTicks || 6;
  var rough = range / maxTicks;
  var mag = Math.pow(10, Math.floor(Math.log10(rough)));
  var residual = rough / mag;
  var nice;
  if (residual <= 1.5) nice = 1;
  else if (residual <= 3) nice = 2;
  else if (residual <= 7) nice = 5;
  else nice = 10;
  return nice * mag;
}

/**
 * Generate 1/2/5-power-of-ten ticks across a numeric range.
 *
 * @public
 * @param {number} min
 * @param {number} max
 * @param {number=} maxTicks Defaults to 6.
 * @returns {number[]}
 */
function generateTicks(min, max, maxTicks) {
  var step = niceStep(max - min, maxTicks);
  var start = Math.ceil(min / step) * step;
  var ticks = [];
  for (var v = start; v <= max + step * 0.001; v += step) {
    ticks.push(v);
  }
  return ticks;
}

/**
 * Format a numeric value for compact inspector labels: M and k suffixes above
 * 1e6 and 1e3, fixed precision down to 0.01, then scientific notation.
 *
 * @public
 * @param {number} v
 * @returns {string}
 */
function formatValue(v) {
  if (Math.abs(v) >= 1e6) return (v / 1e6).toFixed(1) + 'M';
  if (Math.abs(v) >= 1e3) return (v / 1e3).toFixed(1) + 'k';
  if (Math.abs(v) >= 1) return v.toFixed(2);
  if (Math.abs(v) >= 0.01) return v.toFixed(3);
  if (v === 0) return '0';
  return v.toExponential(1);
}

/**
 * Draw horizontal chart grid lines.
 *
 * @public
 * @param {CanvasRenderingContext2D} ctx
 * @param {Object} pad
 * @param {number} w
 * @param {number} h
 * @param {number[]} yTicks
 * @param {function(number): number} toY
 */
function drawGrid(ctx, pad, w, h, yTicks, toY) {
  var theme = readTheme(ctx.canvas);
  ctx.strokeStyle = theme.grid;
  ctx.lineWidth = 1;
  for (var i = 0; i < yTicks.length; i++) {
    var y = toY(yTicks[i]);
    ctx.beginPath();
    ctx.moveTo(pad.left, y);
    ctx.lineTo(w - pad.right, y);
    ctx.stroke();
  }
}

/**
 * Draw formatted Y-axis tick labels.
 *
 * @public
 * @param {CanvasRenderingContext2D} ctx
 * @param {Object} pad
 * @param {number} h
 * @param {number[]} yTicks
 * @param {function(number): number} toY
 * @param {Object=} options Optional format(value, compact) and minGap in pixels.
 */
function drawYAxis(ctx, pad, h, yTicks, toY, options) {
  options = options || {};
  var theme = readTheme(ctx.canvas);
  var compact = pad.left < 40;
  var fontSize = compact ? theme.compactSize : theme.tinySize;
  ctx.fillStyle = theme.fgSubtle;
  ctx.font = fontSize + ' ' + theme.font;
  ctx.textAlign = 'right';
  ctx.textBaseline = 'middle';
  var format = options.format || formatValue;
  var measureSpacing = options.minGap !== undefined;
  var step = !measureSpacing && compact && yTicks.length > 4 ? 2 : 1;
  var lastY = null;
  var minGap = parseFloat(fontSize) + (options.minGap || 0);
  for (var i = 0; i < yTicks.length; i += step) {
    var y = toY(yTicks[i]);
    if (measureSpacing && lastY !== null && Math.abs(y - lastY) < minGap) continue;
    if (measureSpacing && i > 0 && i < yTicks.length - 1 && Math.abs(y - toY(yTicks[yTicks.length - 1])) < minGap) continue;
    ctx.fillText(format(yTicks[i], compact), pad.left - 4, y);
    lastY = y;
  }
}

function drawXAxis(ctx, pad, w, h, labels, toX, axisLabel, options) {
  options = options || {};
  var theme = readTheme(ctx.canvas);
  var compact = pad.bottom < 24;
  ctx.fillStyle = theme.fgSubtle;
  ctx.font = (compact ? theme.compactSize : theme.tinySize) + ' ' + theme.font;
  ctx.textAlign = 'center';
  ctx.textBaseline = 'top';
  var format = options.format || String;
  var measureSpacing = options.minGap !== undefined;
  var maxLabels = Math.min(labels.length, compact ? 5 : 10);
  var step = measureSpacing ? 1 : Math.max(1, Math.floor(labels.length / maxLabels));
  var lastRight = -Infinity;
  for (var i = 0; i < labels.length; i += step) {
    var text = format(labels[i], compact);
    var x = toX(i);
    if (measureSpacing) {
      var halfWidth = ctx.measureText(text).width / 2;
      x = Math.max(halfWidth, Math.min(w - halfWidth, x));
      if (x - halfWidth < lastRight + options.minGap) continue;
      var lastIndex = labels.length - 1;
      if (i > 0 && i < lastIndex && x + halfWidth + options.minGap > toX(lastIndex) - ctx.measureText(format(labels[lastIndex], compact)).width / 2) continue;
      lastRight = x + halfWidth;
    }
    ctx.fillText(text, x, h - pad.bottom + 4);
  }
  if (!measureSpacing && labels.length > 1) {
    ctx.fillText(format(labels[labels.length - 1], compact), toX(labels.length - 1), h - pad.bottom + 4);
  }
  if (axisLabel && !compact) {
    ctx.textBaseline = 'bottom';
    ctx.fillText(axisLabel, pad.left + (w - pad.left - pad.right) / 2, h - 4);
  }
}

function drawLine(ctx, points, toX, toY, color, lineWidth) {
  var theme = readTheme(ctx.canvas);
  if (points.length < 2) return;
  ctx.strokeStyle = color || theme.accent;
  ctx.lineWidth = lineWidth || 2;
  ctx.lineJoin = 'round';
  ctx.lineCap = 'round';
  ctx.beginPath();
  for (var i = 0; i < points.length; i++) {
    var x = toX(i);
    var y = toY(points[i]);
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  }
  ctx.stroke();
}

function drawDots(ctx, points, toX, toY, color, radius) {
  var theme = readTheme(ctx.canvas);
  radius = radius || 3;
  ctx.fillStyle = color || theme.accentLight;
  for (var i = 0; i < points.length; i++) {
    ctx.beginPath();
    ctx.arc(toX(i), toY(points[i]), radius, 0, Math.PI * 2);
    ctx.fill();
  }
}

function drawValueLabel(ctx, x, y, value, color) {
  var theme = readTheme(ctx.canvas);
  ctx.fillStyle = color || theme.accent;
  ctx.font = 'bold ' + theme.smallSize + ' ' + theme.font;
  ctx.textAlign = 'left';
  ctx.textBaseline = 'bottom';
  ctx.fillText(formatValue(value), x + 8, y - 4);
}

function drawBar(ctx, x, y, barWidth, barHeight, color, radius) {
  radius = radius || 2;
  ctx.fillStyle = color;
  ctx.beginPath();
  ctx.moveTo(x, y + barHeight);
  ctx.lineTo(x, y + radius);
  ctx.arcTo(x, y, x + radius, y, radius);
  ctx.lineTo(x + barWidth - radius, y);
  ctx.arcTo(x + barWidth, y, x + barWidth, y + radius, radius);
  ctx.lineTo(x + barWidth, y + barHeight);
  ctx.fill();
}

function drawScatterPoint(ctx, x, y, color, radius) {
  radius = radius || 4;
  ctx.fillStyle = color;
  ctx.globalAlpha = 0.7;
  ctx.beginPath();
  ctx.arc(x, y, radius, 0, Math.PI * 2);
  ctx.fill();
  ctx.globalAlpha = 1;
}

function drawHeatmapCell(ctx, x, y, w, h, value, minVal, maxVal) {
  var t = maxVal === minVal ? 0.5 : (value - minVal) / (maxVal - minVal);
  var r, g, b;
  if (t < 0.5) {
    var s = t * 2;
    r = Math.round(59 + s * (255 - 59));
    g = Math.round(130 + s * (255 - 130));
    b = Math.round(246 + s * (255 - 246));
  } else {
    var s = (t - 0.5) * 2;
    r = Math.round(255 - s * (255 - 239));
    g = Math.round(255 - s * (255 - 68));
    b = Math.round(255 - s * (255 - 68));
  }
  ctx.fillStyle = 'rgb(' + r + ',' + g + ',' + b + ')';
  ctx.fillRect(x, y, w, h);
}

/**
 * Draw a labeled vertical dashed marker.
 *
 * @public
 * @param {CanvasRenderingContext2D} ctx
 * @param {number} x
 * @param {number} y1
 * @param {number} y2
 * @param {string} color
 * @param {string=} label
 */
function drawVerticalDash(ctx, x, y1, y2, color, label) {
  var theme = readTheme(ctx.canvas);
  ctx.strokeStyle = color;
  ctx.lineWidth = 1.5;
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(x, y1);
  ctx.lineTo(x, y2);
  ctx.stroke();
  ctx.setLineDash([]);
  if (label) {
    ctx.fillStyle = color;
    ctx.font = 'bold ' + theme.tinySize + ' ' + theme.font;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'bottom';
    ctx.fillText(label, x, y1 - 2);
  }
}

function truncateLegendLabel(ctx, label, maxWidth) {
  label = String(label || '');
  if (ctx.measureText(label).width <= maxWidth) return label;
  var ellipsis = '\u2026';
  var low = 0;
  var high = label.length;
  while (low < high) {
    var mid = Math.ceil((low + high) / 2);
    if (ctx.measureText(label.slice(0, mid) + ellipsis).width <= maxWidth) low = mid;
    else high = mid - 1;
  }
  return label.slice(0, low) + ellipsis;
}

function drawLegend(ctx, items, x, y, maxWidth) {
  var theme = readTheme(ctx.canvas);
  var compact = ctx.canvas.width / (window.devicePixelRatio || 1) < 350;
  ctx.font = (compact ? theme.compactSize : theme.tinySize) + ' ' + theme.font;
  ctx.textBaseline = 'middle';
  var cx = x;
  var swatchW = compact ? 8 : 12;
  var swatchH = compact ? 6 : 8;
  var gap = compact ? 6 : 12;
  var fixedWidth = items.length * (swatchW + 4) + Math.max(0, items.length - 1) * gap;
  var labelWidth = maxWidth
    ? Math.max(compact ? 28 : 44, (maxWidth - fixedWidth) / Math.max(1, items.length))
    : Infinity;
  for (var i = 0; i < items.length; i++) {
    var label = truncateLegendLabel(ctx, items[i].label, labelWidth);
    ctx.fillStyle = items[i].color;
    ctx.fillRect(cx, y - swatchH / 2, swatchW, swatchH);
    cx += swatchW + 4;
    ctx.fillStyle = theme.fgMuted;
    ctx.textAlign = 'left';
    ctx.fillText(label, cx, y);
    cx += ctx.measureText(label).width + gap;
  }
}

function emaSmooth(values, alpha) {
  if (!alpha || alpha <= 0 || values.length === 0) return values.slice();
  var result = [values[0]];
  for (var i = 1; i < values.length; i++) {
    result.push((1 - alpha) * values[i] + alpha * result[i - 1]);
  }
  return result;
}

function findNearestPoint(mouseX, points, toX, threshold) {
  threshold = threshold || 20;
  var best = -1;
  var bestDist = Infinity;
  for (var i = 0; i < points.length; i++) {
    var dist = Math.abs(mouseX - toX(i));
    if (dist < bestDist && dist < threshold) {
      bestDist = dist;
      best = i;
    }
  }
  return best;
}

/**
 * Compute canonical responsive chart padding and plot dimensions.
 *
 * @public
 * @param {number} w
 * @param {number} h
 * @param {Object=} opts
 * @param {number=} opts.top Default 6 compact, otherwise 10.
 * @param {number=} opts.right Default 8 compact, otherwise 20.
 * @param {number=} opts.bottom Default 18 compact, otherwise 32.
 * @param {number=} opts.left Default 30 compact, otherwise 50.
 * @returns {{pad: Object, plotW: number, plotH: number}}
 * @description Compact layout is selected below 350px wide or 220px high.
 */
function chartLayout(w, h, opts) {
  opts = opts || {};
  var compact = w < 350 || h < 220;
  var pad = {
    top: opts.top || (compact ? 6 : 10),
    right: opts.right || (compact ? 8 : 20),
    bottom: opts.bottom || (compact ? 18 : 32),
    left: opts.left || (compact ? 30 : 50)
  };
  var plotW = w - pad.left - pad.right;
  var plotH = h - pad.top - pad.bottom;
  return { pad: pad, plotW: plotW, plotH: plotH };
}

function makeScaleX(pad, plotW, count) {
  return function(i) {
    return pad.left + (count > 1 ? (i / (count - 1)) * plotW : plotW / 2);
  };
}

/**
 * Create a linear value-to-canvas Y scale.
 *
 * @public
 * @param {Object} pad
 * @param {number} plotH
 * @param {number} min
 * @param {number} max
 * @returns {function(number): number}
 */
function makeScaleY(pad, plotH, min, max) {
  return function(v) {
    return pad.top + (1 - (v - min) / (max - min)) * plotH;
  };
}

// ============================================================
// Preact Chart Components
// ============================================================

/** @private */
function useCanvasDrawing(canvasRef, draw, dependencies) {
  athena.useEffect(function() {
    var canvas = canvasRef.current;
    if (!canvas || !canvas.parentElement) return;
    var parent = canvas.parentElement;
    var width, height, pixelRatio;
    var frame = null;

    function redraw() {
      var rect = parent.getBoundingClientRect();
      var ratio = window.devicePixelRatio || 1;
      if (rect.width === width && rect.height === height && ratio === pixelRatio) return;
      width = rect.width;
      height = rect.height;
      pixelRatio = ratio;
      draw();
    }

    function scheduleDraw() {
      if (frame !== null) return;
      frame = window.requestAnimationFrame(function() {
        frame = null;
        redraw();
      });
    }

    redraw();
    var observer = new window.ResizeObserver(scheduleDraw);
    observer.observe(parent);
    window.addEventListener('resize', scheduleDraw);
    function themeChanged() { width = undefined; scheduleDraw(); }
    var styles = new window.MutationObserver(themeChanged);
    for (var element = parent; element; element = element.parentElement) {
      styles.observe(element, {attributes: true, attributeFilter: ['class', 'style']});
    }
    if (document.fonts) document.fonts.addEventListener('loadingdone', themeChanged);
    return function() {
      observer.disconnect();
      styles.disconnect();
      if (document.fonts) document.fonts.removeEventListener('loadingdone', themeChanged);
      window.removeEventListener('resize', scheduleDraw);
      if (frame !== null) window.cancelAnimationFrame(frame);
    };
  }, dependencies);
}

/**
 * Render a canvas line chart from metric queries or direct series data.
 * When enabled, reserves space above the plot for its legend.
 * Hover or focus and use arrow keys to inspect the nearest recorded X; missing samples show —.
 * Tooltip values use the last sample at a duplicate X coordinate.
 *
 * @public
 * @param {Object} props
 * @param {AthenaBridge=} props.bridge
 * @param {string[]=} props.metricNames
 * @param {string[]=} props.runIds
 * @param {Object[]=} props.series Direct entries shaped as {key, points} or {name, run_id, values}. Points may be {step, value} or numbers. If any point lacks a finite step, the entire chart uses sample indices.
 * @param {number=} props.smoothing Exponential smoothing factor; defaults to 0.
 * @param {number=} props.maxPoints Whole-run sample cap; defaults to 1000.
 * @param {string[]=} props.colors Required for direct series; bridge-backed series use each Run's canonical color.
 * @param {string=} props.xLabel Defaults to "Step" for step coordinates. Data without steps is always labeled "Sample index".
 * @param {boolean=} props.showLegend Defaults to true. Disable when a surrounding metric heading identifies the series.
 * @param {boolean=} props.fill Defaults to false. Add a translucent area and final-point marker.
 * @param {number[]=} props.yDomain Optional increasing [min, max] display domain.
 * @param {number[]=} props.xTicks Optional tick positions in the displayed coordinate domain.
 * @param {number[]=} props.yTicks Optional Y tick positions; otherwise use the default numeric scale.
 * @param {Function=} props.xTickFormat Formats (value, compact) for X labels.
 * @param {Function=} props.yTickFormat Formats (value, compact) for Y labels.
 * @param {number=} props.minTickGap Opt into measured label spacing with this minimum pixel gap.
 * @returns {*}
 */
function LineChart(props) {
  var canvasRef = athena.useRef(null);
  var tooltipRef = athena.useRef(null);
  var _hover = athena.useState(null), hover = _hover[0], setHover = _hover[1];
  var bridge = props.bridge;
  var metricNames = props.metricNames || [];
  var runIds = props.runIds || (bridge ? bridge.getRunIds() : []);
  var smoothing = props.smoothing || 0;

  var _d = useMetricSeries(bridge, {
    run_ids: runIds,
    metric_names: metricNames,
    max_points: props.maxPoints || 1000
  });
  var data = _d[0], loading = _d[1];

  // Also accept direct data via props
  var directSeries = props.series || data || [];

  useCanvasDrawing(canvasRef, function() {
    if (!canvasRef.current) return;
    var cs = setupCanvas(canvasRef.current);
    var ctx = cs.ctx, w = cs.w, h = cs.h;
    ctx.clearRect(0, 0, w, h);
    canvasRef.current._chartState = null;
    setHover(null);

    // One coordinate meaning applies to every series on the shared axis.
    // Numeric-only or missing-step data makes this an explicit index chart.
    var useSteps = directSeries.every(function(series) {
      return (series.points || series.values || []).every(function(point) {
        return point && typeof point.step === 'number' && isFinite(point.step);
      });
    });

    // Extract all values for Y range
    var allVals = [];
    var allX = [];
    var allSeries = [];
    for (var i = 0; i < directSeries.length; i++) {
      var s = directSeries[i];
      var points = s.points || s.values || [];
      var vals = [];
      var coordinates = [];
      for (var j = 0; j < points.length; j++) {
        var p = points[j];
        var value = p && typeof p === 'object' ? (p.value !== undefined ? p.value : p.y) : p;
        if (typeof value !== 'number' || !isFinite(value)) continue;
        vals.push(value);
        coordinates.push(useSteps ? p.step : j);
      }
      var smoothed = emaSmooth(vals, smoothing);
      allVals = allVals.concat(smoothed);
      allX = allX.concat(coordinates);
      var key = s.key || s;
      var name = key.name || ('Series ' + (i + 1));
      if (bridge && key.run_id) name = bridge.getRunName(key.run_id) + ' · ' + name;
      allSeries.push({ name: name, runId: key.run_id, values: smoothed, coordinates: coordinates });
    }

    if (allVals.length === 0) return;

    var yMin = Math.min.apply(null, allVals);
    var yMax = Math.max.apply(null, allVals);
    var yr = niceRange(yMin, yMax);
    if (props.yDomain) {
      if (props.yDomain.length !== 2 || !props.yDomain.every(Number.isFinite) || props.yDomain[0] >= props.yDomain[1]) throw new Error('LineChart yDomain must contain two increasing finite numbers');
      yr = {min: props.yDomain[0], max: props.yDomain[1]};
    }
    var xMin = Math.min.apply(null, allX);
    var xMax = Math.max.apply(null, allX);
    if (xMin === xMax) { xMin -= 0.5; xMax += 0.5; }

    var compact = w < 350 || h < 220;
    var showLegend = props.showLegend !== false;
    var layout = chartLayout(w, h, { top: showLegend ? (compact ? 24 : 30) : 8, bottom: useSteps && props.xLabel === '' ? 20 : 32 });
    var pad = layout.pad;
    var toX = function(x) { return pad.left + ((x - xMin) / (xMax - xMin)) * layout.plotW; };
    var toY = makeScaleY(pad, layout.plotH, yr.min, yr.max);

    var yTicks = props.yTicks || generateTicks(yr.min, yr.max, 6);
    if (props.fill) ctx.setLineDash([2, 5]);
    drawGrid(ctx, pad, w, h, yTicks, toY);
    if (props.fill) ctx.setLineDash([]);
    drawYAxis(ctx, pad, h, yTicks, toY, {format: props.yTickFormat, minGap: props.minTickGap});
    var xTicks = props.xTicks || generateTicks(xMin, xMax, compact ? 4 : 8);
    if (!useSteps) xTicks = xTicks.filter(function(tick) { return Number.isInteger(tick); });
    var xLabel = useSteps ? (props.xLabel === undefined ? 'Step' : props.xLabel) : 'Sample index';
    drawXAxis(ctx, pad, w, h, xTicks, function(index) { return toX(xTicks[index]); }, xLabel, {format: props.xTickFormat, minGap: props.minTickGap});

    var legendItems = [];
    if (props.yDomain) {
      ctx.save(); ctx.beginPath(); ctx.rect(pad.left, pad.top, layout.plotW, layout.plotH); ctx.clip();
    }
    for (var i = 0; i < allSeries.length; i++) {
      var color = bridge ? bridge.getRunColor(allSeries[i].runId) : props.colors && props.colors[i];
      if (!color) throw new Error('LineChart direct series require one explicit color per series');
      var series = allSeries[i];
      series.color = color;
      series.samples = new Map();
      series.coordinates.forEach(function(x, index) { series.samples.set(x, series.values[index]); });
      var pointToX = function(index) { return toX(series.coordinates[index]); };
      if (props.fill && series.values.length > 1) {
        var areaTop = Math.max(pad.top, toY(Math.max.apply(null, series.values)));
        var gradient = ctx.createLinearGradient(0, areaTop, 0, pad.top + layout.plotH);
        gradient.addColorStop(0, color); gradient.addColorStop(1, 'transparent');
        ctx.save(); ctx.globalAlpha = 0.18; ctx.fillStyle = gradient; ctx.beginPath();
        ctx.moveTo(pointToX(0), pad.top + layout.plotH);
        for (var j = 0; j < series.values.length; j++) ctx.lineTo(pointToX(j), toY(series.values[j]));
        ctx.lineTo(pointToX(series.values.length - 1), pad.top + layout.plotH);
        ctx.closePath(); ctx.fill(); ctx.restore();
      }
      drawLine(ctx, series.values, pointToX, toY, color, 2);
      if (series.values.length === 1) drawDots(ctx, series.values, pointToX, toY, color, 3);
      else if (props.fill) {
        ctx.fillStyle = color; ctx.beginPath(); ctx.arc(pointToX(series.values.length - 1), toY(series.values[series.values.length - 1]), 2, 0, Math.PI * 2); ctx.fill();
      }
      legendItems.push({ color: color, label: allSeries[i].name || ('Series ' + (i + 1)) });
    }

    if (props.yDomain) ctx.restore();
    if (showLegend && legendItems.length > 0) {
      drawLegend(ctx, legendItems, pad.left + 4, compact ? 10 : 14, layout.plotW - 8);
    }

    // Store state for tooltip
    canvasRef.current._chartState = { pad: pad, toX: toX, toY: toY, xMin: xMin, xMax: xMax, xLabel: xLabel, xTicks: xTicks, allSeries: allSeries,
      width: w, height: h, plotW: layout.plotW, plotH: layout.plotH, compact: compact,
      sampleX: Array.from(new Set(allX)).sort(function(a, b) { return a - b; }) };
  }, [directSeries, smoothing, props.logScale, props.xLabel, props.colors, props.showLegend, props.fill, props.yDomain, props.xTicks, props.yTicks, props.xTickFormat, props.yTickFormat, props.minTickGap, bridge]);

  function inspect(index, y) {
    var state = canvasRef.current._chartState;
    if (!state) return;
    index = Math.max(0, Math.min(index, state.sampleX.length - 1));
    var x = state.sampleX[index];
    setHover({ state: state, index: index, x: x, y: y === undefined ? state.pad.top : y,
      rows: state.allSeries.map(function(series) {
        return { name: series.name, color: series.color, value: series.samples.get(x) };
      }) });
  }

  function move(event) {
    var canvas = canvasRef.current, state = canvas._chartState;
    if (!state) return;
    var rect = canvas.getBoundingClientRect();
    var x = (event.clientX - rect.left) * state.width / rect.width;
    var y = (event.clientY - rect.top) * state.height / rect.height;
    if (x < state.pad.left || x > state.pad.left + state.plotW || y < state.pad.top || y > state.pad.top + state.plotH) {
      setHover(null); return;
    }
    var target = state.xMin + (x - state.pad.left) / state.plotW * (state.xMax - state.xMin);
    var low = 0, high = state.sampleX.length - 1;
    while (low < high) {
      var mid = Math.floor((low + high) / 2);
      if (state.sampleX[mid] < target) low = mid + 1;
      else high = mid;
    }
    if (low > 0 && target - state.sampleX[low - 1] <= state.sampleX[low] - target) low--;
    inspect(low, y);
  }

  function keyDown(event) {
    var state = canvasRef.current._chartState;
    if (!state) return;
    var index = hover ? hover.index : 0;
    if (event.key === 'Escape') setHover(null);
    else if (event.key === 'ArrowLeft') inspect(index - 1);
    else if (event.key === 'ArrowRight') inspect(index + 1);
    else if (event.key === 'Home') inspect(0);
    else if (event.key === 'End') inspect(state.sampleX.length - 1);
    else return;
    event.preventDefault();
    event.stopPropagation();
  }

  // Measure the actual tooltip so long names/many series stay inside the visible chart.
  athena.useEffect(function() {
    var tooltip = tooltipRef.current, canvas = canvasRef.current;
    if (!hover || !tooltip || !canvas) return;
    function position() {
      var parent = canvas.parentElement, rect = parent.getBoundingClientRect();
      var left = Math.max(0, -rect.left) + 8, top = Math.max(0, -rect.top) + 8;
      var right = Math.min(rect.width, window.innerWidth - rect.left) - 8;
      var bottom = Math.min(rect.height, window.innerHeight - rect.top) - 8;
      tooltip.style.maxWidth = Math.max(0, Math.min(320, right - left)) + 'px';
      tooltip.style.maxHeight = Math.max(0, bottom - top) + 'px';
      var x = canvas.offsetLeft + hover.state.toX(hover.x);
      var preferred = x + 12;
      if (preferred + tooltip.offsetWidth > right) preferred = x - tooltip.offsetWidth - 12;
      tooltip.style.left = Math.max(left, Math.min(preferred, right - tooltip.offsetWidth)) + 'px';
      tooltip.style.top = Math.max(top, Math.min(canvas.offsetTop + hover.y + 12, bottom - tooltip.offsetHeight)) + 'px';
      tooltip.style.visibility = 'visible';
    }
    position();
    window.addEventListener('scroll', position, true);
    return function() { window.removeEventListener('scroll', position, true); };
  }, [hover]);

  var xText = hover ? (props.xTickFormat ? props.xTickFormat(hover.x, false) : String(hover.x)) : '';
  var formatY = props.yTickFormat || formatValue;
  return athena.html`
    <div class="chart-container" style="position:relative" onPointerLeave=${function() { setHover(null); }}
      onBlur=${function(event) { if (!event.currentTarget.contains(event.relatedTarget)) setHover(null); }}>
      <canvas ref=${canvasRef} tabIndex="0" role="img" aria-label="Line chart. Use arrow keys to inspect samples."
        onPointerMove=${move} onFocus=${function() { inspect(0); }} onKeyDown=${keyDown}></canvas>
      ${hover ? athena.html`
        <div class="line-chart-crosshair" aria-hidden="true" style=${{
          position: 'absolute', pointerEvents: 'none', width: '1px', background: 'var(--athena-inspector-fg-muted)',
          left: canvasRef.current.offsetLeft + hover.state.toX(hover.x) + 'px',
          top: canvasRef.current.offsetTop + hover.state.pad.top + 'px', height: hover.state.plotH + 'px'
        }}></div>
        <div ref=${tooltipRef} class="tooltip line-chart-tooltip" role="tooltip" aria-live="polite"
          style="visibility:hidden" onKeyDown=${keyDown}>
          <div class="line-chart-tooltip-heading">${hover.state.xLabel || 'X'}: ${xText}</div>
          ${hover.rows.map(function(row, index) { return athena.html`
            <div class="line-chart-tooltip-row" key=${index}>
              <span class="line-chart-tooltip-dot" style=${{background: row.color}} aria-hidden="true"></span>
              <span class="line-chart-tooltip-name" title=${row.name}>${row.name}</span>
              <span class="line-chart-tooltip-value">${row.value === undefined ? '—' : formatY(row.value, false)}</span>
            </div>`; })}
        </div>` : null}
    </div>
  `;
}

/**
 * Render a canvas bar chart.
 *
 * @public
 * @param {Object} props
 * @param {string[]=} props.labels
 * @param {number[]=} props.values
 * @param {string[]=} props.colors Defaults to THEME.seriesColors.
 * @returns {*}
 */
function BarChart(props) {
  var canvasRef = athena.useRef(null);
  var labels = props.labels || [];
  var values = props.values || [];
  var colors = props.colors;

  useCanvasDrawing(canvasRef, function() {
    if (!canvasRef.current || values.length === 0) return;
    var cs = setupCanvas(canvasRef.current);
    var ctx = cs.ctx, w = cs.w, h = cs.h;
    var theme = readTheme(canvasRef.current);
    ctx.clearRect(0, 0, w, h);

    var palette = colors || theme.seriesColors;
    var yMax = Math.max.apply(null, values);
    var yr = niceRange(0, yMax);
    var layout = chartLayout(w, h);
    var pad = layout.pad;
    var toY = makeScaleY(pad, layout.plotH, yr.min, yr.max);
    var yTicks = generateTicks(yr.min, yr.max, 6);
    drawGrid(ctx, pad, w, h, yTicks, toY);
    drawYAxis(ctx, pad, h, yTicks, toY);

    var barGap = 4;
    var totalW = layout.plotW - barGap * (values.length + 1);
    var barW = Math.max(8, totalW / values.length);

    for (var i = 0; i < values.length; i++) {
      var x = pad.left + barGap + i * (barW + barGap);
      var barH = ((values[i] - yr.min) / (yr.max - yr.min)) * layout.plotH;
      var y = pad.top + layout.plotH - barH;
      drawBar(ctx, x, y, barW, barH, palette[i % palette.length]);
    }

    // X labels
    ctx.fillStyle = theme.fgSubtle;
    ctx.font = theme.tinySize + ' ' + theme.font;
    ctx.textAlign = 'center';
    ctx.textBaseline = 'top';
    for (var i = 0; i < labels.length; i++) {
      var x = pad.left + barGap + i * (barW + barGap) + barW / 2;
      ctx.fillText(labels[i], x, h - pad.bottom + 4);
    }
  }, [labels, values, colors]);

  return athena.html`
    <div class="chart-container">
      <canvas ref=${canvasRef}></canvas>
    </div>
  `;
}

/**
 * Render a canvas scatter plot.
 *
 * @public
 * @param {Object} props
 * @param {Array<{x: number, y: number, color: (string|undefined)}>=} props.points Point colors default to the scoped accent token.
 * @returns {*}
 */
function ScatterPlot(props) {
  var canvasRef = athena.useRef(null);
  var points = props.points || [];

  useCanvasDrawing(canvasRef, function() {
    if (!canvasRef.current || points.length === 0) return;
    var cs = setupCanvas(canvasRef.current);
    var ctx = cs.ctx, w = cs.w, h = cs.h;
    var theme = readTheme(canvasRef.current);
    ctx.clearRect(0, 0, w, h);

    var xs = points.map(function(p) { return p.x; });
    var ys = points.map(function(p) { return p.y; });
    var xr = niceRange(Math.min.apply(null, xs), Math.max.apply(null, xs));
    var yr = niceRange(Math.min.apply(null, ys), Math.max.apply(null, ys));

    var layout = chartLayout(w, h);
    var pad = layout.pad;
    var toX = function(v) { return pad.left + ((v - xr.min) / (xr.max - xr.min)) * layout.plotW; };
    var toY = makeScaleY(pad, layout.plotH, yr.min, yr.max);

    var yTicks = generateTicks(yr.min, yr.max, 6);
    drawGrid(ctx, pad, w, h, yTicks, toY);
    drawYAxis(ctx, pad, h, yTicks, toY);

    for (var i = 0; i < points.length; i++) {
      drawScatterPoint(ctx, toX(points[i].x), toY(points[i].y), points[i].color || theme.accent);
    }
  }, [points]);

  return athena.html`
    <div class="chart-container">
      <canvas ref=${canvasRef}></canvas>
    </div>
  `;
}

/**
 * Render a rectangular numeric matrix as a labeled blue-white-red heatmap.
 *
 * @public
 * @param {Object} props
 * @param {number[][]=} props.matrix
 * @param {string[]=} props.rowLabels
 * @param {string[]=} props.colLabels
 * @returns {*}
 */
function Heatmap(props) {
  var canvasRef = athena.useRef(null);
  var matrix = props.matrix || [];
  var rowLabels = props.rowLabels || [];
  var colLabels = props.colLabels || [];

  useCanvasDrawing(canvasRef, function() {
    if (!canvasRef.current || matrix.length === 0) return;
    var cs = setupCanvas(canvasRef.current);
    var ctx = cs.ctx, w = cs.w, h = cs.h;
    var theme = readTheme(canvasRef.current);
    ctx.clearRect(0, 0, w, h);

    var rows = matrix.length;
    var cols = matrix[0] ? matrix[0].length : 0;
    if (cols === 0) return;

    var minVal = Infinity, maxVal = -Infinity;
    for (var i = 0; i < rows; i++) {
      for (var j = 0; j < cols; j++) {
        if (matrix[i][j] < minVal) minVal = matrix[i][j];
        if (matrix[i][j] > maxVal) maxVal = matrix[i][j];
      }
    }

    var pad = { top: 30, right: 20, bottom: 40, left: 60 };
    var cellW = (w - pad.left - pad.right) / cols;
    var cellH = (h - pad.top - pad.bottom) / rows;

    for (var i = 0; i < rows; i++) {
      for (var j = 0; j < cols; j++) {
        drawHeatmapCell(ctx, pad.left + j * cellW, pad.top + i * cellH, cellW - 1, cellH - 1, matrix[i][j], minVal, maxVal);
        // Draw value
        ctx.fillStyle = matrix[i][j] > (minVal + maxVal) / 2 ? '#000' : '#fff';
        ctx.font = theme.tinySize + ' ' + theme.font;
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(formatValue(matrix[i][j]), pad.left + j * cellW + cellW / 2, pad.top + i * cellH + cellH / 2);
      }
    }

    // Labels
    ctx.fillStyle = theme.fgSubtle;
    ctx.font = theme.tinySize + ' ' + theme.font;
    ctx.textAlign = 'right';
    for (var i = 0; i < rowLabels.length && i < rows; i++) {
      ctx.fillText(rowLabels[i], pad.left - 4, pad.top + i * cellH + cellH / 2);
    }
    ctx.textAlign = 'center';
    for (var j = 0; j < colLabels.length && j < cols; j++) {
      ctx.save();
      ctx.translate(pad.left + j * cellW + cellW / 2, h - pad.bottom + 8);
      ctx.rotate(-Math.PI / 4);
      ctx.fillText(colLabels[j], 0, 0);
      ctx.restore();
    }
  }, [matrix, rowLabels, colLabels]);

  return athena.html`
    <div class="chart-container">
      <canvas ref=${canvasRef}></canvas>
    </div>
  `;
}

/**
 * Render a compact inline canvas line chart. Fewer than two values draw no line.
 *
 * @public
 * @param {Object} props
 * @param {number[]=} props.values
 * @param {string=} props.color
 * @param {number=} props.width Defaults to parent width, then 80.
 * @param {number=} props.height Defaults to 24.
 * @returns {*}
 */
function SparkLine(props) {
  var canvasRef = athena.useRef(null);
  var values = props.values || [];
  var color = props.color;

  useCanvasDrawing(canvasRef, function() {
    if (!canvasRef.current || values.length < 2) return;
    var canvas = canvasRef.current;
    var w = props.width || canvas.parentElement.offsetWidth || 80;
    var h = props.height || 24;
    var dpr = window.devicePixelRatio || 1;
    canvas.width = w * dpr;
    canvas.height = h * dpr;
    canvas.style.width = w + 'px';
    canvas.style.height = h + 'px';
    var ctx = canvas.getContext('2d');
    ctx.scale(dpr, dpr);

    var min = Math.min.apply(null, values);
    var max = Math.max.apply(null, values);
    if (min === max) { min -= 0.5; max += 0.5; }

    ctx.strokeStyle = color || readTheme(canvas).accent;
    ctx.lineWidth = 1.5;
    ctx.lineJoin = 'round';
    ctx.beginPath();
    for (var i = 0; i < values.length; i++) {
      var x = (i / (values.length - 1)) * w;
      var y = h - ((values[i] - min) / (max - min)) * h;
      if (i === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    }
    ctx.stroke();
  }, [values, color, props.width, props.height]);

  return athena.html`<canvas ref=${canvasRef} style="display:block"></canvas>`;
}
