// Athena Inspector Theme — default tokens; packages customize through CSS variables

/**
 * Default inspector design tokens. These values are also published as
 * `--athena-inspector-*` CSS variables when this runtime loads.
 *
 * @public
 * @type {Object}
 */
var THEME = {
  // Backgrounds (Athena dark theme)
  bg: '#0A0B0E',
  surface: '#0D0E12',
  elevated: '#111217',
  card: '#101116',

  // Text (Athena foreground)
  fg: '#F1F1F3',
  fgMuted: '#A3A4AA',
  fgSubtle: '#686A72',

  // Borders & Grid
  line: '#25272E',
  lineHover: '#363943',
  grid: '#181A20',

  // Accent (Athena gold)
  accent: '#D4AF37',
  accentLight: '#F5D76E',
  accentMuted: 'color-mix(in srgb, var(--athena-inspector-accent) 15%, transparent)',

  // Categorical visualization palette
  seriesColors: [
    '#3b82f6', '#ef4444', '#10b981', '#f59e0b',
    '#8b5cf6', '#ec4899', '#06b6d4', '#f97316'
  ],

  // Status (Athena status colors)
  status: {
    succeeded: '#22C55E',
    failed: '#EF4444',
    running: '#D4AF37',
    killed: '#EAB308',
    paused: '#EAB308',
    created: '#A1A1A1',
  },

  // Typography (Athena fonts)
  font: "'Inter', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif",
  fontDisplay: "'Poppins', system-ui, sans-serif",
  fontMono: "'JetBrains Mono', 'SF Mono', monospace",
  headerSize: '12px',
  headerWeight: '500',
  headerSpacing: '0.02em',
  bodySize: '13px',
  smallSize: '12px',
  tinySize: '11px',
  compactSize: '8px',

  // Layout
  headerPad: '10px 12px 6px',
  statusPad: '0 12px 10px',
  chartPad: '0',
  layoutGap: '16px',
  panelRadius: '10px',
  panelPadding: '0px',
  plotHeight: '245px',
  pageWidth: 'none',
};

/**
 * Exact CSS variable map derived from THEME. Each scalar token becomes
 * `--athena-inspector-<kebab-name>`, seriesColors become numbered
 * `--athena-inspector-series-1` through `-8`, and status colors become
 * `--athena-inspector-status-<status>`.
 *
 * @public
 * @type {Object<string, string>}
 */
var THEME_CSS_VARIABLES = {};

Object.keys(THEME).forEach(function (name) {
  var value = THEME[name];
  if (typeof value !== 'string' && typeof value !== 'number') return;
  var cssName = name.replace(/[A-Z]/g, function (letter) {
    return '-' + letter.toLowerCase();
  });
  THEME_CSS_VARIABLES['--athena-inspector-' + cssName] = String(value);
});

THEME.seriesColors.forEach(function (color, index) {
  THEME_CSS_VARIABLES['--athena-inspector-series-' + (index + 1)] = color;
});

Object.keys(THEME.status).forEach(function (status) {
  THEME_CSS_VARIABLES['--athena-inspector-status-' + status] = THEME.status[status];
});

/**
 * Read the effective theme at an element, including package and subtree CSS
 * overrides. Returns a fresh snapshot; THEME remains the default palette.
 * Canvas and third-party charts can read this when drawing or changing themes.
 *
 * @public
 * @param {HTMLElement=} element Defaults to the document root.
 * @returns {Object}
 */
function readTheme(element) {
  var styles = window.getComputedStyle(element || document.documentElement);
  function value(name, fallback) {
    return styles.getPropertyValue('--athena-inspector-' + name).trim() || fallback;
  }
  var theme = {};
  Object.keys(THEME).forEach(function(name) {
    if (typeof THEME[name] !== 'string' && typeof THEME[name] !== 'number') return;
    var cssName = name.replace(/[A-Z]/g, function(letter) { return '-' + letter.toLowerCase(); });
    theme[name] = value(cssName, THEME[name]);
  });
  theme.seriesColors = THEME.seriesColors.map(function(color, index) { return value('series-' + (index + 1), color); });
  theme.status = {};
  Object.keys(THEME.status).forEach(function(status) { theme.status[status] = value('status-' + status, THEME.status[status]); });
  return theme;
}

/** @private */
function injectThemeVariables() {
  if (document.querySelector('style[data-athena-inspector-theme]')) return;
  var style = document.createElement('style');
  style.setAttribute('data-athena-inspector-theme', '');
  var declarations = Object.keys(THEME_CSS_VARIABLES).map(function (name) {
    return '  ' + name + ': ' + THEME_CSS_VARIABLES[name] + ';';
  });
  style.textContent = ':where(:root) {\n  color-scheme: dark;\n' + declarations.join('\n') + '\n}';
  document.head.appendChild(style);
}

injectThemeVariables();

/**
 * Opt into Athena's default layout, typography, panel, and control styles.
 * Packages may override CSS variables or supply their own styles instead.
 * Theme variables and the data bridge do not require these base styles.
 * Compose the documented inspector-* classes for a single full-size view or a
 * dashboard; headers, cards, and page framing are optional.
 * Appends one stylesheet to document.head on the first call. Equally specific
 * rules earlier in the document lose to these defaults. Scope package overrides
 * under a root selector (for example, #root .inspector-page-title), or install
 * equally specific overrides after this call. Verify computed styles after init.
 *
 * @public
 * @returns {void}
 */
function injectBaseStyles() {
  injectThemeVariables();
  if (document.querySelector('style[data-athena-inspector-base]')) return;
  var style = document.createElement('style');
  style.setAttribute('data-athena-inspector-base', '');
  style.textContent = [
    '* { margin: 0; padding: 0; box-sizing: border-box; }',
    'body {',
    '  background: var(--athena-inspector-bg);',
    '  color: var(--athena-inspector-fg);',
    '  font-family: var(--athena-inspector-font);',
    '  display: flex;',
    '  flex-direction: column;',
    '  min-height: 100vh;',
    '  -webkit-font-smoothing: antialiased;',
    '  -moz-osx-font-smoothing: grayscale;',
    '}',
    '#root { display: flex; flex-direction: column; min-height: 100vh; }',
    '.inspector-content { flex: 1; min-height: 0; padding: 12px; }',
    '.inspector-grid {',
    '  display: grid;',
    '  grid-template-columns: repeat(auto-fit, minmax(min(280px, 100%), 1fr));',
    '  gap: 12px;',
    '}',
    '.inspector-panel {',
    '  min-width: 0;',
    '  overflow: hidden;',
    '  padding: 0;',
    '  border: 0;',
    '  background: transparent;',
    '}',
    '.inspector-panel .chart-container { min-height: 220px; padding: 0; }',
    '.inspector-span-all { grid-column: 1 / -1; }',
    '.inspector-title {',
    '  min-width: 0;',
    '  color: var(--athena-inspector-fg);',
    '  font-size: 13px;',
    '  font-weight: 600;',
    '  line-height: 1.25;',
    '  letter-spacing: -0.01em;',
    '}',
    '.inspector-section-title {',
    '  margin-bottom: 8px;',
    '  color: var(--athena-inspector-fg-muted);',
    '  font-size: 11px;',
    '  font-weight: 600;',
    '  line-height: 1.3;',
    '}',
    '.inspector-meta {',
    '  min-width: 0;',
    '  overflow: hidden;',
    '  color: var(--athena-inspector-fg-subtle);',
    '  font-family: var(--athena-inspector-font-mono);',
    '  font-size: var(--athena-inspector-tiny-size);',
    '  line-height: 1.4;',
    '  text-overflow: ellipsis;',
    '  white-space: nowrap;',
    '}',
    '.inspector-details { color: var(--athena-inspector-fg); line-height: 1.6; white-space: normal; }',
    '.header {',
    '  padding: var(--athena-inspector-header-pad);',
    '  font-size: var(--athena-inspector-header-size);',
    '  font-weight: var(--athena-inspector-header-weight);',
    '  color: var(--athena-inspector-fg-muted);',
    '  letter-spacing: var(--athena-inspector-header-spacing);',
    '  display: flex;',
    '  align-items: center;',
    '  justify-content: space-between;',
    '  gap: 10px;',
    '  flex-wrap: wrap;',
    '}',
    '.header > * { min-width: 0; }',
    '.control-inline, .metric-picker, .run-badge-row, .pill-row, .filter-group {',
    '  display: inline-flex;',
    '  align-items: center;',
    '  gap: 8px;',
    '  flex-wrap: wrap;',
    '}',
    '.control-label {',
    '  color: var(--athena-inspector-fg-subtle);',
    '  font-size: var(--athena-inspector-tiny-size);',
    '  font-weight: 500;',
    '  white-space: nowrap;',
    '}',
    '.status {',
    '  padding: var(--athena-inspector-status-pad);',
    '  font-size: var(--athena-inspector-small-size);',
    '  display: none;',
    '}',
    '.status.visible { display: flex; }',
    '.status-pill {',
    '  display: inline-flex;',
    '  align-items: center;',
    '  gap: 8px;',
    '  max-width: 100%;',
    '  min-height: 28px;',
    '  padding: 6px 12px;',
    '  border: 1px solid var(--athena-inspector-line);',
    '  border-radius: 9999px;',
    '  background: color-mix(in srgb, var(--athena-inspector-bg) 72%, transparent);',
    '  box-shadow: inset 0 1px 0 rgba(255,255,255,0.03);',
    '}',
    '.status-label {',
    '  color: var(--athena-inspector-fg-subtle);',
    '  font-size: 10px;',
    '  letter-spacing: 0.08em;',
    '  text-transform: uppercase;',
    '}',
    '.status-text {',
    '  color: var(--athena-inspector-fg-muted);',
    '  overflow: hidden;',
    '  text-overflow: ellipsis;',
    '  white-space: nowrap;',
    '}',
    '.chart-container {',
    '  flex: 1;',
    '  padding: var(--athena-inspector-chart-pad);',
    '  min-height: 0;',
    '  position: relative;',
    '}',
    'canvas { width: 100%; height: 100%; display: block; background: transparent; }',
    // Run badges — compact metadata chips
    '.run-badge {',
    '  font-size: 10px;',
    '  font-weight: 600;',
    '  padding: 5px 10px;',
    '  border-radius: 9999px;',
    '  letter-spacing: 0.01em;',
    '  display: inline-flex;',
    '  align-items: center;',
    '  gap: 6px;',
    '  background: color-mix(in srgb, var(--athena-inspector-surface) 86%, transparent);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  box-shadow: inset 0 1px 0 rgba(255,255,255,0.02);',
    '}',
    '.run-badge-dot { width: 8px; height: 8px; border-radius: 50%; flex-shrink: 0; }',
    '.run-badge.succeeded { background: color-mix(in srgb, var(--athena-inspector-status-succeeded) 12%, transparent); color: var(--athena-inspector-status-succeeded); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-succeeded) 30%, transparent); }',
    '.run-badge.failed { background: color-mix(in srgb, var(--athena-inspector-status-failed) 12%, transparent); color: var(--athena-inspector-status-failed); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-failed) 30%, transparent); }',
    '.run-badge.running { background: color-mix(in srgb, var(--athena-inspector-status-running) 15%, transparent); color: var(--athena-inspector-status-running); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-running) 30%, transparent); }',
    '.run-badge.killed { background: color-mix(in srgb, var(--athena-inspector-status-killed) 12%, transparent); color: var(--athena-inspector-status-killed); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-killed) 30%, transparent); }',
    '.run-badge.paused { background: color-mix(in srgb, var(--athena-inspector-status-paused) 12%, transparent); color: var(--athena-inspector-status-paused); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-paused) 30%, transparent); }',
    '.run-badge.created { background: color-mix(in srgb, var(--athena-inspector-status-created) 12%, transparent); color: var(--athena-inspector-status-created); border: 1px solid color-mix(in srgb, var(--athena-inspector-status-created) 30%, transparent); }',
    // Select dropdown — custom styled
    'select {',
    '  background: color-mix(in srgb, var(--athena-inspector-surface) 82%, transparent);',
    '  color: var(--athena-inspector-fg);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  border-radius: 6px;',
    '  padding: 5px 28px 5px 10px;',
    '  font-size: 11px;',
    '  font-family: var(--athena-inspector-font);',
    '  outline: none;',
    '  max-width: 220px;',
    '  appearance: none;',
    '  -webkit-appearance: none;',
    "  background-image: url(\"data:image/svg+xml,%3Csvg width='10' height='6' viewBox='0 0 10 6' fill='none' xmlns='http://www.w3.org/2000/svg'%3E%3Cpath d='M1 1l4 4 4-4' stroke='%23A1A1A1' stroke-width='1.5' stroke-linecap='round' stroke-linejoin='round'/%3E%3C/svg%3E\");",
    '  background-repeat: no-repeat;',
    '  background-position: right 10px center;',
    '  transition: all 0.2s ease-out;',
    '  cursor: pointer;',
    '}',
    'select:hover { border-color: var(--athena-inspector-line-hover); background-color: var(--athena-inspector-card); }',
    'select:focus { border-color: var(--athena-inspector-accent); box-shadow: 0 0 0 2px color-mix(in srgb, var(--athena-inspector-accent) 15%, transparent); }',
    'select option { background: var(--athena-inspector-surface); color: var(--athena-inspector-fg); }',
    'select[multiple] {',
    '  appearance: auto;',
    '  -webkit-appearance: menulist;',
    '  background-image: none;',
    '  border-radius: 8px;',
    '  padding: 8px 10px;',
    '  min-height: 92px;',
    '  max-height: 140px;',
    '  overflow-y: auto;',
    '}',
    'select[multiple] option {',
    '  padding: 2px 4px;',
    '}',
    // Text-like inputs
    'input[type="text"],',
    'input[type="search"],',
    'input[type="number"],',
    'input[type="email"],',
    'input[type="url"],',
    'textarea {',
    '  background: color-mix(in srgb, var(--athena-inspector-surface) 82%, transparent);',
    '  color: var(--athena-inspector-fg);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  border-radius: 6px;',
    '  padding: 6px 10px;',
    '  font-size: var(--athena-inspector-small-size);',
    '  font-family: var(--athena-inspector-font);',
    '  outline: none;',
    '  transition: all 0.2s ease-out;',
    '}',
    'input[type="text"]::placeholder,',
    'input[type="search"]::placeholder,',
    'input[type="number"]::placeholder,',
    'input[type="email"]::placeholder,',
    'input[type="url"]::placeholder,',
    'textarea::placeholder {',
    '  color: var(--athena-inspector-fg-subtle);',
    '}',
    'input[type="text"]:hover,',
    'input[type="search"]:hover,',
    'input[type="number"]:hover,',
    'input[type="email"]:hover,',
    'input[type="url"]:hover,',
    'textarea:hover { border-color: var(--athena-inspector-line-hover); }',
    'input[type="text"]:focus,',
    'input[type="search"]:focus,',
    'input[type="number"]:focus,',
    'input[type="email"]:focus,',
    'input[type="url"]:focus,',
    'textarea:focus { border-color: var(--athena-inspector-accent); box-shadow: 0 0 0 2px color-mix(in srgb, var(--athena-inspector-accent) 15%, transparent); }',
    // Range slider — custom track and thumb
    'input[type="range"] {',
    '  -webkit-appearance: none;',
    '  appearance: none;',
    '  background: transparent;',
    '  outline: none;',
    '  cursor: pointer;',
    '}',
    'input[type="range"]::-webkit-slider-runnable-track {',
    '  height: 4px;',
    '  background: var(--athena-inspector-line);',
    '  border-radius: 2px;',
    '}',
    'input[type="range"]::-webkit-slider-thumb {',
    '  -webkit-appearance: none;',
    '  width: 14px;',
    '  height: 14px;',
    '  border-radius: 50%;',
    '  background: var(--athena-inspector-accent);',
    '  border: 2px solid var(--athena-inspector-bg);',
    '  margin-top: -5px;',
    '  box-shadow: 0 0 6px color-mix(in srgb, var(--athena-inspector-accent) 30%, transparent);',
    '  transition: box-shadow 0.2s ease-out;',
    '}',
    'input[type="range"]:hover::-webkit-slider-thumb,',
    'input[type="range"]:focus::-webkit-slider-thumb {',
    '  box-shadow: 0 0 10px color-mix(in srgb, var(--athena-inspector-accent) 50%, transparent);',
    '}',
    // Firefox range slider
    'input[type="range"]::-moz-range-track {',
    '  height: 4px;',
    '  background: var(--athena-inspector-line);',
    '  border-radius: 2px;',
    '  border: none;',
    '}',
    'input[type="range"]::-moz-range-thumb {',
    '  width: 14px;',
    '  height: 14px;',
    '  border-radius: 50%;',
    '  background: var(--athena-inspector-accent);',
    '  border: 2px solid var(--athena-inspector-bg);',
    '  box-shadow: 0 0 6px color-mix(in srgb, var(--athena-inspector-accent) 30%, transparent);',
    '}',
    'input[type="range"]:hover::-moz-range-thumb,',
    'input[type="range"]:focus::-moz-range-thumb {',
    '  box-shadow: 0 0 10px color-mix(in srgb, var(--athena-inspector-accent) 50%, transparent);',
    '}',
    // Buttons
    'button {',
    '  background: color-mix(in srgb, var(--athena-inspector-surface) 78%, transparent);',
    '  color: var(--athena-inspector-fg-muted);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  border-radius: 6px;',
    '  padding: 5px 12px;',
    '  font-size: 11px;',
    '  font-weight: 500;',
    '  font-family: var(--athena-inspector-font);',
    '  cursor: pointer;',
    '  outline: none;',
    '  white-space: nowrap;',
    '  transition: all 0.2s ease-out;',
    '}',
    'button:hover { color: var(--athena-inspector-fg); background: var(--athena-inspector-elevated); border-color: var(--athena-inspector-line-hover); }',
    'button:active { filter: brightness(1.08); }',
    'button.active { background: color-mix(in srgb, var(--athena-inspector-accent) 12%, transparent); color: var(--athena-inspector-accent); border-color: color-mix(in srgb, var(--athena-inspector-accent) 40%, transparent); }',
    'button:focus-visible { outline: 2px solid var(--athena-inspector-accent); outline-offset: 1px; }',
    // Checkbox — custom styled
    '.athena-checkbox {',
    '  position: relative;',
    '  display: inline-flex;',
    '  align-items: center;',
    '  cursor: pointer;',
    '}',
    '.athena-checkbox input { position: absolute; opacity: 0; width: 0; height: 0; }',
    '.athena-checkbox .checkmark {',
    '  width: 14px;',
    '  height: 14px;',
    '  border-radius: 4px;',
    '  background: var(--athena-inspector-surface);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  display: inline-flex;',
    '  align-items: center;',
    '  justify-content: center;',
    '  flex-shrink: 0;',
    '  transition: all 0.15s ease-out;',
    '}',
    '.athena-checkbox input:checked + .checkmark::after {',
    "  content: '';",
    '  width: 4px;',
    '  height: 7px;',
    '  border: solid currentColor;',
    '  border-width: 0 1.5px 1.5px 0;',
    '  transform: rotate(45deg);',
    '  margin-top: -1px;',
    '}',
    // Compact mode
    '@media (max-height: 280px) {',
    '  .header { display: none !important; }',
    '  .info-overlay { display: none !important; }',
    '  .status { display: none !important; }',
    '  .chart-container { padding: 4px 8px 8px; }',
    '}',
    // Tooltip
    '.tooltip {',
    '  position: absolute;',
    '  background: var(--athena-inspector-card);',
    '  border: 1px solid var(--athena-inspector-line);',
    '  border-radius: 6px;',
    '  padding: 6px 8px;',
    '  font-size: var(--athena-inspector-tiny-size);',
    '  color: var(--athena-inspector-fg);',
    '  pointer-events: none;',
    '  z-index: 100;',
    '  white-space: nowrap;',
    '  box-shadow: 0 4px 24px rgba(0, 0, 0, 0.4);',
    '}',
    '.line-chart-tooltip { pointer-events: auto; overflow: auto; width: max-content; }',
    '.line-chart-tooltip-heading { margin-bottom: 6px; font-weight: 600; }',
    '.line-chart-tooltip-row { display: flex; align-items: center; gap: 6px; padding: 2px 0; }',
    '.line-chart-tooltip-dot { width: 7px; height: 7px; border-radius: 50%; flex-shrink: 0; }',
    '.line-chart-tooltip-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; }',
    '.line-chart-tooltip-value { flex-shrink: 0; font-variant-numeric: tabular-nums; }',
    '.chart-container > canvas:focus-visible { outline: 1px solid var(--athena-inspector-accent); outline-offset: -1px; }',
    // Scrollable content
    '.scroll-container {',
    '  flex: 1;',
    '  overflow-y: auto;',
    '  min-height: 0;',
    '}',
    /* Global scrollbar styling for inspector surfaces */
    '* {',
    '  scrollbar-width: thin;',
    '  scrollbar-color: var(--athena-inspector-line-hover) var(--athena-inspector-bg);',
    '}',
    '*::-webkit-scrollbar { width: 8px; height: 8px; }',
    '*::-webkit-scrollbar-track { background: var(--athena-inspector-bg); }',
    '*::-webkit-scrollbar-thumb {',
    '  background: linear-gradient(180deg, var(--athena-inspector-line-hover) 0%, var(--athena-inspector-line) 100%);',
    '  border-radius: 9999px;',
    '  border: 1px solid var(--athena-inspector-bg);',
    '}',
    '*::-webkit-scrollbar-thumb:hover { background: var(--athena-inspector-accent); }',
    '*::-webkit-scrollbar-corner { background: var(--athena-inspector-bg); }',
    '.scroll-container::-webkit-scrollbar { width: 6px; }',
    '.scroll-container::-webkit-scrollbar-track { background: transparent; }',
    '.scroll-container::-webkit-scrollbar-thumb { background: var(--athena-inspector-line); border-radius: 3px; }',
    '.scroll-container::-webkit-scrollbar-thumb:hover { background: var(--athena-inspector-fg-subtle); }',
  ].join('\n') + `
/* Composable inspector design. Values come from the shared theme above. */
/* Compact views reserve only the title row for host controls. Content scrolls
   rather than crushing a chart or image below its readable minimum. */
.inspector-view { flex: 1; min-width: 0; min-height: 0; height: 100%; padding: 12px; overflow: auto; }
.inspector-view-header { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: center; gap: 14px; min-width: 0; }
.inspector-view-heading { min-width: 0; }
.inspector-view-title { font-family: var(--athena-inspector-font-display); font-size: 17px; font-weight: 600; line-height: 1.4; letter-spacing: -.02em; }
.inspector-view-heading:only-child .inspector-view-title { padding-right: 76px; }
.inspector-view-heading > .inspector-meta { margin-top: 4px; color: var(--athena-inspector-fg-muted); line-height: 1.3; }
.inspector-view .inspector-meta { font-size: 10px; }
.inspector-view-status { display: inline-flex; align-items: center; justify-content: flex-end; min-width: 76px; gap: 6px; white-space: nowrap; font-size: 10px; color: var(--athena-inspector-status-succeeded); }
.inspector-view-status .inspector-dot { width: 5px; height: 5px; background: currentColor; }
.inspector-gallery { display: grid; grid-template-rows: auto auto auto auto; gap: 12px; }
.inspector-gallery-preview { position: relative; min-width: 0; align-self: start; margin: 0; }
.inspector-gallery-preview > img { display: block; width: 100%; height: auto; }
.inspector-gallery-label { margin-top: 8px; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); line-height: 1.5; }
.inspector-gallery-legend { margin-top: 8px; display: flex; align-items: center; gap: 8px; font: 8px var(--athena-inspector-font-mono); color: var(--athena-inspector-fg); text-shadow: 0 1px 3px var(--athena-inspector-bg); }
.inspector-gallery-ramp { flex: 1; max-width: 180px; height: 4px; border-radius: 2px; background: var(--inspector-image-ramp, linear-gradient(90deg, var(--athena-inspector-bg), var(--athena-inspector-fg))); }
.inspector-gallery-thumbnails { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 6px; min-width: 0; }
.inspector-gallery-thumbnail { position: relative; min-width: 0; height: 54px; padding: 0; overflow: hidden; cursor: pointer; border: 1px solid var(--athena-inspector-line); border-radius: 4px; background: var(--athena-inspector-surface); transition: border-color 0.2s ease-out, background-color 0.2s ease-out, color 0.2s ease-out; }
.inspector-gallery-thumbnail img { display: block; width: 100%; height: 100%; object-fit: cover; }
.inspector-gallery-thumbnail > span { position: absolute; left: 5px; bottom: 4px; font: 8px var(--athena-inspector-font-mono); color: var(--athena-inspector-fg); text-shadow: 0 1px 4px var(--athena-inspector-bg); }
.inspector-gallery-thumbnail[aria-pressed="true"] { border: 2px solid var(--athena-inspector-accent); }
.inspector-gallery-thumbnail[aria-pressed="true"]::after { content: '✓'; position: absolute; right: 4px; top: 4px; width: 13px; height: 13px; border-radius: 50%; font: 9px/13px var(--athena-inspector-font); background: var(--athena-inspector-accent); color: var(--athena-inspector-bg); text-align: center; }
.inspector-gallery-meta { display: flex; align-items: baseline; justify-content: space-between; flex-wrap: wrap; gap: 6px 12px; }
.inspector-gallery-meta .inspector-meta { font-size: 9px; }
.inspector-view :is(button, a):focus-visible { outline: 2px solid var(--athena-inspector-accent); outline-offset: 2px; }
@media (max-width: 849px) and (max-height: 450px) {
  .inspector-view-title { font-size: 15px; }
  .inspector-gallery-thumbnail { height: 40px; }
  .inspector-gallery-legend { font-size: 7.5px; }
}
@media (min-width: 850px) {
  .inspector-view-title { font-size: 24px; }
  .inspector-view .inspector-meta, .inspector-view-status { font-size: 12px; }
  .inspector-gallery { grid-template-columns: minmax(0, 1fr) 290px; grid-template-rows: auto auto auto; gap: 22px; }
  .inspector-gallery > .inspector-view-header, .inspector-gallery-meta { grid-column: 1 / -1; }
  .inspector-gallery-preview > img { object-fit: contain; }
  .inspector-gallery-thumbnails { grid-template-columns: repeat(2, minmax(0, 1fr)); grid-template-rows: repeat(4, minmax(54px, 1fr)); gap: 10px; }
  .inspector-gallery-thumbnail { height: auto; }
  .inspector-gallery-thumbnail > span { font-size: 12px; }
}
.inspector-surface { flex: 1; min-width: 0; min-height: 0; }
.inspector-surface[data-layout="fill"] { display: flex; flex: none; flex-direction: column; height: 100vh; overflow: hidden; }
.inspector-surface[data-layout="fill"] > .chart-container,
.inspector-surface[data-layout="fill"] > .inspector-plot { flex: 1; width: 100%; height: auto; min-height: 0; margin: 0; padding: 0; }
.inspector-page { width: 100%; max-width: var(--athena-inspector-page-width); padding: 12px; margin: 0 auto; }
.inspector-caption { display: inline-flex; align-items: center; gap: 8px; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-tiny-size); }
.inspector-dot { display: inline-block; flex-shrink: 0; width: 6px; height: 6px; background: var(--inspector-series-color, var(--athena-inspector-accent)); border-radius: 50%; }
.inspector-page-header { display: flex; justify-content: space-between; align-items: end; gap: 24px; padding: 0 0 8px; }
.inspector-page-title { font-family: var(--athena-inspector-font); font-size: 18px; line-height: 1.3; font-weight: 600; letter-spacing: -.015em; margin-bottom: 8px; overflow-wrap: anywhere; }
.inspector-page-description { max-width: 640px; font-size: var(--athena-inspector-body-size); line-height: 1.65; color: var(--athena-inspector-fg-muted); }
.inspector-toolbar { display: flex; gap: 12px 24px; align-items: center; flex-shrink: 0; flex-wrap: wrap; }
.inspector-button, .inspector-segmented button { min-height: 34px; padding: 7px 12px; background: var(--athena-inspector-elevated); border: 1px solid var(--athena-inspector-line); border-radius: 6px; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-tiny-size); }
.inspector-button:hover, .inspector-segmented button:hover { color: var(--athena-inspector-fg); border-color: var(--athena-inspector-fg-subtle); }
.inspector-segmented { display: flex; border: 1px solid var(--athena-inspector-line); border-radius: 6px; padding: 2px; }
.inspector-segmented button { min-height: 28px; padding: 5px 9px; background: transparent; border: 0; border-radius: 4px; }
.inspector-segmented button[aria-pressed="true"] { background: var(--athena-inspector-line); color: var(--athena-inspector-fg); }
.inspector-grid { gap: var(--athena-inspector-layout-gap); width: 100%; margin: 0 auto; }
.inspector-grid[data-columns="2"] { grid-template-columns: repeat(2, minmax(0, 1fr)); }
.inspector-card { min-width: 0; border: 0; background: transparent; }
.inspector-card-header { display: flex; gap: 14px; align-items: start; padding: 0 0 8px; }
.inspector-card-header > div { min-width: 0; }
.inspector-card-title { font-family: var(--athena-inspector-font); font-size: 15px; line-height: 1.5; letter-spacing: -.015em; font-weight: 550; overflow-wrap: anywhere; }
.inspector-card-description { color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-tiny-size); line-height: 1.6; margin-top: 3px; }
.inspector-plot { height: var(--athena-inspector-plot-height); min-width: 0; margin: 0; overflow: hidden; }
.inspector-plot > .chart-container { height: 100%; width: 100%; min-height: 0; padding: 0; }
.inspector-card-body { padding: 0 var(--athena-inspector-panel-padding) var(--athena-inspector-panel-padding); }
.inspector-card-footer { padding: 12px var(--athena-inspector-panel-padding); border-top: 1px solid var(--athena-inspector-line); color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-tiny-size); line-height: 1.65; }
.inspector-check { display: flex; align-items: center; gap: 8px; color: var(--athena-inspector-fg-muted); cursor: pointer; width: fit-content; }
.inspector-check input { accent-color: var(--athena-inspector-accent); width: 13px; height: 13px; }
.inspector-notice { margin-top: 8px; max-width: 640px; color: var(--athena-inspector-accent-light); font-size: var(--athena-inspector-tiny-size); line-height: 1.65; }
.inspector-legend { display: flex; gap: var(--athena-inspector-layout-gap); flex-wrap: wrap; }
.inspector-legend-item { display: inline-flex; gap: 6px; align-items: center; }
.inspector-metrics { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(200px, 100%), 1fr)); padding: 0; gap: 12px 24px; }
.inspector-metric + .inspector-metric { padding-left: 0; }
.inspector-metric-label { color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-tiny-size); }
.inspector-metric-value { font-size: var(--athena-inspector-body-size); line-height: 1.5; font-variant-numeric: tabular-nums; }
.inspector-metric-unit { font-size: var(--athena-inspector-tiny-size); font-weight: 400; letter-spacing: 0; color: var(--athena-inspector-fg-subtle); }
.inspector-sparkline { height: 44px; margin-top: 7px; }
.inspector-footer { display: flex; justify-content: space-between; gap: 30px; padding-top: 24px; color: var(--athena-inspector-fg-subtle); font-size: var(--athena-inspector-tiny-size); line-height: 1.75; }
.inspector-footer details { max-width: 760px; }
.inspector-footer summary { cursor: pointer; color: var(--athena-inspector-fg-muted); }
.inspector-footer p { margin-top: 8px; }
.inspector-data-status { display: flex; align-items: baseline; flex-wrap: wrap; gap: 8px; padding: 6px 0; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); }
.inspector-data-status details { max-width: 100%; overflow-wrap: anywhere; }
.inspector-data-status summary { cursor: pointer; }
.inspector-surface [hidden] { display: none !important; }
.inspector-surface a { color: var(--athena-inspector-accent-light); text-underline-offset: 3px; }
.inspector-surface code { font-family: var(--athena-inspector-font-mono); }
.inspector-surface :is(button, input, summary, a):focus-visible { outline: 2px solid var(--athena-inspector-accent); outline-offset: 4px; }
@media (max-width: 1050px) {
  .inspector-page-header { flex-direction: column; align-items: start; gap: 18px; }
}
@media (max-width: 700px) {
  .inspector-grid[data-columns="2"] { grid-template-columns: minmax(0, 1fr); }
  .inspector-metrics { grid-template-columns: minmax(0, 1fr); gap: 18px; }
  .inspector-metric + .inspector-metric { padding: 18px 0 0; border-left: 0; border-top: 1px solid var(--athena-inspector-line); }
  .inspector-footer { flex-direction: column; gap: 12px; }
}
/* Unboxed figures, compact results, and related controls. */
.inspector-figure { margin: 0; min-width: 0; align-self: start; }
.inspector-figure-frame { position: relative; min-width: 0; }
.inspector-figure img { display: block; width: 100%; height: auto; }
.inspector-figure figcaption { margin-top: 8px; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); line-height: 1.5; }
.inspector-figure-placeholder { aspect-ratio: var(--inspector-figure-aspect, 9 / 5); display: grid; place-items: center; }
.inspector-figure [data-previous="true"] { filter: blur(1.5px); opacity: .7; }
.inspector-figure-overlay { position: absolute; inset: 0; display: grid; place-items: center; }
.inspector-figure-overlay span { padding: 6px 10px; background: var(--athena-inspector-bg); color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); overflow-wrap: anywhere; }
.inspector-table-scroll { min-width: 0; overflow-x: auto; }
.inspector-table { width: 100%; border-collapse: collapse; font-size: var(--athena-inspector-small-size); }
.inspector-table th, .inspector-table td { padding: 10px 12px; border-bottom: 1px solid var(--athena-inspector-line); text-align: right; vertical-align: top; font-variant-numeric: tabular-nums; }
.inspector-table thead th { color: var(--athena-inspector-fg-muted); font-weight: 500; }
.inspector-table tbody th { text-align: left; font-weight: 500; }
.inspector-details { border-top: 1px solid var(--athena-inspector-line); padding-top: 12px; }
.inspector-details summary { cursor: pointer; font-size: var(--athena-inspector-body-size); font-weight: 500; }
.inspector-details > :not(summary) { margin-top: 12px; }
.inspector-values { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 300px), 1fr)); gap: 12px 24px; }
.inspector-values dt { color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); }
.inspector-values dd { margin-top: 4px; font-size: var(--athena-inspector-small-size); line-height: 1.5; overflow-wrap: anywhere; }
.inspector-toolbar label { display: flex; align-items: center; gap: 8px; min-width: 0; color: var(--athena-inspector-fg-muted); font-size: var(--athena-inspector-small-size); }
.inspector-control-group { display: flex; align-items: center; gap: 8px; max-width: 100%; min-width: 0; }
.inspector-control-group label { flex: 1; white-space: nowrap; }
.inspector-control-group input[type="range"] { width: 180px; min-width: 0; flex: 1; margin: 0; }
.inspector-control-group output { color: var(--athena-inspector-fg); font-variant-numeric: tabular-nums; }
.inspector-control-group button { flex: 0 0 auto; }
.inspector-button:disabled { opacity: .45; background: transparent; border-color: transparent; cursor: default; }
@media (max-width: 520px) {
  .inspector-control-group { flex-basis: 100%; width: 100%; }
  .inspector-control-group input[type="range"] { width: 0; }
}

`;
  document.head.appendChild(style);
}
