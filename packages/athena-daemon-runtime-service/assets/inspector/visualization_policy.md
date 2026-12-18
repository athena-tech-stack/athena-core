# Athena Inspector Visualization Reference

This optional reference extends `athena:inspector-authoring`. Load it for layouts, charts,
shared UI, or Three.js. Package, bridge, and lifecycle rules stay in the authoring reference.

## Composable design

Opt into defaults with `injectBaseStyles()`. Customize scoped `--athena-inspector-*` variables
or supply local CSS. Follow the documented injection order and check computed styles after init;
avoid accumulating `!important` fixes. Do not mutate `THEME` or copy the runtime.

Compose these optional classes with plain HTML or Preact:

Athena sizes the iframe; ordinary inspector content scrolls with its document. Use
`.inspector-surface[data-layout="fill"]` only for viewport-sized layouts that own internal overflow.

| Purpose | Classes |
| --- | --- |
| Surface | `.inspector-surface`; `data-layout="fill"` fills without framing. |
| Page | `.inspector-page`, `.inspector-page-header`, `.inspector-page-title`, `.inspector-page-description`. |
| Grid | `.inspector-grid`, `data-columns="2"`, `.inspector-span-all`. |
| Unboxed section | `.inspector-card`, `.inspector-card-header`, `.inspector-card-title`, `.inspector-card-description`, `.inspector-card-body`, `.inspector-card-footer`. |
| Plot | `.inspector-plot`; customize `--athena-inspector-plot-height`. |
| Controls | `.inspector-toolbar`, `.inspector-control-group`, `.inspector-button`, `.inspector-segmented`, `.inspector-check`. |
| Summary values | `.inspector-metrics` with `.inspector-metric-label` and `.inspector-metric-value`. |
| Figure | `.inspector-figure`, `.inspector-figure-frame`; captions below natural-size images. |
| Results | `.inspector-table-scroll` around `.inspector-table`; numeric cells align right, row headings align left. |
| Details | `<details class="inspector-details">` with `<dl class="inspector-values">` for responsive label/value groups. |
| Feedback | `InspectorDataStatus`, `.inspector-notice`; hide absent messages. |

Use `InspectorViewHeader`, `ArtifactFigure`, and `ImageGallery` for image review; their
generated contracts below own component behavior and caller obligations.

## Default inspector composition

- Do not duplicate host controls.
- No run pills or chip rows: do not add `RunBadges` or use `Badge` for run names.
- Compare the host-selected runs. Do not add `RunToggles`, run checkboxes, or interactive legend
  filtering unless requested. A labeled `Select` may choose one run for a model/image view;
  that selection must not silently filter comparison charts.
- Legends show names/colors; do not repeat names in extra controls or headings.
- Separate model review (maps/checkpoints) from comparison (comparative results), beyond titles.
- Use short headings and units. Omit redundant subtitles, charts, and instructions;
  show actionable guidance only when applicable.

### Readability and spacing

Use the shared compact page title. Keep primary labels, controls, and table text readable,
normally 13–14px; reserve smaller text for secondary captions. Shorten repeated explanation and
collapse secondary definitions or setup details. Keep essential units, legends, and interpretation
caveats visible. Check chart labels at their displayed size: SVG viewBox scaling can shrink text
along with the plot. Adapt layout so labels stay legible at narrow widths.

Use unboxed charts/figures, 12px page padding, muted captions below natural-proportion
images, and compact result tables. Reserve image aspect ratio only for empty placeholders;
use `.inspector-plot` for chart height.

Use a vertical page grid with `align-content: start` and the layout-gap token.
Group slider/value/Latest in `.inspector-control-group`; it wraps together on narrow views.
Labels are muted, disabled Latest quiet, and dropdown widths intrinsic. Label region
selection “Evaluate over”.

Use the authoring reference's lifecycle and verification rules. For custom charts, read effective
tokens with `readTheme(element)` and rerender after external CSS changes.

## Charts and shared UI

Give charts a nonzero container; shared charts own resize and cleanup. Use the shared tooltip.
Controlled UI owns persisted state. Use `InspectorDataStatus` for compact stale/unavailable
feedback with collapsed Details. Retain usable content and expose Retry where available;
avoid red error panels.

## Three.js scene extension

Include the extension outside any script element in `src/index.html`:

```html
<!-- LIB -->
<script src="three.min.js"></script>
```

Call `dispose()` for manually created scenes; `useScene()` owns cleanup. Use the generated
contracts below for supported APIs. Undocumented runtime helpers are private.
