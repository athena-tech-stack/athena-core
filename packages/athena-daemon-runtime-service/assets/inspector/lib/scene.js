// Athena Inspector 3D Scene — Three.js wrapper with orbit controls
// Requires: THREE (global), THEME (from theme.js)

// ============================================================
// Orbit Controls (built-in, no external dependency)
// ============================================================

/** @private */
function AthenaOrbitControls(camera, domElement) {
  this.camera = camera;
  this.domElement = domElement;
  this.target = new THREE.Vector3();
  this.enableDamping = true;
  this.dampingFactor = 0.08;
  this.rotateSpeed = 1.0;
  this.zoomSpeed = 1.0;
  this.panSpeed = 1.0;
  this.minDistance = 0.5;
  this.maxDistance = 100;
  this.minPolarAngle = 0;
  this.maxPolarAngle = Math.PI;
  this.enabled = true;

  // Internal state
  this._spherical = new THREE.Spherical();
  this._sphericalDelta = new THREE.Spherical();
  this._panOffset = new THREE.Vector3();
  this._scale = 1;
  this._state = 0; // 0=NONE, 1=ROTATE, 2=ZOOM, 3=PAN
  this._rotateStart = new THREE.Vector2();
  this._rotateEnd = new THREE.Vector2();
  this._panStart = new THREE.Vector2();
  this._panEnd = new THREE.Vector2();

  var self = this;
  var offset = new THREE.Vector3();

  this.update = function() {
    offset.copy(self.camera.position).sub(self.target);
    self._spherical.setFromVector3(offset);

    if (self.enableDamping) {
      self._spherical.theta += self._sphericalDelta.theta * self.dampingFactor;
      self._spherical.phi += self._sphericalDelta.phi * self.dampingFactor;
    } else {
      self._spherical.theta += self._sphericalDelta.theta;
      self._spherical.phi += self._sphericalDelta.phi;
    }

    self._spherical.phi = Math.max(self.minPolarAngle, Math.min(self.maxPolarAngle, self._spherical.phi));
    self._spherical.makeSafe();
    self._spherical.radius *= self._scale;
    self._spherical.radius = Math.max(self.minDistance, Math.min(self.maxDistance, self._spherical.radius));

    if (self.enableDamping) {
      self.target.addScaledVector(self._panOffset, self.dampingFactor);
    } else {
      self.target.add(self._panOffset);
    }

    offset.setFromSpherical(self._spherical);
    self.camera.position.copy(self.target).add(offset);
    self.camera.lookAt(self.target);

    if (self.enableDamping) {
      self._sphericalDelta.theta *= (1 - self.dampingFactor);
      self._sphericalDelta.phi *= (1 - self.dampingFactor);
      self._panOffset.multiplyScalar(1 - self.dampingFactor);
    } else {
      self._sphericalDelta.set(0, 0, 0);
      self._panOffset.set(0, 0, 0);
    }
    self._scale = 1;
  };

  function rotateLeft(angle) { self._sphericalDelta.theta -= angle; }
  function rotateUp(angle) { self._sphericalDelta.phi -= angle; }

  function panLeft(distance) {
    var v = new THREE.Vector3();
    v.setFromMatrixColumn(self.camera.matrix, 0);
    v.multiplyScalar(-distance);
    self._panOffset.add(v);
  }

  function panUp(distance) {
    var v = new THREE.Vector3();
    v.setFromMatrixColumn(self.camera.matrix, 1);
    v.multiplyScalar(distance);
    self._panOffset.add(v);
  }

  function handleMouseDownRotate(event) {
    self._rotateStart.set(event.clientX, event.clientY);
  }

  function handleMouseDownPan(event) {
    self._panStart.set(event.clientX, event.clientY);
  }

  function handleMouseMoveRotate(event) {
    self._rotateEnd.set(event.clientX, event.clientY);
    var rotateDelta = new THREE.Vector2().subVectors(self._rotateEnd, self._rotateStart);
    rotateLeft(2 * Math.PI * rotateDelta.x / self.domElement.clientHeight * self.rotateSpeed);
    rotateUp(2 * Math.PI * rotateDelta.y / self.domElement.clientHeight * self.rotateSpeed);
    self._rotateStart.copy(self._rotateEnd);
  }

  function handleMouseMovePan(event) {
    self._panEnd.set(event.clientX, event.clientY);
    var panDelta = new THREE.Vector2().subVectors(self._panEnd, self._panStart);
    var dist = offset.length();
    panLeft(2 * panDelta.x * dist / self.domElement.clientHeight * self.panSpeed);
    panUp(2 * panDelta.y * dist / self.domElement.clientHeight * self.panSpeed);
    self._panStart.copy(self._panEnd);
  }

  function onMouseDown(event) {
    if (!self.enabled) return;
    event.preventDefault();
    if (event.button === 0) { self._state = 1; handleMouseDownRotate(event); }
    else if (event.button === 1) { self._state = 3; handleMouseDownPan(event); }
    else if (event.button === 2) { self._state = 3; handleMouseDownPan(event); }
    if (self._state !== 0) {
      document.addEventListener('mousemove', onMouseMove, false);
      document.addEventListener('mouseup', onMouseUp, false);
    }
  }

  function onMouseMove(event) {
    if (!self.enabled) return;
    event.preventDefault();
    if (self._state === 1) handleMouseMoveRotate(event);
    else if (self._state === 3) handleMouseMovePan(event);
  }

  function onMouseUp() {
    self._state = 0;
    document.removeEventListener('mousemove', onMouseMove, false);
    document.removeEventListener('mouseup', onMouseUp, false);
  }

  function onWheel(event) {
    if (!self.enabled) return;
    event.preventDefault();
    if (event.deltaY < 0) self._scale /= Math.pow(0.95, self.zoomSpeed);
    else if (event.deltaY > 0) self._scale *= Math.pow(0.95, self.zoomSpeed);
  }

  function onContextMenu(event) { event.preventDefault(); }

  // Touch support
  var _touchStart = {};
  var _touchPrevDist = 0;

  function onTouchStart(event) {
    if (!self.enabled) return;
    if (event.touches.length === 1) {
      self._state = 1;
      self._rotateStart.set(event.touches[0].clientX, event.touches[0].clientY);
    } else if (event.touches.length === 2) {
      self._state = 2;
      var dx = event.touches[0].clientX - event.touches[1].clientX;
      var dy = event.touches[0].clientY - event.touches[1].clientY;
      _touchPrevDist = Math.sqrt(dx * dx + dy * dy);
    }
  }

  function onTouchMove(event) {
    if (!self.enabled) return;
    event.preventDefault();
    if (event.touches.length === 1 && self._state === 1) {
      self._rotateEnd.set(event.touches[0].clientX, event.touches[0].clientY);
      var rotateDelta = new THREE.Vector2().subVectors(self._rotateEnd, self._rotateStart);
      rotateLeft(2 * Math.PI * rotateDelta.x / self.domElement.clientHeight * self.rotateSpeed);
      rotateUp(2 * Math.PI * rotateDelta.y / self.domElement.clientHeight * self.rotateSpeed);
      self._rotateStart.copy(self._rotateEnd);
    } else if (event.touches.length === 2 && self._state === 2) {
      var dx = event.touches[0].clientX - event.touches[1].clientX;
      var dy = event.touches[0].clientY - event.touches[1].clientY;
      var dist = Math.sqrt(dx * dx + dy * dy);
      if (dist > _touchPrevDist) self._scale /= Math.pow(0.95, self.zoomSpeed);
      else self._scale *= Math.pow(0.95, self.zoomSpeed);
      _touchPrevDist = dist;
    }
  }

  function onTouchEnd() { self._state = 0; }

  domElement.addEventListener('mousedown', onMouseDown, false);
  domElement.addEventListener('wheel', onWheel, { passive: false });
  domElement.addEventListener('contextmenu', onContextMenu, false);
  domElement.addEventListener('touchstart', onTouchStart, { passive: false });
  domElement.addEventListener('touchmove', onTouchMove, { passive: false });
  domElement.addEventListener('touchend', onTouchEnd, false);

  this.dispose = function() {
    domElement.removeEventListener('mousedown', onMouseDown);
    domElement.removeEventListener('wheel', onWheel);
    domElement.removeEventListener('contextmenu', onContextMenu);
    domElement.removeEventListener('touchstart', onTouchStart);
    domElement.removeEventListener('touchmove', onTouchMove);
    domElement.removeEventListener('touchend', onTouchEnd);
    document.removeEventListener('mousemove', onMouseMove);
    document.removeEventListener('mouseup', onMouseUp);
  };
}

// ============================================================
// AthenaScene — Three.js scene wrapper
// ============================================================

/**
 * Create a themed Three.js scene, renderer, camera, and orbit controls.
 *
 * @public
 * @param {HTMLCanvasElement} canvas
 * @param {Object=} options
 * @param {boolean=} options.antialias Defaults to true.
 * @param {boolean=} options.alpha Defaults to false.
 * @param {boolean=} options.fog Defaults to true.
 * @param {number=} options.fogDensity Defaults to 0.04.
 * @param {number=} options.fov Defaults to 60.
 * @param {number=} options.near Defaults to 0.1.
 * @param {number=} options.far Defaults to 1000.
 * @param {boolean=} options.damping Defaults to true.
 * @param {number=} options.minDistance Defaults to 0.5.
 * @param {number=} options.maxDistance Defaults to 100.
 * @param {boolean=} options.lights Defaults to true and installs hemisphere, directional, and ambient lights.
 * @constructor
 * @description Starts at camera position (5,5,5), observes window and parent resizing, and requires dispose() when manually owned.
 * @property {THREE.WebGLRenderer} renderer
 * @property {THREE.Scene} scene
 * @property {THREE.Camera} camera
 * @property {Object} controls Orbit controls with a public target vector, distance bounds, and damping toggle.
 * @property {THREE.Clock} clock
 */
function AthenaScene(canvas, options) {
  options = options || {};

  // Renderer
  this.renderer = new THREE.WebGLRenderer({
    canvas: canvas,
    antialias: options.antialias !== false,
    alpha: options.alpha || false
  });
  this.renderer.setPixelRatio(Math.min(window.devicePixelRatio, 2));
  this.renderer.setClearColor(new THREE.Color(THEME.bg), 1);
  this.renderer.outputColorSpace = THREE.SRGBColorSpace;

  // Scene
  this.scene = new THREE.Scene();
  this.scene.background = new THREE.Color(THEME.bg);

  // Fog
  if (options.fog !== false) {
    this.scene.fog = new THREE.FogExp2(new THREE.Color(THEME.bg), options.fogDensity || 0.04);
  }

  // Camera
  var rect = canvas.parentElement.getBoundingClientRect();
  this.camera = new THREE.PerspectiveCamera(
    options.fov || 60,
    rect.width / rect.height,
    options.near || 0.1,
    options.far || 1000
  );
  this.camera.position.set(5, 5, 5);
  this.camera.lookAt(0, 0, 0);

  // Controls
  this.controls = new AthenaOrbitControls(this.camera, canvas);
  if (options.damping !== undefined) this.controls.enableDamping = options.damping;
  if (options.minDistance) this.controls.minDistance = options.minDistance;
  if (options.maxDistance) this.controls.maxDistance = options.maxDistance;

  // Lighting
  if (options.lights !== false) {
    this.addLight('hemisphere');
    this.addLight('directional');
    this.addLight('ambient');
  }

  // Clock
  this.clock = new THREE.Clock();

  // Render loop
  this._frameCallbacks = [];
  this._running = false;
  this._animId = null;

  // Initial resize
  this.resize();

  // Auto resize
  var self = this;
  this._resizeHandler = function() { self.resize(); };
  window.addEventListener('resize', this._resizeHandler);

  // Track parent element size changes (gallery cards/modals can resize without window resize).
  this._resizeObserver = null;
  if (typeof ResizeObserver !== 'undefined' && canvas.parentElement) {
    this._resizeObserver = new ResizeObserver(function() { self.resize(); });
    this._resizeObserver.observe(canvas.parentElement);
  }
}

/**
 * Add a standard light to the scene.
 *
 * @public
 * @param {'hemisphere'|'directional'|'ambient'} type
 * @param {Object=} opts Type-specific overrides.
 * @param {string=} opts.skyColor Hemisphere sky; defaults to #1a1a3e.
 * @param {string=} opts.groundColor Hemisphere ground; defaults to THEME.bg.
 * @param {string=} opts.color Directional/ambient color; defaults to #e8e8f0/#ffffff.
 * @param {number=} opts.intensity Defaults to 0.4 hemisphere, 0.8 directional, or 0.2 ambient.
 * @param {number=} opts.x Directional x position; defaults to -3.
 * @param {number=} opts.y Directional y position; defaults to 5.
 * @param {number=} opts.z Directional z position; defaults to 4.
 * @returns {*}
 */
AthenaScene.prototype.addLight = function(type, opts) {
  opts = opts || {};
  switch (type) {
    case 'hemisphere':
      var hemi = new THREE.HemisphereLight(
        new THREE.Color(opts.skyColor || '#1a1a3e'),
        new THREE.Color(opts.groundColor || THEME.bg),
        opts.intensity || 0.4
      );
      this.scene.add(hemi);
      return hemi;
    case 'directional':
      var dir = new THREE.DirectionalLight(
        new THREE.Color(opts.color || '#e8e8f0'),
        opts.intensity || 0.8
      );
      dir.position.set(opts.x || -3, opts.y || 5, opts.z || 4);
      this.scene.add(dir);
      return dir;
    case 'ambient':
      var amb = new THREE.AmbientLight(
        new THREE.Color(opts.color || '#ffffff'),
        opts.intensity || 0.2
      );
      this.scene.add(amb);
      return amb;
  }
};

/** Resize the renderer and camera to the parent element's nonzero bounds. @public */
AthenaScene.prototype.resize = function() {
  var rect = this.renderer.domElement.parentElement.getBoundingClientRect();
  if (rect.width === 0 || rect.height === 0) return;
  this.camera.aspect = rect.width / rect.height;
  this.camera.updateProjectionMatrix();
  this.renderer.setSize(rect.width, rect.height);
};

/** Move the camera and keep it aimed at the current controls target.
 *
 * @public
 * @param {number} x
 * @param {number} y
 * @param {number} z
 */
AthenaScene.prototype.setCameraPosition = function(x, y, z) {
  this.camera.position.set(x, y, z);
  this.camera.lookAt(this.controls.target);
};

/** Move the controls target and aim the camera at it.
 *
 * @public
 * @param {number} x
 * @param {number} y
 * @param {number} z
 */
AthenaScene.prototype.lookAt = function(x, y, z) {
  this.controls.target.set(x, y, z);
  this.camera.lookAt(x, y, z);
};

/**
 * Register a persistent callback invoked with delta and elapsed seconds before
 * each frame. Callbacks remain registered for this scene's lifetime.
 *
 * @public
 * @param {function(number, number): void} callback
 */
AthenaScene.prototype.onFrame = function(callback) {
  this._frameCallbacks.push(callback);
};

/** Start the animation loop once; repeated calls while running are no-ops. @public */
AthenaScene.prototype.start = function() {
  if (this._running) return;
  this._running = true;
  var self = this;
  function loop() {
    if (!self._running) return;
    self._animId = requestAnimationFrame(loop);
    var context = self.renderer.getContext();
    if (context.isContextLost()) return;
    var dt = self.clock.getDelta();
    var t = self.clock.getElapsedTime();
    for (var i = 0; i < self._frameCallbacks.length; i++) {
      self._frameCallbacks[i](dt, t);
    }
    self.controls.update();
    try {
      self.renderer.render(self.scene, self.camera);
    } catch (error) {
      // Context loss can invalidate shader creation before its event is delivered.
      if (!context.isContextLost()) throw error;
    }
  }
  loop();
};

/** Stop the animation loop. @public */
AthenaScene.prototype.stop = function() {
  this._running = false;
  if (this._animId) cancelAnimationFrame(this._animId);
};

/** Stop rendering and release resize observers, controls, and renderer resources. @public */
AthenaScene.prototype.dispose = function() {
  this.stop();
  window.removeEventListener('resize', this._resizeHandler);
  if (this._resizeObserver) {
    this._resizeObserver.disconnect();
    this._resizeObserver = null;
  }
  this.controls.dispose();
  this.renderer.dispose();
};

/**
 * Capture the current scene as a PNG data URL.
 *
 * @public
 * @returns {string}
 */
AthenaScene.prototype.screenshot = function() {
  this.renderer.render(this.scene, this.camera);
  return this.renderer.domElement.toDataURL('image/png');
};

// ============================================================
// Raycasting Helper
// ============================================================

/**
 * Create pointer hit testing for tracked Three.js objects. Hover and click
 * callbacks receive the nearest recursive intersection or null.
 *
 * @public
 * @param {THREE.Scene} scene
 * @param {THREE.Camera} camera
 * @param {HTMLElement} domElement
 * @constructor
 */
function AthenaRaycaster(scene, camera, domElement) {
  this.raycaster = new THREE.Raycaster();
  this.mouse = new THREE.Vector2();
  this.scene = scene;
  this.camera = camera;
  this.domElement = domElement;
  this._objects = [];
  this._onHover = null;
  this._onClick = null;

  var self = this;
  domElement.addEventListener('mousemove', function(e) {
    var rect = domElement.getBoundingClientRect();
    self.mouse.x = ((e.clientX - rect.left) / rect.width) * 2 - 1;
    self.mouse.y = -((e.clientY - rect.top) / rect.height) * 2 + 1;
    if (self._onHover) {
      self.raycaster.setFromCamera(self.mouse, self.camera);
      var hits = self.raycaster.intersectObjects(self._objects, true);
      self._onHover(hits.length > 0 ? hits[0] : null, e);
    }
  });

  domElement.addEventListener('click', function(e) {
    if (self._onClick) {
      self.raycaster.setFromCamera(self.mouse, self.camera);
      var hits = self.raycaster.intersectObjects(self._objects, true);
      self._onClick(hits.length > 0 ? hits[0] : null, e);
    }
  });
}

/** Add an object to the recursive hit-test set.
 *
 * @public
 * @param {THREE.Object3D} obj
 */
AthenaRaycaster.prototype.track = function(obj) {
  this._objects.push(obj);
};

/** Register the hover callback, replacing the previous callback.
 *
 * @public
 * @param {function((THREE.Intersection|null), MouseEvent): void} fn
 */
AthenaRaycaster.prototype.onHover = function(fn) { this._onHover = fn; };

/** Register the click callback, replacing the previous callback.
 *
 * @public
 * @param {function((THREE.Intersection|null), MouseEvent): void} fn
 */
AthenaRaycaster.prototype.onClick = function(fn) { this._onClick = fn; };

// For Points raycasting (embedding projector, etc.)
/** Set the point-cloud hit-test radius.
 *
 * @public
 * @param {number} threshold Defaults to 0.1 when falsy.
 */
AthenaRaycaster.prototype.setPointThreshold = function(threshold) {
  this.raycaster.params.Points.threshold = threshold || 0.1;
};

// ============================================================
// Colormap Helpers
// ============================================================

/** @private */
var COLORMAPS = {
  viridis: [
    [0.267, 0.004, 0.329], [0.282, 0.140, 0.458], [0.253, 0.265, 0.530],
    [0.206, 0.372, 0.553], [0.163, 0.471, 0.558], [0.128, 0.567, 0.551],
    [0.134, 0.658, 0.517], [0.267, 0.749, 0.441], [0.478, 0.821, 0.318],
    [0.741, 0.873, 0.150], [0.993, 0.906, 0.144]
  ],
  plasma: [
    [0.050, 0.030, 0.528], [0.294, 0.011, 0.631], [0.492, 0.012, 0.658],
    [0.658, 0.078, 0.601], [0.798, 0.178, 0.483], [0.899, 0.302, 0.352],
    [0.963, 0.439, 0.228], [0.989, 0.596, 0.108], [0.973, 0.759, 0.045],
    [0.907, 0.924, 0.098], [0.940, 0.975, 0.131]
  ],
  inferno: [
    [0.001, 0.000, 0.014], [0.090, 0.046, 0.228], [0.232, 0.059, 0.437],
    [0.391, 0.062, 0.494], [0.549, 0.090, 0.443], [0.697, 0.155, 0.344],
    [0.823, 0.256, 0.227], [0.916, 0.395, 0.109], [0.964, 0.561, 0.023],
    [0.964, 0.746, 0.154], [0.988, 0.998, 0.645]
  ]
};

/**
 * Sample a named colormap at a normalized position.
 *
 * @public
 * @param {'viridis'|'plasma'|'inferno'} name Unknown names fall back to viridis.
 * @param {number} t Clamped to 0–1.
 * @returns {THREE.Color}
 */
function sampleColormap(name, t) {
  var map = COLORMAPS[name] || COLORMAPS.viridis;
  t = Math.max(0, Math.min(1, t));
  var idx = t * (map.length - 1);
  var lo = Math.floor(idx);
  var hi = Math.min(lo + 1, map.length - 1);
  var frac = idx - lo;
  return new THREE.Color(
    map[lo][0] + frac * (map[hi][0] - map[lo][0]),
    map[lo][1] + frac * (map[hi][1] - map[lo][1]),
    map[lo][2] + frac * (map[hi][2] - map[lo][2])
  );
}

/**
 * Build a one-pixel-high texture from a named colormap.
 *
 * @public
 * @param {'viridis'|'plasma'|'inferno'} name
 * @param {number=} width Defaults to 256.
 * @returns {THREE.CanvasTexture}
 */
function colormapToTexture(name, width) {
  width = width || 256;
  var canvas = document.createElement('canvas');
  canvas.width = width;
  canvas.height = 1;
  var ctx = canvas.getContext('2d');
  for (var i = 0; i < width; i++) {
    var c = sampleColormap(name, i / (width - 1));
    ctx.fillStyle = 'rgb(' + Math.round(c.r * 255) + ',' + Math.round(c.g * 255) + ',' + Math.round(c.b * 255) + ')';
    ctx.fillRect(i, 0, 1, 1);
  }
  var tex = new THREE.CanvasTexture(canvas);
  tex.needsUpdate = true;
  return tex;
}

// ============================================================
// Tooltip / Label Sprites
// ============================================================

/**
 * Create a text sprite suitable for labels inside a Three.js scene.
 *
 * @public
 * @param {string} text
 * @param {Object=} opts
 * @param {number=} opts.fontSize Defaults to 14.
 * @param {number=} opts.padding Defaults to 8.
 * @param {string=} opts.bgColor Defaults to THEME.surface.
 * @param {string=} opts.fgColor Defaults to THEME.fg.
 * @param {string=} opts.borderColor Defaults to THEME.line.
 * @returns {THREE.Sprite}
 */
function makeTooltipSprite(text, opts) {
  opts = opts || {};
  var fontSize = opts.fontSize || 14;
  var padding = opts.padding || 8;
  var bgColor = opts.bgColor || THEME.surface;
  var fgColor = opts.fgColor || THEME.fg;
  var borderColor = opts.borderColor || THEME.line;

  var canvas = document.createElement('canvas');
  var ctx = canvas.getContext('2d');
  ctx.font = fontSize + 'px ' + THEME.font;
  var textWidth = ctx.measureText(text).width;
  canvas.width = textWidth + padding * 2;
  canvas.height = fontSize + padding * 2;

  ctx.fillStyle = bgColor;
  ctx.fillRect(0, 0, canvas.width, canvas.height);
  ctx.strokeStyle = borderColor;
  ctx.lineWidth = 1;
  ctx.strokeRect(0, 0, canvas.width, canvas.height);
  ctx.fillStyle = fgColor;
  ctx.font = fontSize + 'px ' + THEME.font;
  ctx.textBaseline = 'middle';
  ctx.fillText(text, padding, canvas.height / 2);

  var tex = new THREE.CanvasTexture(canvas);
  var mat = new THREE.SpriteMaterial({ map: tex, transparent: true });
  var sprite = new THREE.Sprite(mat);
  sprite.scale.set(canvas.width / 100, canvas.height / 100, 1);
  return sprite;
}

/**
 * Create a text sprite at a Three.js position.
 *
 * @public
 * @param {string} text
 * @param {THREE.Vector3} position
 * @param {Object=} opts Tooltip-sprite overrides; defaults to transparent background/border and THEME.fgSubtle text.
 * @returns {THREE.Sprite}
 */
function makeAxisLabel(text, position, opts) {
  var sprite = makeTooltipSprite(text, opts || { bgColor: 'transparent', borderColor: 'transparent', fgColor: THEME.fgSubtle });
  sprite.position.copy(position);
  return sprite;
}

// ============================================================
// Grid Floor
// ============================================================

/**
 * Add a themed grid floor to a Three.js scene.
 *
 * @public
 * @param {THREE.Scene} scene
 * @param {Object=} opts
 * @param {number=} opts.size Defaults to 10.
 * @param {number=} opts.divisions Defaults to 20.
 * @param {number=} opts.y Defaults to 0.
 * @returns {THREE.GridHelper}
 */
function addGridFloor(scene, opts) {
  opts = opts || {};
  var size = opts.size || 10;
  var divisions = opts.divisions || 20;
  var grid = new THREE.GridHelper(size, divisions,
    new THREE.Color(THEME.line),
    new THREE.Color(THEME.grid)
  );
  grid.position.y = opts.y || 0;
  scene.add(grid);
  return grid;
}

// ============================================================
// 3D Axis Helper
// ============================================================

/**
 * Add X, Y, and Z axes to a Three.js scene.
 *
 * @public
 * @param {THREE.Scene} scene
 * @param {Object=} opts
 * @param {number=} opts.length Defaults to 3.
 * @param {string[]=} opts.labels When present, missing entries default to X, Y, and Z; omission adds no labels.
 * @returns {void}
 */
function addAxes(scene, opts) {
  opts = opts || {};
  var len = opts.length || 3;
  var colors = { x: '#ef4444', y: '#22c55e', z: '#3b82f6' };

  function makeLine(from, to, color) {
    var geo = new THREE.BufferGeometry().setFromPoints([
      new THREE.Vector3(from[0], from[1], from[2]),
      new THREE.Vector3(to[0], to[1], to[2])
    ]);
    var mat = new THREE.LineBasicMaterial({ color: new THREE.Color(color), transparent: true, opacity: 0.5 });
    return new THREE.Line(geo, mat);
  }

  scene.add(makeLine([0,0,0], [len,0,0], colors.x));
  scene.add(makeLine([0,0,0], [0,len,0], colors.y));
  scene.add(makeLine([0,0,0], [0,0,len], colors.z));

  if (opts.labels) {
    scene.add(makeAxisLabel(opts.labels[0] || 'X', new THREE.Vector3(len + 0.3, 0, 0)));
    scene.add(makeAxisLabel(opts.labels[1] || 'Y', new THREE.Vector3(0, len + 0.3, 0)));
    scene.add(makeAxisLabel(opts.labels[2] || 'Z', new THREE.Vector3(0, 0, len + 0.3)));
  }
}

// ============================================================
// DOM Tooltip Overlay (screen-space)
// ============================================================

/**
 * Create and append a hidden screen-space tooltip overlay for a 3D inspector.
 *
 * @public
 * @param {HTMLElement} container
 * @constructor
 */
function AthenaTooltip3D(container) {
  this.el = document.createElement('div');
  this.el.style.cssText = [
    'position:absolute', 'pointer-events:none', 'display:none',
    'background:' + THEME.surface, 'border:1px solid ' + THEME.line,
    'color:' + THEME.fg, 'font-size:11px', 'padding:4px 8px',
    'border-radius:4px', 'white-space:nowrap', 'z-index:100',
    'font-family:' + THEME.font
  ].join(';');
  container.appendChild(this.el);
}

/** Show trusted tooltip HTML 12px right and 8px above the supplied point.
 *
 * @public
 * @param {number} x
 * @param {number} y
 * @param {string} html
 */
AthenaTooltip3D.prototype.show = function(x, y, html) {
  this.el.innerHTML = html;
  this.el.style.display = 'block';
  this.el.style.left = (x + 12) + 'px';
  this.el.style.top = (y - 8) + 'px';
};

/** Project a 3D position to screen space and show trusted tooltip HTML.
 *
 * @public
 * @param {THREE.Vector3} worldPos
 * @param {THREE.Camera} camera
 * @param {THREE.WebGLRenderer} renderer
 * @param {string} html
 */
AthenaTooltip3D.prototype.showAt3D = function(worldPos, camera, renderer, html) {
  var v = worldPos.clone().project(camera);
  var w = renderer.domElement.clientWidth;
  var h = renderer.domElement.clientHeight;
  var x = (v.x * 0.5 + 0.5) * w;
  var y = (-v.y * 0.5 + 0.5) * h;
  this.show(x, y, html);
};

/** Hide the screen-space tooltip. @public */
AthenaTooltip3D.prototype.hide = function() {
  this.el.style.display = 'none';
};

// ============================================================
// Utility: THREE.Color from hex string
// ============================================================

/**
 * Convert a CSS color string to a Three.js color.
 *
 * @public
 * @param {string} hex
 * @returns {THREE.Color}
 */
function colorToThree(hex) {
  return new THREE.Color(hex);
}

/**
 * Create a standard material using a Run's canonical color.
 *
 * @public
 * @param {string} color Canonical color from the admitted Run context.
 * @param {Object=} opts
 * @param {number=} opts.roughness Defaults to 0.7.
 * @param {number=} opts.metalness Defaults to 0.1.
 * @param {boolean=} opts.transparent Defaults to false.
 * @param {number=} opts.opacity Defaults to 1.0.
 * @returns {THREE.MeshStandardMaterial}
 */
function runColorMaterial(color, opts) {
  opts = opts || {};
  return new THREE.MeshStandardMaterial({
    color: new THREE.Color(color),
    roughness: opts.roughness !== undefined ? opts.roughness : 0.7,
    metalness: opts.metalness !== undefined ? opts.metalness : 0.1,
    transparent: opts.transparent || false,
    opacity: opts.opacity !== undefined ? opts.opacity : 1.0
  });
}

// ============================================================
// Preact Hook: useScene()
// ============================================================

/**
 * Create and start one AthenaScene on mount, then dispose it on unmount.
 * Later canvas-ref or options changes do not recreate the scene.
 *
 * @public
 * @param {{current: (HTMLCanvasElement|null)}} canvasRef
 * @param {Object=} options
 * @returns {{current: (AthenaScene|null)}}
 */
function useScene(canvasRef, options) {
  var sceneRef = athena.useRef(null);

  athena.useEffect(function() {
    if (!canvasRef.current) return;
    sceneRef.current = new AthenaScene(canvasRef.current, options || {});
    sceneRef.current.start();
    return function() {
      if (sceneRef.current) {
        sceneRef.current.dispose();
        sceneRef.current = null;
      }
    };
  }, []);

  return sceneRef;
}
