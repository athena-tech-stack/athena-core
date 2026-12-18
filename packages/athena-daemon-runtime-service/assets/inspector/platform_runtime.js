(function() {
  function send(message) {
    if (window.parent !== window) window.parent.postMessage(message, '*');
  }
  send({type: 'inspector_bundle', bundle_fingerprint: '__ATHENA_BUNDLE_FINGERPRINT__'});
  function report(kind, message, stack) {
    var failure = {type: 'inspector_error', kind: kind, recoverable: false,
      message: String(message).slice(0, 4096).replace(/[\uD800-\uDBFF]$/, '')};
    if (stack) failure.stack = String(stack).slice(0, 8192).replace(/[\uD800-\uDBFF]$/, '');
    send(failure);
  }
  window.addEventListener('error', function(event) {
    report('uncaught_error', event.message || 'Unknown JavaScript error',
      event.error && event.error.stack);
  });
  window.addEventListener('unhandledrejection', function(event) {
    var reason = event.reason;
    report('unhandled_rejection', reason ? (reason.message || String(reason)) : 'Unhandled promise rejection',
      reason && reason.stack);
  });
})();
