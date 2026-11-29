// Loads the Arcium bar from the Arcium app: the local one when this page runs locally.
(function () {
  var local = /^(localhost|127\.0\.0\.1)$/.test(location.hostname);
  var app = local ? 'http://localhost:3005' : 'https://app.arciumsignals.com';
  var s = document.createElement('script');
  s.src = app + '/arcium-nav.js';
  s.setAttribute('data-current', 'datahub');
  s.setAttribute('data-app', app);
  document.head.appendChild(s);
})();
