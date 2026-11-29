/* Arcium hub repos: the same file in the Data, Broker and Seed hubs (<body data-hub="data|broker|seed">).
   Repos live in the Arcium app (app.arciumsignals.com /api/hubs/...); this page calls it with the
   Arcium session, which the hubs share with the app. Pages are hash routes, so the hub server
   only serves static files:
     #/                     public repos and yours, search, new repo
     #/new                  new repo
     #/r/<owner>/<name>     a repo: code, history, upload a version, settings
   Everything people wrote is put on the page as text (textContent), never as HTML. */
(function () {
  'use strict';
  var HUB = document.body.dataset.hub;
  var LOCAL = /^(localhost|127\.0\.0\.1)$/.test(location.hostname);
  var API = LOCAL ? 'http://localhost:3005' : 'https://app.arciumsignals.com';
  var ENTRY = { data: 'source_api.py', broker: 'broker_api.py', seed: 'your seed package folder' }[HUB];
  var root = document.getElementById('app');
  var me = null;

  // ── helpers ──
  function h(tag, attrs) {
    var el = document.createElement(tag);
    for (var k in attrs || {}) {
      var v = attrs[k];
      if (v == null || v === false) continue;
      if (k === 'text') el.textContent = v;
      else if (k === 'class') el.className = v;
      else if (k.slice(0, 2) === 'on') el.addEventListener(k.slice(2), v);
      else el.setAttribute(k, v === true ? '' : v);
    }
    for (var i = 2; i < arguments.length; i++) add(el, arguments[i]);
    return el;
  }
  function add(el, c) {
    if (c == null || c === false) return;
    if (Array.isArray(c)) { c.forEach(function (x) { add(el, x); }); return; }
    el.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
  }
  function api(method, path, body) {
    var opts = { method: method, credentials: 'include', headers: {} };
    if (body instanceof FormData) opts.body = body;
    else if (body) { opts.body = JSON.stringify(body); opts.headers['Content-Type'] = 'application/json'; }
    return fetch(API + '/api/hubs' + path, opts).then(function (r) {
      return r.json().catch(function () { return {}; }).then(function (j) {
        if (!r.ok) throw new Error(j.error || ('Request failed (' + r.status + ')'));
        return j;
      });
    });
  }
  var enc = encodeURIComponent;
  function repoPath(owner, name) { return '/' + HUB + '/repos/' + enc(owner) + '/' + enc(name); }
  function signInUrl() { return API + '/?next=' + enc(location.href); }
  function size(n) { return n < 1024 ? n + ' B' : n < 1048576 ? (n / 1024).toFixed(1) + ' KB' : (n / 1048576).toFixed(1) + ' MB'; }
  function when(t) { return t ? new Date(t).toLocaleString() : ''; }
  function badge(text, cls) { return h('span', { class: 'tag ' + (cls || ''), text: text }); }
  function visBadges(r) {
    return [badge(r.visibility === 'public' ? 'Public' : 'Private', r.visibility === 'public' ? 'on' : ''),
            r.visibility === 'public' && !r.code_visible ? badge('Code hidden') : null,
            r.pending ? badge('Waiting for review', 'running') : null];
  }
  function show() { root.replaceChildren.apply(root, arguments); window.scrollTo(0, 0); }
  function status(el, text, ok) { el.textContent = text; el.className = 'status ' + (ok ? 'ok' : 'bad'); }

  function renderAccount() {
    var box = document.getElementById('account');
    if (!box) return;
    box.replaceChildren(me
      ? h('span', { class: 'who' }, 'Signed in as ', h('strong', { text: me.username }))
      : h('a', { class: 'btn', href: signInUrl(), text: 'Sign in' }));
  }

  // ── #/ ──
  function home() {
    var list = h('div', { class: 'repo-list' }, h('p', { class: 'empty', text: 'Loading…' }));
    var search = h('input', { type: 'search', placeholder: 'Search repos', 'aria-label': 'Search repos' });
    var t;
    search.addEventListener('input', function () { clearTimeout(t); t = setTimeout(load, 250); });
    function load() {
      api('GET', '/' + HUB + '/repos?q=' + enc(search.value.trim())).then(function (j) {
        var mine = j.repos.filter(function (r) { return me && r.owner_username === me.username; });
        var pub = j.repos.filter(function (r) { return !me || r.owner_username !== me.username; });
        list.replaceChildren(
          me ? section('Your repos', mine, 'You have no repos here yet.') : null,
          section('Public repos', pub, 'No public repos yet.'));
      }).catch(function (e) { list.replaceChildren(h('p', { class: 'empty', text: e.message })); });
    }
    function section(title, repos, empty) {
      return h('section', { class: 'repo-section' }, h('h2', { text: title }),
        repos.length ? h('ul', { class: 'repos' }, repos.map(function (r) {
          return h('li', { class: 'repo-card' },
            h('a', { class: 'repo-name', href: '#/r/' + enc(r.owner_username) + '/' + enc(r.name) },
              h('span', { class: 'owner', text: r.owner_username + ' / ' }), r.name),
            h('p', { class: 'desc', text: r.description || 'No description.' }),
            h('div', { class: 'line' }, visBadges({ visibility: r.visibility, code_visible: r.code_visible, pending: r.pending && me && r.owner_username === me.username }),
              h('span', { class: 'count', text: r.latest_version ? 'v' + r.latest_version + ' · updated ' + when(r.updated_at) : 'No versions yet' })));
        })) : h('p', { class: 'empty', text: empty }));
    }
    show(h('div', { class: 'toolbar row' }, search,
           me ? h('a', { class: 'btn primary', href: '#/new', text: 'New repo' }) : h('a', { class: 'btn', href: signInUrl(), text: 'Sign in to add a repo' })),
         list);
    load();
  }

  // ── #/new ──
  function newRepo() {
    if (!me) { location.href = signInUrl(); return; }
    var name = h('input', { type: 'text', id: 'rname', required: true, maxlength: 64, autocomplete: 'off', placeholder: 'my-module' });
    var desc = h('textarea', { id: 'rdesc', maxlength: 500, placeholder: 'What it does, in a sentence or two.' });
    var st = h('div', { class: 'status' });
    show(h('form', { class: 'card form', onsubmit: function (e) {
      e.preventDefault();
      api('POST', '/' + HUB + '/repos', { name: name.value, description: desc.value }).then(function (j) {
        location.hash = '#/r/' + enc(j.repo.owner_username) + '/' + enc(j.repo.name) + '/upload';
      }).catch(function (e) { status(st, e.message, false); });
    } },
      h('h1', { text: 'New repo' }),
      h('p', { class: 'sub', text: 'Repos start private. Make one public in its settings; the admin reviews it before anyone else can see it.' }),
      h('label', { for: 'rname', text: 'Name' }), name,
      h('p', { class: 'hint', text: 'Lowercase letters, digits, dots, dashes and underscores.' }),
      h('label', { for: 'rdesc', text: 'Description' }), desc,
      h('div', { class: 'row' }, h('a', { class: 'btn', href: '#/', text: 'Cancel' }), h('button', { class: 'btn primary', type: 'submit', text: 'Create repo' })),
      st));
    name.focus();
  }

  // ── #/r/<owner>/<name>[/tab] ──
  function repo(owner, name, tab) {
    show(h('p', { class: 'empty', text: 'Loading…' }));
    api('GET', repoPath(owner, name)).then(function (j) {
      var r = j.repo, versions = j.versions, latest = versions[0];
      var tabs = [['code', 'Code'], ['history', 'History (' + versions.length + ')']];
      if (j.manage) tabs.push(['upload', 'Upload a version'], ['settings', 'Settings']);
      if (!tabs.some(function (t) { return t[0] === tab; })) tab = 'code';
      var base = '#/r/' + enc(owner) + '/' + enc(name);
      var pending = versions.some(function (v) { return v.review === 'pending'; });
      var body = h('div', { class: 'tab-body' });
      show(
        h('div', { class: 'repo-head' },
          h('h1', {}, h('a', { href: '#/', class: 'owner', text: r.owner_username }), ' / ', h('span', { text: r.name })),
          h('p', { class: 'desc', text: r.description || 'No description.' }),
          h('div', { class: 'line' }, visBadges({ visibility: r.visibility, code_visible: r.code_visible, pending: pending && j.manage }),
            latest ? h('span', { class: 'count', text: 'Latest v' + latest.number + ' · ' + when(latest.created_at) }) : null)),
        h('nav', { class: 'tabs', 'aria-label': 'Repo' }, tabs.map(function (t) {
          return h('a', { href: base + '/' + t[0], class: 'tab', 'aria-current': t[0] === tab ? 'page' : null, text: t[1] });
        })),
        body);
      ({ code: codeTab, history: historyTab, upload: uploadTab, settings: settingsTab })[tab](body, r, versions, j.manage, base);
    }).catch(function (e) {
      show(h('div', { class: 'card' }, h('h1', { text: 'Repo not found' }),
        h('p', { class: 'sub', text: e.message + (me ? '' : ' If it is yours, sign in first.') }),
        h('div', { class: 'row' }, h('a', { class: 'btn', href: '#/', text: 'All repos' }), me ? null : h('a', { class: 'btn primary', href: signInUrl(), text: 'Sign in' }))));
    });
  }

  function codeTab(body, r, versions, manage, base) {
    if (!versions.length) {
      body.replaceChildren(h('p', { class: 'empty', text: manage ? 'No versions yet. Upload the files of your module to make version 1.' : 'No versions yet.' }),
        manage ? h('p', { class: 'center' }, h('a', { class: 'btn primary', href: base + '/upload', text: 'Upload files' })) : null);
      return;
    }
    var pick = h('select', { 'aria-label': 'Version' }, versions.map(function (v) {
      return h('option', { value: v.number, text: 'v' + v.number + ' — ' + v.message + (v.review === 'pending' ? ' (waiting for review)' : v.review === 'rejected' ? ' (not approved)' : '') });
    }));
    var files = h('ul', { class: 'files' });
    var viewer = h('div', { class: 'viewer' });
    var checks = h('ul', { class: 'checks' });
    function load() {
      var n = pick.value;
      api('GET', repoPath(r.owner_username, r.name) + '/versions/' + n).then(function (j) {
        checks.replaceChildren.apply(checks, j.checks.map(function (c) { return h('li', { class: c.ok ? 'ok' : 'warn', text: (c.ok ? '✓ ' : '! ') + c.text }); }));
        files.replaceChildren.apply(files, j.files.map(function (f) {
          return h('li', {}, h('button', { type: 'button', class: 'file' + (f.readable ? '' : ' locked'), disabled: !f.readable,
            title: f.readable ? null : 'This repo keeps its code private', onclick: function () { open(n, f.path, this); } },
            h('span', { class: 'path', text: f.path }), h('span', { class: 'size', text: size(f.size) })));
        }));
        var readme = j.files.filter(function (f) { return /^readme(\.md|\.txt)?$/i.test(f.path); })[0];
        var first = readme || j.files.filter(function (f) { return f.readable; })[0];
        if (first) open(n, first.path, files.querySelector('.file:not(.locked)'));
        else viewer.replaceChildren(h('p', { class: 'empty', text: 'The code of this repo is private.' }));
      }).catch(function (e) { viewer.replaceChildren(h('p', { class: 'empty', text: e.message })); });
    }
    function open(n, path, btn) {
      files.querySelectorAll('.file.on').forEach(function (b) { b.classList.remove('on'); });
      [].forEach.call(files.querySelectorAll('.file'), function (b) { if (b.querySelector('.path').textContent === path) b.classList.add('on'); });
      viewer.replaceChildren(h('p', { class: 'empty', text: 'Loading…' }));
      api('GET', repoPath(r.owner_username, r.name) + '/versions/' + n + '?path=' + enc(path)).then(function (j) {
        viewer.replaceChildren(h('div', { class: 'viewer-head' }, h('code', { text: j.path }), h('span', { class: 'size', text: size(j.size) })),
          j.text == null ? h('p', { class: 'empty', text: 'Binary file, not shown.' })
            : h('pre', { class: 'code' }, j.text.split('\n').map(function (line, i) {
                return h('span', { class: 'ln' }, h('span', { class: 'no', text: String(i + 1), 'aria-hidden': 'true' }), line + '\n');
              })));
      }).catch(function (e) { viewer.replaceChildren(h('p', { class: 'empty', text: e.message })); });
    }
    pick.addEventListener('change', load);
    body.replaceChildren(h('div', { class: 'row code-bar' }, pick, manage ? checks : null), h('div', { class: 'code-grid' }, files, viewer));
    load();
  }

  function historyTab(body, r, versions) {
    body.replaceChildren(versions.length ? h('ol', { class: 'history' }, versions.map(function (v) {
      var review = { pending: ['Waiting for review', 'running'], approved: ['Approved', 'on'], rejected: ['Not approved', 'failed'] }[v.review];
      return h('li', { class: 'tip' },
        h('div', { class: 'line' }, h('strong', { text: 'v' + v.number }), h('span', { text: v.message }), review ? badge(review[0], review[1]) : null),
        h('div', { class: 'count', text: v.file_count + ' files · ' + size(v.total_bytes) + ' · ' + v.author + ' · ' + when(v.created_at) }),
        v.review_note ? h('div', { class: 'note', text: 'Review note: ' + v.review_note }) : null);
    })) : h('p', { class: 'empty', text: 'No versions yet.' }));
  }

  function uploadTab(body, r, versions, manage, base) {
    var picked = [];
    var filesIn = h('input', { type: 'file', multiple: true, id: 'upfiles' });
    var dirIn = h('input', { type: 'file', multiple: true, webkitdirectory: true, id: 'updir' });
    var msg = h('input', { type: 'text', id: 'upmsg', maxlength: 500, placeholder: 'What changed' });
    var list = h('p', { class: 'count', text: 'Nothing chosen yet.' });
    var st = h('div', { class: 'status' });
    var go = h('button', { class: 'btn primary', type: 'submit', disabled: true, text: 'Upload version ' + ((versions[0] ? versions[0].number : 0) + 1) });
    function chose(e) {
      picked = [].slice.call(e.target.files);
      var total = picked.reduce(function (n, f) { return n + f.size; }, 0);
      list.textContent = picked.length + ' file(s), ' + size(total);
      go.disabled = !picked.length;
    }
    filesIn.addEventListener('change', chose);
    dirIn.addEventListener('change', chose);
    body.replaceChildren(h('form', { class: 'card form', onsubmit: function (e) {
      e.preventDefault();
      var fd = new FormData();
      fd.append('message', msg.value);
      picked.forEach(function (f) { fd.append('files', f, f.webkitRelativePath || f.name); });
      go.disabled = true; status(st, 'Uploading…', true);
      api('POST', repoPath(r.owner_username, r.name) + '/versions', fd).then(function (j) {
        status(st, 'Version ' + j.number + ' saved.' + (j.review === 'pending' ? ' It goes public once the admin approves it.' : ''), true);
        setTimeout(function () { location.hash = base + '/code'; }, 900);
      }).catch(function (e) { go.disabled = false; status(st, e.message, false); });
    } },
      h('p', { class: 'sub', text: 'Each upload is a new version with the full set of files; earlier versions stay as they were. Expected here: ' + ENTRY + '. Keys, tokens and .env files are refused, and caches (__pycache__, .git, node_modules) are skipped.' }),
      h('div', { class: 'pickers' },
        h('label', { class: 'btn', for: 'updir', text: 'Choose a folder' }), dirIn,
        h('label', { class: 'btn', for: 'upfiles', text: 'Choose files' }), filesIn),
      list,
      h('label', { for: 'upmsg', text: 'Message' }), msg,
      h('div', { class: 'row' }, h('span'), go), st));
  }

  function settingsTab(body, r, versions, manage, base) {
    var desc = h('textarea', { id: 'sdesc', maxlength: 500 }); desc.value = r.description;
    var pub = h('input', { type: 'checkbox', id: 'spub', checked: r.visibility === 'public' });
    var code = h('input', { type: 'checkbox', id: 'scode', checked: r.code_visible });
    var st = h('div', { class: 'status' });
    body.replaceChildren(h('form', { class: 'card form', onsubmit: function (e) {
      e.preventDefault();
      api('PATCH', repoPath(r.owner_username, r.name), { description: desc.value, visibility: pub.checked ? 'public' : 'private', code_visible: code.checked })
        .then(function () { status(st, pub.checked && r.visibility !== 'public' ? 'Saved. The newest version is waiting for the admin’s review.' : 'Saved.', true); })
        .catch(function (e) { status(st, e.message, false); });
    } },
      h('label', { for: 'sdesc', text: 'Description' }), desc,
      h('label', { class: 'check' }, pub, 'Public: listed for everyone once the admin approves a version'),
      h('label', { class: 'check' }, code, 'Show the code publicly (otherwise only the file list, README and docs)'),
      h('div', { class: 'row' }, h('span'), h('button', { class: 'btn primary', type: 'submit', text: 'Save settings' })), st),
      h('div', { class: 'card danger-zone' }, h('h2', { text: 'Delete this repo' }),
        h('p', { class: 'sub', text: 'Deletes every version. This cannot be undone.' }),
        h('button', { class: 'btn danger', type: 'button', text: 'Delete repo', onclick: function () {
          if (prompt('Type the repo name to delete it:') !== r.name) return;
          api('DELETE', repoPath(r.owner_username, r.name)).then(function () { location.hash = '#/'; })
            .catch(function (e) { alert(e.message); });
        } })));
  }

  // ── router ──
  function route() {
    var parts = location.hash.replace(/^#\/?/, '').split('/').map(function (p) {
      try { return decodeURIComponent(p); } catch (e) { return ''; }
    });
    var hero = document.querySelector('.hero');
    if (hero) hero.hidden = parts[0] === 'new' || parts[0] === 'r';
    if (parts[0] === 'new') return newRepo();
    if (parts[0] === 'r' && parts[1] && parts[2]) return repo(parts[1], parts[2], parts[3]);
    home();
  }
  window.addEventListener('hashchange', route);
  api('GET', '/me').then(function (j) { me = j.user; }).catch(function () {}).then(function () { renderAccount(); route(); });
})();
