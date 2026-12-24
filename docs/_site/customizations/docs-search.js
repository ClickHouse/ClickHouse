(function () {
  'use strict';

  const entry = '#search-bar-entry, #search-bar-entry-mobile, #home-search-entry';
  // Match the search API's origin allowlist for the experiment.
  if (location.origin !== 'https://clickhouse.com' &&
      location.origin !== 'https://private-7c7dfe99-docs-stream-search.mintlify.site') {
    document.addEventListener('click', event => {
      if (event.target.closest('#home-search-entry')) document.querySelector('#search-bar-entry')?.click();
    });
    return;
  }
  if (document.getElementById('ch-search')) return;

  // Mintlify opens its own dialog before this script runs for `?search=`. Load the
  // equivalent `?q=` URL so the two dialogs don't compete for focus.
  const url = new URL(location.href);
  const initial = url.searchParams.get('q') || url.searchParams.get('search');
  if (url.searchParams.has('search')) {
    url.searchParams.delete('search');
    if (initial) url.searchParams.set('q', initial);
    location.replace(url);
    return;
  }

  const api = 'https://docsearch.clickhouse.com/v1';
  const preconnect = document.createElement('link');
  preconnect.rel = 'preconnect';
  preconnect.href = new URL(api).origin;
  preconnect.crossOrigin = 'anonymous';
  const locale = /^\/(?:docs\/)?(ar|es|fr|ja|ko|pt-BR|ru|zh)(?:\/|$)/;
  const dialog = document.createElement('dialog');
  dialog.id = 'ch-search';
  dialog.setAttribute('aria-label', 'Search ClickHouse documentation');
  dialog.innerHTML = `
    <div class="ch-search-bar">
      <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
        <circle cx="10.5" cy="10.5" r="7.5"/><path d="m16 16 5 5" stroke-linecap="round"/>
      </svg>
      <input type="search" placeholder="Search ClickHouse docs…" aria-label="Search ClickHouse docs"
             maxlength="240" autocomplete="off" spellcheck="false" autofocus>
      <button type="button" aria-label="Close search">Esc</button>
    </div>
    <div class="ch-search-body"></div>
    <div class="ch-search-footer">
      <a href="https://clickhouse.com/docs/search">Search all resources ↗</a>
      <span role="status"></span>
      <span class="ch-search-keys"><kbd>↑</kbd> <kbd>↓</kbd> Navigate &nbsp; <kbd>↵</kbd> Open</span>
    </div>`;
  document.body.append(dialog);
  const input = dialog.querySelector('input');
  const body = dialog.querySelector('.ch-search-body');
  const status = dialog.querySelector('[role=status]');
  const resources = dialog.querySelector('a');
  let active, timer, pending;

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  // Excerpts can start or end in the middle of Markdown. Keep labels, inline
  // code and emphasis, without creating nested links or parsing untrusted HTML.
  function excerpt(text) {
    const node = element('p');
    text = text.replace(/!?\[([^\]]*)\]\([^)]*(?:\)|$)/g, '$1')
      .replace(/```(?:\w*\n)?|^#{1,6}\s+/g, '');
    if (/\|\s+\||\|\s*:?-{3}|-{3}:?\s*\|/.test(text)) {
      text = text.replace(/(?:\s*\|\s*:?-{3,}:?)+\s*\|?/g, ' ')
        .replace(/\s*\|(?:\s*\|)*\s*/g, ' · ').replace(/^\s*· | ·\s*$/g, '');
    }
    let start = 0;
    for (const match of text.matchAll(/`([^`]+)`|\*\*([^*]+)\*\*/g)) {
      node.append(text.slice(start, match.index), element(match[1] ? 'code' : 'strong', match[1] || match[2]));
      start = match.index + match[0].length;
    }
    node.append(text.slice(start));
    const query = input.value.trim().toLowerCase();
    for (const child of node.childNodes) {
      if (child.nodeType !== Node.TEXT_NODE) continue;
      const at = child.data.toLowerCase().indexOf(query);
      if (at < 0) continue;
      const end = at + query.length;
      child.replaceWith(child.data.slice(0, at), element('mark', child.data.slice(at, end)), child.data.slice(end));
      break;
    }
    return node;
  }

  function resultLink(id, url) {
    const link = element('a');
    link.href = 'https://clickhouse.com' + url;
    function feedback() {
      fetch(api + '/click', {
        method: 'POST', keepalive: true, headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ id, url }),
      }).catch(error => console.warn('Search feedback failed:', error));
    }
    link.addEventListener('click', event => {
      feedback();
      if (!event.metaKey && !event.ctrlKey && !event.shiftKey) dialog.close();
    });
    link.addEventListener('auxclick', event => { if (event.button === 1) feedback(); });
    return link;
  }

  function clean(text) {
    return text.trim().replace(/\s*\{#[^{}]+\}$|\s+#[\p{L}\p{N}_.:-]+$|\s+#+$/u, '');
  }

  function title(row) {
    const page = clean(row.title);
    const heading = clean(row.heading);
    return !heading || page.toLowerCase() === heading.toLowerCase() ? page : `${page} › ${heading}`;
  }

  // A shared heading may appear under several integrations or languages.
  function resultTitle(row, rows) {
    const name = title(row);
    const path = row.url.split('#')[0];
    const peers = rows.filter(other => title(other) === name)
      .map(other => other.url.split('#')[0]).filter(other => other !== path);
    if (!peers.length) return name;
    const part = path.split('/').reverse().find(segment =>
      peers.every(other => !other.split('/').includes(segment)));
    return `${name} (${part || path.slice('/docs/'.length)})`;
  }

  function render({ id, results, answer, done, errors }) {
    pending = null;
    const content = document.createDocumentFragment();
    const valid = row => row?.url?.startsWith('/docs/');
    if (answer?.text) {
      const card = element('section', '', 'ch-search-answer');
      const label = element('strong', 'Quick answer');
      card.append(label, excerpt(answer.text));
      for (const index of answer.sources) {
        const row = results[index];
        if (!valid(row)) continue;
        const source = resultLink(id, row.url);
        source.textContent = title(row);
        card.append(source);
      }
      content.append(card);
    }
    const rows = results.filter(valid);
    for (const row of rows) {
      const link = resultLink(id, row.url);
      link.className = 'ch-search-result';
      const path = row.url.split('#')[0].replace(locale, '/docs/').slice('/docs/'.length);
      const parts = path.split('/');
      const heading = element('strong', resultTitle(row, rows));
      const trail = parts.slice(0, -1).map(part => part.replaceAll('-', ' ')).join(' / ');
      link.append(element('small', trail || parts[0]), heading, excerpt(row.snippet));
      content.append(link);
    }
    if (done && !content.childNodes.length) {
      content.append(element('p', errors.length ? 'Search unavailable. Press Enter to retry.' : 'No results. Try a different term.', 'ch-search-note'));
    }
    body.replaceChildren(content);
  }

  function cancel() {
    clearTimeout(timer);
    active?.close();
    active = pending = null;
    status.textContent = '';
  }

  function search(q, lang) {
    const stream = new EventSource(`${api}/search?${new URLSearchParams({ q, lang })}`);
    active = stream;
    stream.onmessage = event => {
      if (active !== stream) return;
      const update = JSON.parse(event.data);
      if (update.done) {
        stream.close();
        active = null;
      }
      const count = update.results.length;
      status.textContent = update.done ? `${count} result${count === 1 ? '' : 's'}` : 'Searching…';
      // The stream sends full snapshots. Keep only the latest while the
      // reader is pointing at a link or navigating it with the keyboard.
      pending = update;
      release();
    };
    stream.onerror = () => {
      if (active !== stream) return;
      stream.close(); // Never reconnect a one-shot search.
      active = null;
      status.textContent = 'Search interrupted';
      if (!body.querySelector('a')) {
        body.replaceChildren(element('p', 'Search unavailable. Press Enter to retry.', 'ch-search-note'));
      }
    };
  }

  function edit(delay = 100) {
    cancel();
    body.replaceChildren();
    body.scrollTop = 0;
    const q = input.value.trim();
    const lang = location.pathname.match(locale)?.[1] || 'en';
    resources.search = q ? new URLSearchParams({ term: q }) : '';
    if (!q) {
      body.append(element('p', 'Try searching for', 'ch-search-note'));
      for (const example of ['MergeTree', 'How do I optimize my queries?', 'Query log', 'JSON functions']) {
        const button = element('button', example);
        button.onclick = () => {
          input.value = example;
          input.focus();
          edit(0);
        };
        body.append(button);
      }
      return;
    }
    status.textContent = 'Searching…';
    timer = setTimeout(() => search(q, lang), delay);
  }

  function open(q = '') {
    if (!dialog.open) {
      document.head.append(preconnect);
      input.value = q.slice(0, input.maxLength);
      dialog.showModal();
      edit(0);
    }
    input.focus();
    input.select();
  }

  // On mobile the software keyboard can cover the bottom of a fixed dialog.
  function fitKeyboard() {
    dialog.style.setProperty('--visible-height', `${window.visualViewport.height}px`);
  }
  if (window.visualViewport) {
    fitKeyboard();
    window.visualViewport.addEventListener('resize', fitKeyboard);
  }

  input.addEventListener('input', event => event.isComposing ? cancel() : edit());
  input.addEventListener('compositionend', () => edit());
  dialog.querySelector('button').onclick = () => dialog.close();
  dialog.addEventListener('close', () => {
    // The close event is queued and may arrive after the dialog reopened.
    if (!dialog.open) cancel();
  });
  // A selection dragged out of the input can produce a click on the dialog.
  let pressedBackdrop = false;
  dialog.addEventListener('pointerdown', event => {
    pressedBackdrop = event.target === dialog;
  });
  dialog.addEventListener('click', event => {
    if (pressedBackdrop && event.target === dialog) dialog.close();
  });
  function release() {
    if (pending && !body.querySelector('a:hover, a:focus')) render(pending);
  }
  body.addEventListener('pointermove', release);
  body.addEventListener('pointerleave', release);
  dialog.addEventListener('focusin', release);
  dialog.addEventListener('keydown', event => {
    if (event.isComposing) return;
    if (event.key === 'Escape') {
      event.preventDefault(); // A search input would clear the query first.
      dialog.close();
      return;
    }
    const links = [...body.querySelectorAll('.ch-search-result, button')];
    if (event.key === 'Enter' && event.target === input) {
      event.preventDefault();
      if (input.value.trim() && links.length) links[0].click();
      else if (!active) edit(0);
    }
    if (event.key === 'ArrowUp' || event.key === 'ArrowDown') {
      event.preventDefault();
      const index = links.indexOf(event.target);
      const next = event.key === 'ArrowDown' ? index + 1 : index === -1 ? links.length - 1 : index - 1;
      (links[next] || input).focus();
    }
  });

  // Mintlify replaces the navbar on client-side navigation. Capture before
  // its own search handlers and delegate to the current entry points.
  window.addEventListener('click', event => {
    if (!event.target.closest(entry)) return;
    event.preventDefault();
    event.stopImmediatePropagation();
    open();
  }, true);
  window.addEventListener('keydown', event => {
    if (!(event.ctrlKey || event.metaKey) || event.key.toLowerCase() !== 'k') return;
    event.preventDefault();
    event.stopImmediatePropagation();
    open();
  }, true);
  if (initial) open(initial);
})();
