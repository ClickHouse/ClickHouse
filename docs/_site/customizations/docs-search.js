(function () {
  'use strict';

  if (customElements.get('ch-docs-search')) return;
  const entry = '#search-bar-entry, #search-bar-entry-mobile, #home-search-entry';
  // Match the search API's origin allowlist for the experiment.
  if (location.origin !== 'https://clickhouse.com' &&
      location.origin !== 'https://private-7c7dfe99-docs-stream-search.mintlify.site') {
    customElements.define('ch-docs-search', class extends HTMLElement {
      connectedCallback() {
        const button = document.createElement('button');
        button.type = 'button';
        button.textContent = this.getAttribute('placeholder');
        this.replaceChildren(button);
      }
    });
    document.addEventListener('click', event => {
      if (event.target.closest('#home-search-entry, ch-docs-search')) document.querySelector('#search-bar-entry')?.click();
    });
    return;
  }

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
  const theater = 'https://presentations.clickhouse.com/';
  let retryAt = 0;
  const preconnect = document.createElement('link');
  preconnect.rel = 'preconnect';
  preconnect.href = new URL(api).origin;
  preconnect.crossOrigin = 'anonymous';
  const locale = /^\/(?:docs\/)?(ar|es|fr|ja|ko|pt-BR|ru|zh)(?:\/|$)/;
  const fullPage = /^\/(?:docs\/)?search\/?$/.test(location.pathname.replace(locale, '/'));

  function element(tag, text, className) {
    const node = document.createElement(tag);
    if (text) node.textContent = text;
    if (className) node.className = className;
    return node;
  }

  // Excerpts can start or end in the middle of Markdown. Keep labels, inline
  // code and emphasis, without creating nested links or parsing untrusted HTML.
  function excerpt(text, query) {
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
    return `${name} (${part || path.slice(1)})`;
  }

  function mount(panel, section = '') {
    const modal = panel === dialog;
    panel.classList.add('ch-search', 'not-prose');
    panel.innerHTML = `
      <div class="ch-search-bar">
        <svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
          <circle cx="10.5" cy="10.5" r="7.5"/><path d="m16 16 5 5" stroke-linecap="round"/>
        </svg>
        <input type="search" placeholder="Search ClickHouse docs…" aria-label="Search ClickHouse docs"
               maxlength="240" autocomplete="off" spellcheck="false">
        ${modal ? '<button type="button" aria-label="Close search">Esc</button>' : '<span role="status"></span>'}
      </div>
      <div class="ch-search-body"></div>
      ${modal ? `<div class="ch-search-footer">
        <a href="https://clickhouse.com/docs/search">Open full search ↗</a>
        <span role="status"></span>
        <span class="ch-search-keys"><kbd>↑</kbd> <kbd>↓</kbd> Navigate &nbsp; <kbd>↵</kbd> Open</span>
      </div>
      <button type="button" class="ch-search-legacy">This is the new search. <span>Check out our shiny old, non-working, and poor quality search.</span></button>` : ''}`;
    const input = panel.querySelector('input');
    const body = panel.querySelector('.ch-search-body');
    const status = panel.querySelector('[role=status]');
    const fullSearch = panel.querySelector('.ch-search-footer a');
    let active, timer, pending;
    let mouseMoved = false;
    let nextSearch = 0;

    // Mintlify can navigate in place, leaving the dialog over the destination.
    function closeOnNavigation(event) {
      if (modal && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) dialog.close();
    }
    fullSearch?.addEventListener('click', closeOnNavigation);

    function resultLink(id, url) {
      const link = element('a');
      link.href = url.startsWith(theater) ? url : 'https://clickhouse.com' + url;
      function feedback() {
        fetch(api + '/click', {
          method: 'POST', keepalive: true, headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ id, url }),
        }).catch(error => console.warn('Search feedback failed:', error));
      }
      link.addEventListener('click', feedback);
      link.addEventListener('click', closeOnNavigation);
      link.addEventListener('auxclick', event => { if (event.button === 1) feedback(); });
      return link;
    }

    function render({ id, results, answer, done, errors }) {
      pending = null;
      const content = document.createDocumentFragment();
      const query = input.value.trim().toLowerCase();
      if (answer?.text) {
        const card = element('section', '', 'ch-search-answer');
        const label = element('strong', 'Quick answer');
        card.append(label, excerpt(answer.text, query));
        for (const row of answer.sources) {
          const source = resultLink(id, row.url);
          source.textContent = title(row);
          card.append(source);
        }
        content.append(card);
      }
      for (const row of results) {
        const link = resultLink(id, row.url);
        link.className = 'ch-search-result';
        const parts = row.url.split('#')[0].replace(locale, '/docs/').split('/').slice(2);
        const heading = element('strong', resultTitle(row, results));
        const trail = row.url.startsWith('/docs/')
          ? parts.slice(0, -1).map(part => part.replaceAll('-', ' ')).join(' / ')
          : row.url.startsWith(theater) ? 'ClickHouse Theater'
          : row.url.includes('/blog/') ? 'ClickHouse Blog' : 'ClickHouse website';
        link.append(element('small', trail || parts[0]), heading, excerpt(row.snippet, query));
        content.append(link);
      }
      if (done && !content.childNodes.length) {
        content.append(element('p', errors.length ? 'Search unavailable. Press Enter to retry.' : 'No results. Try a different term.', 'ch-search-note'));
      }
      body.replaceChildren(content);
    }

    function cancel() {
      clearTimeout(timer);
      active?.abort();
      active = pending = null;
      status.textContent = '';
    }

    function inScope(row) {
      if (typeof row?.url !== 'string') return false;
      if (row.url.startsWith(theater)) return !section;
      if (!/^\/(?![\\/])/.test(row.url)) return false;
      if (!section) return true;
      if (!row.url.startsWith('/docs/')) return false;
      const path = row.url.split('#')[0].replace(locale, '/docs/').slice('/docs'.length);
      return path === section || path.startsWith(section + '/');
    }

    function receive(update) {
      // Source indices refer to the original snapshot, before section filtering.
      if (update.answer) {
        const sources = update.answer.sources.map(i => update.results[i]);
        update.answer = sources.length && sources.every(inScope) ? { text: update.answer.text, sources } : null;
      }
      update.results = update.results.filter(inScope);
      const count = update.results.length;
      status.textContent = update.done ? `${count} result${count === 1 ? '' : 's'}` : 'Searching…';
      // Keep only the latest snapshot while the reader is pointing at a link.
      pending = update;
      release();
    }

    async function search(q, lang, retry = true) {
      if (retryAt > performance.now()) {
        status.textContent = 'Waiting to retry…';
        timer = setTimeout(() => search(q, lang, retry), retryAt - performance.now());
        return;
      }
      nextSearch = performance.now() + 250;
      status.textContent = 'Searching…';
      const controller = new AbortController();
      active = controller;
      const { signal } = controller;
      // A result can appear under a cursor parked before this search.
      mouseMoved = false;
      document.addEventListener('pointermove', event => {
        if (event.pointerType === 'mouse' && !event.buttons && (event.movementX || event.movementY))
          mouseMoved = true;
      }, { signal });
      try {
        // `EventSource` hides the HTTP status and `Retry-After` header.
        const response = await fetch(`${api}/search?${new URLSearchParams({ q, lang })}`, { signal });
        if (signal.aborted) return;
        if (response.status === 429) {
          const seconds = Number(response.headers.get('Retry-After')) || 1;
          retryAt = Math.max(retryAt, performance.now() + seconds * 1000);
          if (retry) {
            status.textContent = 'Waiting to retry…';
            timer = setTimeout(() => search(q, lang, false), seconds * 1000);
          } else {
            status.textContent = 'Too many searches';
            body.replaceChildren(element('p', 'Please wait a moment and press Enter to retry.', 'ch-search-note'));
          }
          return;
        }
        if (!response.ok) throw new Error(`Search returned HTTP ${response.status}`);
        // The API sends one JSON data line per SSE event. Chunks can split
        // UTF-8 characters and lines, or contain several snapshots at once.
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let buffer = '';
        while (!signal.aborted) {
          const { value, done } = await reader.read();
          if (signal.aborted) return;
          if (done) throw new Error('Incomplete search stream');
          const lines = (buffer + value).split('\n');
          buffer = lines.pop();
          for (const line of lines) {
            if (!line.startsWith('data:')) continue;
            const update = JSON.parse(line.slice(5));
            receive(update);
            if (update.done) return;
          }
        }
      } catch (error) {
        if (signal.aborted) return;
        console.warn('Search interrupted:', error);
        status.textContent = 'Search interrupted';
        if (!body.querySelector('a')) {
          body.replaceChildren(element('p', 'Search unavailable. Press Enter to retry.', 'ch-search-note'));
        }
      } finally {
        controller.abort();
        if (active === controller) active = null;
      }
    }

    function edit(delay = 100) {
      cancel();
      body.replaceChildren();
      body.scrollTop = 0;
      const q = input.value.trim();
      const lang = location.pathname.match(locale)?.[1] || 'en';
      if (modal) {
        const prefix = location.origin === 'https://clickhouse.com' ? '/docs' : '';
        fullSearch.href = prefix + (lang === 'en' ? '' : '/' + lang) + '/search';
        fullSearch.search = q ? new URLSearchParams({ term: q }) : '';
      }
      if (!q) {
        if (!modal) return;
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
      timer = setTimeout(() => search(q, lang), Math.max(delay, nextSearch - performance.now()));
    }

    input.addEventListener('input', event => event.isComposing ? cancel() : edit());
    input.addEventListener('compositionend', () => edit());
    function release() {
      if (!pending || body.querySelector('a:focus')) return;
      if (mouseMoved && body.querySelector('a:hover')) return;
      render(pending);
    }
    body.addEventListener('pointermove', release);
    body.addEventListener('pointerleave', release);
    panel.addEventListener('focusin', release);
    // Focus can leave the panel with Tab while a final snapshot waits; moves
    // between results keep it waiting. The focused link no longer matches
    // `:focus` during `focusout`.
    panel.addEventListener('focusout', event => {
      if (!panel.contains(event.relatedTarget)) release();
    });
    panel.addEventListener('keydown', event => {
      if (event.isComposing) return;
      if (modal && event.key === 'Escape') {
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

    return { input, edit, cancel };
  }

  const dialog = document.createElement('dialog');
  dialog.id = 'ch-search';
  dialog.setAttribute('aria-label', 'Search ClickHouse documentation');
  const { input, edit, cancel } = mount(dialog);
  document.body.append(dialog);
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

  // Mintlify can mount inline searches before this script runs and remount
  // them on navigation or a theme change. Each owns its stream and timer.
  customElements.define('ch-docs-search', class extends HTMLElement {
    connectedCallback() {
      const section = this.getAttribute('section');
      const panel = document.createElement('div');
      const { input, edit, cancel } = mount(panel, section);
      this.replaceChildren(panel);
      this.cancel = cancel;
      input.placeholder = this.getAttribute('placeholder');
      input.setAttribute('aria-label', input.placeholder);
      input.onfocus = () => document.head.append(preconnect);
      const params = new URLSearchParams(location.search);
      const term = params.get('term') || params.get('q');
      if (term && !section) {
        input.value = term.slice(0, input.maxLength);
        edit(0);
      }
    }
    disconnectedCallback() {
      this.cancel();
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
  if (initial && !fullPage) open(initial);
})();
