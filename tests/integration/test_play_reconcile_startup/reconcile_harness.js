#!/usr/bin/env node
/// Executable regression harness for the `/play` startup reconciliation (`reconcileStartup`).
///
/// Runs the REAL script extracted from the served `play.html` inside a Node `vm` context with a
/// stubbed browser environment (DOM elements, `history`, `location`, `localStorage` and a small
/// functional in-memory IndexedDB fake). Each scenario seeds the fake IndexedDB with saved tabs,
/// executes the page script (which calls `reconcileStartup` at top level), waits for the trailing
/// debounced `persist` to write the reconciled workspace back, and then asserts both the live
/// `tabs` state and what was persisted.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine),
/// against the `/play` page served by a real ClickHouse server. Can also be run standalone
/// against a checkout for development: node reconcile_harness.js programs/server/play.html
///
/// Usage: node reconcile_harness.js <path-or-url-of-play.html>
/// Exit code 0 = all scenarios pass; 1 = failure (details on stdout).

'use strict';

const vm = require('vm');
const fs = require('fs');

/// ----- Fake DOM -----------------------------------------------------------------

function makeStyle() {
    return new Proxy({
        setProperty() {},
        removeProperty() {},
        getPropertyValue() { return ''; },
    }, {
        get(target, prop) {
            if (prop in target) return target[prop];
            return '';
        },
        set(target, prop, value) { target[prop] = value; return true; },
    });
}

function makeClassList() {
    const set = new Set();
    return {
        add(...cs) { for (const c of cs) set.add(c); },
        remove(...cs) { for (const c of cs) set.delete(c); },
        toggle(c, force) {
            const on = force === undefined ? !set.has(c) : !!force;
            if (on) set.add(c); else set.delete(c);
            return on;
        },
        contains(c) { return set.has(c); },
    };
}

function makeElement(tag) {
    const listeners = new Map();
    const attributes = new Map();
    const el = {
        tagName: String(tag || 'div').toUpperCase(),
        nodeType: 1,
        id: '',
        style: makeStyle(),
        classList: makeClassList(),
        dataset: {},
        children: [],
        childNodes: [],
        parentNode: null,
        parentElement: null,
        firstChild: null,
        lastChild: null,
        nextSibling: null,
        previousSibling: null,
        value: '',
        textContent: '',
        innerHTML: '',
        innerText: '',
        title: '',
        placeholder: '',
        className: '',
        name: '',
        type: '',
        href: '',
        hidden: false,
        disabled: false,
        checked: false,
        readOnly: false,
        contentEditable: 'inherit',
        spellcheck: true,
        tabIndex: 0,
        selectionStart: 0,
        selectionEnd: 0,
        selectionDirection: 'none',
        scrollTop: 0,
        scrollLeft: 0,
        scrollHeight: 0,
        scrollWidth: 0,
        clientHeight: 0,
        clientWidth: 0,
        offsetHeight: 0,
        offsetWidth: 0,
        offsetTop: 0,
        offsetLeft: 0,

        addEventListener(type, fn) {
            if (!listeners.has(type)) listeners.set(type, []);
            listeners.get(type).push(fn);
        },
        removeEventListener(type, fn) {
            const l = listeners.get(type);
            if (l) {
                const i = l.indexOf(fn);
                if (i !== -1) l.splice(i, 1);
            }
        },
        dispatchEvent(ev) {
            try {
                Object.defineProperty(ev, 'target', { value: el, configurable: true });
                Object.defineProperty(ev, 'currentTarget', { value: el, configurable: true });
            } catch (e) { /* already defined */ }
            for (const fn of (listeners.get(ev.type) || []).slice()) fn.call(el, ev);
            const handler = el['on' + ev.type];
            if (typeof handler === 'function') handler.call(el, ev);
            return true;
        },
        appendChild(c) {
            el.children.push(c);
            el.childNodes.push(c);
            c.parentNode = el;
            c.parentElement = el;
            el.firstChild = el.children[0];
            el.lastChild = c;
            return c;
        },
        removeChild(c) {
            el.children = el.children.filter(x => x !== c);
            el.childNodes = el.childNodes.filter(x => x !== c);
            el.firstChild = el.children[0] || null;
            el.lastChild = el.children[el.children.length - 1] || null;
            return c;
        },
        insertBefore(c, ref) {
            const i = el.children.indexOf(ref);
            if (i === -1) return el.appendChild(c);
            el.children.splice(i, 0, c);
            el.childNodes.splice(i, 0, c);
            c.parentNode = el;
            c.parentElement = el;
            el.firstChild = el.children[0];
            return c;
        },
        replaceChildren(...cs) {
            el.children = [...cs];
            el.childNodes = [...cs];
            for (const c of cs) { c.parentNode = el; c.parentElement = el; }
            el.firstChild = el.children[0] || null;
            el.lastChild = el.children[el.children.length - 1] || null;
        },
        remove() { if (el.parentNode) el.parentNode.removeChild(el); },
        setAttribute(k, v) { attributes.set(k, String(v)); if (k === 'id') el.id = String(v); },
        getAttribute(k) { return attributes.has(k) ? attributes.get(k) : null; },
        removeAttribute(k) { attributes.delete(k); },
        hasAttribute(k) { return attributes.has(k); },
        focus() {},
        blur() {},
        click() { el.dispatchEvent(new Event('click')); },
        select() {},
        setSelectionRange(a, b) { el.selectionStart = a; el.selectionEnd = b; },
        getBoundingClientRect() { return { top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0, x: 0, y: 0 }; },
        getClientRects() { return []; },
        querySelector() { return null; },
        querySelectorAll() { return []; },
        closest() { return null; },
        matches() { return false; },
        contains() { return false; },
        scrollIntoView() {},
        scrollTo() {},
        scroll() {},
        cloneNode() { return makeElement(el.tagName); },
        insertAdjacentElement() {},
        insertAdjacentHTML() {},
        insertAdjacentText() {},
        getContext() { return null; },
        /// Methods of the <query-result> / <query-progress> custom elements: with a stub DOM the
        /// custom-element upgrade never happens, so provide inert versions of everything the
        /// script calls on them. The seeded run-backed snapshot carries no `data`, so
        /// `restoreFromHistory` bails out before any real rendering.
        clear() {},
        update() { return true; },
        updateRaw() {},
        renderError() {},
        clearError() {},
        clearSelection() {},
        flushFragment() {},
        async renderChart() {},
        redrawChart() {},
        renderGraph() {},
        renderTotals() {},
        applyColumnColors() {},
        applyPinnedColumns() {},
        refreshColumnColor() {},
        refreshSortIndicators() {},
        refreshFilterIndicators() {},
        refreshCellControls() {},
        renderPagination() {},
        transposeIfNeeded() {},
        _changeTableLayout() {},
        finalizeFailedTable() {},
        /// Read by `postSingle` before a failed run drops its page (the offset the streamed rows
        /// were numbered from); the stub never paginates, so it is the unpaginated first page.
        _rowNumberOffset() { return 0; },
        start() {},
        finish() {},
        updateProgress() {},
        updateText() {},
        resetViewToggles() {},
        setViewState() {},
        showView() {},
        enableViews() {},
        finalizeMetrics() {},
        feedProfileEvents() {},
        adoptResourceState() {},
        renderResourcesFrom() {},
        appendLog() {},
        updateMetrics() {},
        attachShadow() { return makeElement('shadow-root'); },
        /// The Popover API (the download menu is a `popover`).
        showPopover() {},
        hidePopover() {},
        togglePopover() { return false; },
    };
    return el;
}

function makeDocument() {
    const byId = new Map();
    const doc = makeElement('#document');
    doc.nodeType = 9;
    doc.readyState = 'complete';
    doc.visibilityState = 'visible';
    doc.hidden = false;
    doc.cookie = '';
    doc.body = makeElement('body');
    doc.head = makeElement('head');
    doc.documentElement = makeElement('html');
    doc.activeElement = doc.body;
    doc.getElementById = (id) => {
        if (!byId.has(id)) {
            const el = makeElement('div');
            el.id = id;
            byId.set(id, el);
        }
        return byId.get(id);
    };
    doc.createElement = (tag) => makeElement(tag);
    doc.createElementNS = (ns, tag) => makeElement(tag);
    doc.createTextNode = (text) => {
        const el = makeElement('#text');
        el.nodeType = 3;
        el.textContent = String(text);
        return el;
    };
    doc.createDocumentFragment = () => makeElement('#document-fragment');
    doc.createRange = () => ({
        selectNodeContents() {},
        setStart() {},
        setEnd() {},
        collapse() {},
        cloneRange() { return this; },
        getBoundingClientRect() { return { top: 0, left: 0, right: 0, bottom: 0, width: 0, height: 0 }; },
        getClientRects() { return []; },
    });
    doc.execCommand = () => false;
    doc.queryCommandSupported = () => false;
    const bySelector = new Map();
    doc.querySelector = (sel) => {
        if (!bySelector.has(sel)) bySelector.set(sel, makeElement('div'));
        return bySelector.get(sel);
    };
    doc.querySelectorAll = () => [];
    doc.hasFocus = () => true;
    /// The favicon <link> carries a base64 SVG data URL that the script recolors at load.
    doc.querySelector('link[rel="icon"]').href =
        'data:image/svg+xml;base64,' + Buffer.from('<svg fill="#ff0"></svg>').toString('base64');
    return doc;
}

/// ----- Fake IndexedDB (only what `openDb`/`loadFromDb`/`persist` use) --------------------

function makeIndexedDB(seedTabs, seedMeta, openDelayMs) {
    const stores = new Map();
    stores.set('tabs', { keyPath: 'id', data: new Map((seedTabs || []).map(r => [r.id, structuredClone(r)])) });
    stores.set('meta', { keyPath: 'key', data: new Map(seedMeta ? [['state', structuredClone(seedMeta)]] : []) });
    /// `openFired` records that the load window has closed: the open callback below has run.
    const stats = { persistCount: 0, openFired: false };

    function makeStoreHandle(name) {
        const s = stores.get(name);
        return {
            getAll() { return { result: [...s.data.values()].map(v => structuredClone(v)) }; },
            get(key) {
                const v = s.data.get(key);
                return { result: v === undefined ? undefined : structuredClone(v) };
            },
            put(obj) {
                s.data.set(obj[s.keyPath], structuredClone(obj));
                /// `persist` writes the meta `state` record last; count completed workspace saves.
                if (name === 'meta' && obj.key === 'state') stats.persistCount++;
                return { result: obj[s.keyPath] };
            },
            clear() { s.data.clear(); return { result: undefined }; },
            delete(key) { s.data.delete(key); return { result: undefined }; },
        };
    }

    const indexedDB = {
        open(name, version) {
            const req = { onupgradeneeded: null, onsuccess: null, onerror: null, result: null };
            /// `openDelayMs` lets a scenario make `IndexedDB.open` slower than any auto-run that
            /// races startup reconciliation (see the stale-reload-run-race scenario).
            setTimeout(() => {
                stats.openFired = true;
                req.result = {
                    objectStoreNames: { contains: (n) => stores.has(n) },
                    createObjectStore(n, opts) {
                        if (!stores.has(n)) stores.set(n, { keyPath: opts.keyPath, data: new Map() });
                        return makeStoreHandle(n);
                    },
                    transaction(names, mode) {
                        const tx = { oncomplete: null, onerror: null, onabort: null };
                        tx.objectStore = (n) => makeStoreHandle(n);
                        setTimeout(() => { if (tx.oncomplete) tx.oncomplete(); }, 0);
                        return tx;
                    },
                    close() {},
                };
                if (req.onsuccess) req.onsuccess();
            }, openDelayMs || 0);
            return req;
        },
    };
    return { indexedDB, stores, stats };
}

/// ----- Other browser globals ------------------------------------------------------------

function makeStorage() {
    const map = new Map();
    return {
        getItem(k) { return map.has(k) ? map.get(k) : null; },
        setItem(k, v) { map.set(String(k), String(v)); },
        removeItem(k) { map.delete(k); },
        clear() { map.clear(); },
        key(i) { return [...map.keys()][i] ?? null; },
        get length() { return map.size; },
    };
}

function makeLocation(href) {
    const u = new URL(href);
    return {
        get href() { return u.href; },
        get origin() { return u.origin; },
        get protocol() { return u.protocol; },
        get host() { return u.host; },
        get hostname() { return u.hostname; },
        get port() { return u.port; },
        get pathname() { return u.pathname; },
        get search() { return u.search; },
        get hash() { return u.hash; },
        set hash(h) { u.hash = h; },
        toString() { return u.href; },
        assign() {},
        replace() {},
        reload() {},
        _apply(url) {
            const next = new URL(url, u.href);
            u.href = next.href;
        },
    };
}

function makeHistory(initialState, location) {
    return {
        state: initialState,
        length: 1,
        replaceState(state, title, url) {
            this.state = state;
            if (url !== undefined && url !== null) location._apply(String(url));
        },
        pushState(state, title, url) {
            this.state = state;
            this.length++;
            if (url !== undefined && url !== null) location._apply(String(url));
        },
        back() {},
        forward() {},
        go() {},
    };
}

/// ----- Context assembly -------------------------------------------------------------------

function makeContext({ href, historyState, seedTabs, seedMeta, openDelayMs, wasmInstantiateDelayMs, disableWasm, autofillDetection }) {
    const document = makeDocument();
    const location = makeLocation(href);
    const history = makeHistory(historyState, location);
    const { indexedDB, stores, stats } = makeIndexedDB(seedTabs, seedMeta, openDelayMs);

    const sandbox = {
        document,
        location,
        history,
        indexedDB,
        localStorage: makeStorage(),
        sessionStorage: makeStorage(),
        navigator: {
            clipboard: { writeText: async () => {}, readText: async () => '' },
            platform: 'Linux x86_64',
            language: 'en-US',
            userAgent: 'play-reconcile-harness',
        },
        /// Deterministic environment: no network. The only top-level fetch (the webterminal
        /// probe) checks `resp.ok`, and every other call site handles a non-ok response.
        fetch: async () => ({
            ok: false,
            status: 503,
            statusText: 'harness: network disabled',
            headers: { get: () => null },
            text: async () => '',
            json: async () => ({}),
        }),
        setTimeout, clearTimeout, setInterval, clearInterval,
        queueMicrotask,
        requestAnimationFrame: (fn) => setTimeout(fn, 0),
        cancelAnimationFrame: (t) => clearTimeout(t),
        requestIdleCallback: (fn) => setTimeout(fn, 0),
        cancelIdleCallback: (t) => clearTimeout(t),
        console,
        performance: { now: () => Date.now() },
        crypto: require('node:crypto').webcrypto,
        atob: (b64) => Buffer.from(b64, 'base64').toString('binary'),
        btoa: (bin) => Buffer.from(bin, 'binary').toString('base64'),
        TextEncoder, TextDecoder,
        URL, URLSearchParams, FormData,
        Event, CustomEvent,
        AbortController,
        structuredClone,
        HTMLElement: class HTMLElement {},
        customElements: { define() {}, get() { return undefined; }, whenDefined() { return Promise.resolve(); } },
        ResizeObserver: class ResizeObserver { observe() {} unobserve() {} disconnect() {} },
        MutationObserver: class MutationObserver { observe() {} disconnect() {} takeRecords() { return []; } },
        IntersectionObserver: class IntersectionObserver { observe() {} unobserve() {} disconnect() {} },
        matchMedia: () => ({ matches: false, media: '', addEventListener() {}, removeEventListener() {}, addListener() {}, removeListener() {} }),
        getComputedStyle: () => new Proxy({ getPropertyValue: () => '' }, { get(t, p) { return p in t ? t[p] : ''; } }),
        getSelection: () => ({ removeAllRanges() {}, addRange() {}, toString() { return ''; }, rangeCount: 0 }),
        alert() {}, confirm() { return false; }, prompt() { return null; },
        scrollTo() {}, scroll() {},
        innerHeight: 800, innerWidth: 1280, devicePixelRatio: 1,
        addEventListener() {}, removeEventListener() {},
        /// `wasmInstantiateDelayMs` keeps the WASM lexer "still loading" past startup settlement
        /// (`wasmAvailable()` only checks the shape, so the wrapper still counts as available):
        /// the window where a history write can race the first `WebAssembly.instantiate`.
        /// `disableWasm` removes `WebAssembly` outright (`wasmAvailable()` is false), so the
        /// lexer NEVER becomes available — the window where even the debounced persist and a
        /// later reload cannot rebuild the parameter snapshot.
        /// `autofillDetection` gives the page `CSS.supports` for `:autofill`, so `isAutofilled` asks
        /// the field (`matches`); without it no field is ever reported as autofilled.
        CSS: autofillDetection ? { supports: (condition) => condition === 'selector(:autofill)' } : undefined,
        WebAssembly: disableWasm
            ? undefined
            : wasmInstantiateDelayMs
                ? { instantiate: (...args) => new Promise((resolve, reject) =>
                      setTimeout(() => WebAssembly.instantiate(...args).then(resolve, reject),
                                 wasmInstantiateDelayMs)) }
                : WebAssembly,
    };
    sandbox.window = sandbox;
    sandbox.self = sandbox;
    sandbox.globalThis = sandbox;
    vm.createContext(sandbox);
    return { sandbox, stores, stats };
}

/// ----- Scenario driver ----------------------------------------------------------------------

function extractScript(html) {
    const blocks = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
    if (!blocks.length) throw new Error('no <script> block found in play.html');
    /// All of them, in order, as the browser runs them: the main script uses what the small one in
    /// the head sets up (the color theme).
    return blocks.join('\n;\n');
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function runScenario(js, config) {
    const { sandbox, stores, stats } = makeContext(config);
    vm.runInContext(js, sandbox, { filename: 'play.html.js' });
    /// A scenario may replace page functions or the network right after the synchronous bootstrap,
    /// before the asynchronous reconciliation reaches the deferred auto-run.
    if (config.afterBoot) config.afterBoot(sandbox);
    /// A scenario on the live implicit connection may need this visit to have learned its user, as
    /// `checkCredentials` does when the server answers before `reconcileStartup` reads IndexedDB:
    /// `config.learnImplicitUser` is the name the server reports for the origin of the page.
    if (config.learnImplicitUser)
        vm.runInContext(`rememberImplicitUser(${JSON.stringify(new URL(config.href).origin)}, ${JSON.stringify(config.learnImplicitUser)})`, sandbox);
    /// A scenario may interact with the bootstrap workspace while IndexedDB is still opening
    /// (see the dirty-startup scenario): run `config.duringLoad(sandbox)` inside the `openDelayMs`
    /// window, before `reconcileStartup` takes over the workspace (`bootstrap_settled`).
    if (config.duringLoad) {
        /// The bootstrap is synchronous and `IndexedDB.open` can only resolve through a
        /// `setTimeout`, so yielding to microtasks alone keeps the interaction before the open.
        await Promise.resolve();
        if (stats.openFired)
            throw new Error('duringLoad ran after the IndexedDB open completed: the load window closed early');
        if (vm.runInContext('bootstrap_settled', sandbox))
            throw new Error('duringLoad ran after reconciliation settled: the load window closed early');
        config.duringLoad(sandbox);
        if (!vm.runInContext('bootstrap_dirty', sandbox))
            throw new Error('duringLoad did not mark the bootstrap workspace dirty');
    }
    /// Startup is asynchronous: `reconcileStartup` awaits IndexedDB and ends with the debounced
    /// `scheduleSave` (400 ms), whose `persist` writes the reconciled workspace back. Wait for
    /// that write — it marks reconciliation as complete and persisted.
    const deadline = Date.now() + 15000;
    while (stats.persistCount < 1) {
        if (Date.now() > deadline) throw new Error('timed out waiting for the startup persist');
        await sleep(25);
    }
    await sleep(50);
    const live = vm.runInContext(
        'JSON.stringify({ tabs: tabs.map(t => ({ id: t.id, title: t.title, query: t.query, ran: !!(t.result && t.result.ran) })), activeTabId })',
        sandbox);
    const persisted = [...stores.get('tabs').data.values()];
    const persistedMeta = stores.get('meta').data.get('state') || null;
    return { live: JSON.parse(live), persisted, persistedMeta, sandbox, stores, stats };
}

/// Wait for the next debounced `persist` (400 ms) after a post-startup interaction, then read back
/// what it wrote. Used by the scenarios that assert what a reload would find in `IndexedDB`.
async function waitForNextPersist(r) {
    const target = r.stats.persistCount + 1;
    const deadline = Date.now() + 5000;
    while (r.stats.persistCount < target) {
        if (Date.now() > deadline) throw new Error('timed out waiting for the debounced persist');
        await sleep(25);
    }
    await sleep(25);
    return [...r.stores.get('tabs').data.values()];
}

/// ----- Assertions ----------------------------------------------------------------------------

let failures = 0;

function check(scenario, what, cond, actual) {
    if (cond) {
        console.log(`PASS [${scenario}] ${what}`);
    } else {
        failures++;
        console.log(`FAIL [${scenario}] ${what} -- actual: ${JSON.stringify(actual)}`);
    }
}

async function main() {
    const src = process.argv[2];
    if (!src) {
        console.error('usage: node reconcile_harness.js <path-or-url-of-play.html>');
        process.exit(2);
    }
    let html;
    if (/^https?:/.test(src)) {
        const resp = await fetch(src);
        if (!resp.ok) throw new Error(`GET ${src} -> HTTP ${resp.status}`);
        html = await resp.text();
    } else {
        html = fs.readFileSync(src, 'utf8');
    }
    const js = extractScript(html);
    const base = 'http://127.0.0.1:8123/play';

    /// Contract 1: a mixed workspace (blank + non-blank saved tabs) restores only the
    /// non-blank tabs on a plain load; the blank one is pruned from IndexedDB too.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '   \n  ', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('mixed', 'only the non-blank tab is restored',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report' && r.live.tabs[0].query === 'SELECT 1',
            r.live);
        check('mixed', 'the blank tab is pruned from IndexedDB',
            r.persisted.length === 1 && r.persisted[0].id === 't8',
            r.persisted.map(p => p.id));
    }

    /// Contract 2: an all-blank workspace falls back to a single fresh tab,
    /// exactly as on a first-ever visit.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Notes', query: ' \t ', params: {}, result: null, lastSavedQuery: '' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('all-blank', 'exactly one fresh empty tab remains',
            r.live.tabs.length === 1 && r.live.tabs[0].query.trim() === '',
            r.live);
        check('all-blank', 'neither blank record survives in IndexedDB',
            !r.persisted.some(p => p.title === 'Scratch' || p.title === 'Notes'),
            r.persisted.map(p => p.title));
    }

    /// Contract 3: a tab whose editor was cleared after a run still holds a `result.ran`
    /// snapshot and must be preserved, not pruned.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Ran', query: '', params: {}, result: { ran: true, query: 'SELECT 2', params: {} }, lastSavedQuery: 'SELECT 2' },
                { id: 't8', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('run-backed', 'the cleared-after-run tab survives, the blank one is pruned',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Ran' && r.live.tabs[0].ran,
            r.live);
        check('run-backed', 'the run-backed record stays in IndexedDB',
            r.persisted.some(p => p.id === 't7' && p.result && p.result.ran) && !r.persisted.some(p => p.id === 't8'),
            r.persisted.map(p => p.id));
    }

    /// Guard: a plain reload whose URL still carries `?tab=<pruned blank tab>` (a stale echo:
    /// `history.state` was preserved by the reload and names the pruned tab) must NOT resurrect
    /// the blank tab; it falls back to a surviving saved tab.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch',
            historyState: { tabId: 't7', tabName: 'Scratch' },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('stale-reload', 'the pruned blank tab is not resurrected; the survivor is restored',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report',
            r.live);
    }

    /// Guard (fresh external collision): a genuine external bare `?tab=Scratch` link — no
    /// `history.state` at all, so this is a fresh navigation, not a reload — must stay
    /// authoritative even though a locally pruned blank tab happened to share that title.
    /// `stale_blank_reload` is keyed on `history.state`, so `history.state === null` makes it
    /// false regardless of the title collision, and a new `Scratch` tab is opened rather than
    /// being conflated with the surviving `Report` tab.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch',
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('fresh-external-collision', 'a new Scratch tab is opened alongside the surviving Report',
            r.live.tabs.length === 2 && r.live.tabs.some(t => t.title === 'Report')
                && r.live.tabs.filter(t => t.title === 'Scratch').length === 1,
            r.live);
        check('fresh-external-collision', 'the new Scratch tab is the active one',
            r.live.tabs.find(t => t.title === 'Scratch').id === r.live.activeTabId,
            r.live);
    }

    /// Guard (stale reload, whitespace hash): a stale reload of a pruned blank tab can still carry
    /// that tab's own blank text in the hash (`?tab=<pruned blank>#<base64 of whitespace>`).
    /// Whitespace is not a real query by the same `trim()` rule the pruning uses, so
    /// `stale_blank_reload_bare` must treat it exactly like a bare `?tab=`: fall back to the
    /// surviving tab rather than recreating the pruned tab with its stray whitespace text.
    {
        const whitespace_hash = Buffer.from('   \n ', 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Scratch#' + whitespace_hash,
            historyState: { tabId: 't7', tabName: 'Scratch' },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('stale-reload-whitespace-hash', 'the pruned blank tab is not resurrected with its stray whitespace text',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report',
            r.live);
        check('stale-reload-whitespace-hash', 'no blank Scratch is re-persisted to IndexedDB',
            !r.persisted.some(p => p.title === 'Scratch'),
            r.persisted.map(p => p.title));
    }

    /// Guard (legacy history entry): the same stale reload, but with a `history.state` written by
    /// a pre-`tabId` version of the page — it carries only `tabName` (`resolveTabForState` still
    /// supports that shape via its title fallback). `stale_blank_reload` must recognize the pruned
    /// blank tab by title for such an entry; keying only on `history.state.tabId` would leave the
    /// guard false and let the authoritative path recreate and re-persist the blank tab on the
    /// first reload after an upgrade.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch',
            historyState: { tabName: 'Scratch', query: '', params: {}, result: null },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('stale-reload-legacy', 'the pruned blank tab is not resurrected for a legacy pre-tabId entry',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report',
            r.live);
        check('stale-reload-legacy', 'no blank Scratch is re-persisted to IndexedDB',
            !r.persisted.some(p => p.title === 'Scratch'),
            r.persisted.map(p => p.title));
    }

    /// Guard (startup race): a bare stale `?tab=<pruned blank>&run=1` reload must still fall back
    /// to the survivor even when `IndexedDB.open` is slower than the auto-run. `run=1` carries no
    /// `#<query>` hash here, so the auto-run must NOT fire at the top level before reconciliation:
    /// if it did, its `postAll`/`saveHistory` would rewrite `history.state` to the bootstrap tab
    /// while `loadFromDb` was still opening, `stale_blank_reload` would stop matching the pruned
    /// blank tab, and the authoritative path would recreate and re-persist `Scratch`. Delaying
    /// `IndexedDB.open` by 30 ms makes that race deterministic. With the fix (every startup `run=1`
    /// deferred to `reconcileStartup`), the workspace still falls back to `Report` and `Scratch`
    /// stays pruned.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch&run=1',
            historyState: { tabId: 't7', tabName: 'Scratch' },
            openDelayMs: 30,
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: { ran: true, query: 'SELECT 1', params: {} }, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('stale-reload-run-race', 'the blank tab is not resurrected under a slow IndexedDB open',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report',
            r.live);
        check('stale-reload-run-race', 'no blank Scratch is re-persisted to IndexedDB',
            !r.persisted.some(p => p.title === 'Scratch'),
            r.persisted.map(p => p.title));
    }

    /// Guard (dirty-startup run leak): opening a `?run=1#<query>` auto-run link and typing into the
    /// bootstrap workspace before IndexedDB resolves makes reconciliation keep the LIVE tabs
    /// (`bootstrap_dirty`) and abandon the startup auto-run. The global `run_immediately` must be
    /// cleared when that path wins: otherwise it survives the merge, and the next `syncHistory`
    /// (e.g. switching into a clean, run-backed `Report` tab, whose `tabReflectsRun` is true) would
    /// recompute `run=1` as `run_immediately && tabReflectsRun(tab)` and re-stamp `?run=1` onto
    /// `Report`'s URL — so a later reload auto-executes a query the user never asked to auto-run.
    {
        const r = await runScenario(js, {
            href: base + '?run=1#' + encodeURIComponent('SELECT 111'),
            historyState: null,
            openDelayMs: 30,
            /// A genuine keystroke into the bootstrap editor while IndexedDB is still opening. The
            /// page's real synthetic edits carry `isTrusted === false` and are ignored by
            /// `markBootstrapDirty`; a plain event object with `isTrusted: true` mimics a real one.
            duringLoad: (sandbox) => {
                vm.runInContext(
                    "query_area.value = 'SELECT 999';" +
                    "query_area.dispatchEvent({ type: 'input', isTrusted: true });",
                    sandbox);
            },
            seedTabs: [
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: { ran: true, query: 'SELECT 1', params: {} }, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('dirty-startup-run-leak', 'the live typed tab and the restored Report both survive the merge',
            r.live.tabs.some(t => t.query === 'SELECT 999') && r.live.tabs.some(t => t.title === 'Report'),
            r.live);
        /// Now switch into the clean, run-backed Report, as the user would. With the leak,
        /// `syncHistory` re-stamps `run=1` onto its URL; with the fix it does not.
        const report = r.live.tabs.find(t => t.title === 'Report');
        await vm.runInContext(`switchToTab(${JSON.stringify(report.id)})`, r.sandbox);
        await sleep(50);
        const switched_url = new URL(r.sandbox.location.href);
        check('dirty-startup-run-leak', 'switching to the run-backed Report does not re-stamp run=1',
            switched_url.searchParams.get('run') === null && switched_url.searchParams.get('tab') === 'Report',
            r.sandbox.location.href);
    }

    /// Guard (dirty-startup adopt-name restamp): a fresh/shared `?tab=Scratch` link with no saved
    /// tabs, typed into before `IndexedDB` resolves. The trusted keystroke seeds the current entry
    /// via `refreshCurrentHistoryEntry` — `history.state` is still null at that point, so it does
    /// NOT bail — stamping the entry/URL with the live tab's PRE-rename default title (`Query A`).
    /// When reconciliation then adopts `url_tab_name` for that same live tab (no saved tabs to
    /// merge with), the entry/URL must be restamped to the newly adopted title too; otherwise the
    /// tab actually saved is `Scratch` while the current entry/URL still name `Query A`, and
    /// reloading (or navigating to) that entry would recreate a second `Query A` tab alongside it.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch',
            historyState: null,
            openDelayMs: 30,
            duringLoad: (sandbox) => {
                vm.runInContext(
                    "query_area.value = 'SELECT 999';" +
                    "query_area.dispatchEvent({ type: 'input', isTrusted: true });",
                    sandbox);
            },
            seedTabs: [],
            seedMeta: null,
        });
        check('dirty-startup-adopt-restamp', 'the live tab is renamed to Scratch and keeps the live edit',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Scratch' && r.live.tabs[0].query === 'SELECT 999',
            r.live);
        const restamped_url = new URL(r.sandbox.location.href);
        check('dirty-startup-adopt-restamp', 'the current entry/URL is restamped to the adopted title',
            restamped_url.searchParams.get('tab') === 'Scratch',
            r.sandbox.location.href);
        check('dirty-startup-adopt-restamp', 'history.state.tabName matches the adopted title',
            r.sandbox.history.state && r.sandbox.history.state.tabName === 'Scratch',
            r.sandbox.history.state);
    }

    /// Guard (all-blank stale reload, live edit survives): reload a URL echoing a single, now-
    /// pruned blank saved tab (`?tab=Scratch`, `history.state` naming it), and type into the
    /// bootstrap editor before `IndexedDB` resolves. The persisted tab's id (`t7`) does not match
    /// the fresh bootstrap tab's id (`t1`), so `refreshCurrentHistoryEntry` bails without touching
    /// `history.state` — `bootstrap_dirty` is the only signal that a live edit is in flight. Since
    /// every saved tab is pruned, `savedTabs.length` is 0 and this reaches the same stale-echo
    /// cleanup branch as the `stale-reload-whitespace-hash` guard above; that branch must not win
    /// over a live, non-blank edit the way it does over the pruned tab's own stray blank text.
    {
        const r = await runScenario(js, {
            href: base + '?tab=Scratch',
            historyState: { tabId: 't7', tabName: 'Scratch' },
            openDelayMs: 30,
            duringLoad: (sandbox) => {
                vm.runInContext(
                    "query_area.value = 'SELECT 999';" +
                    "query_area.dispatchEvent({ type: 'input', isTrusted: true });",
                    sandbox);
            },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        check('dirty-startup-allblank-edit-survives', 'the live edit survives instead of being wiped',
            r.live.tabs.length === 1 && r.live.tabs[0].query === 'SELECT 999',
            r.live);
        check('dirty-startup-allblank-edit-survives', 'the live edit is what gets persisted, not a blank tab',
            r.persisted.some(p => p.query === 'SELECT 999') && !r.persisted.some(p => (p.query || '').trim() === ''),
            r.persisted.map(p => ({ id: p.id, query: p.query })));

        /// Guard (the same dirty all-blank stale echo, second reload): keeping the live workspace
        /// is not enough — the current entry/URL still belonged to the DROPPED blank tab
        /// (`?tab=Scratch`, `history.state.tabId === 't7'`), while what got persisted is the live
        /// tab under its own id/title. Reconciliation must re-own that entry for the live tab:
        /// otherwise the next reload finds nothing to prune (the live tab holds a real query), so
        /// `stale_blank_reload` no longer recognizes the leftover `?tab=`/`history.state` as stale,
        /// the named-URL path treats them as authoritative, and a fresh blank `Scratch` is
        /// recreated (and re-persisted) alongside the live tab.
        const live_tab = r.live.tabs[0];
        check('dirty-startup-allblank-entry-reowned', 'the current entry is re-owned by the live tab',
            r.sandbox.history.state && r.sandbox.history.state.tabId === live_tab.id,
            r.sandbox.history.state);
        check('dirty-startup-allblank-entry-reowned', 'the URL names the live tab, not the dropped blank one',
            new URL(r.sandbox.location.href).searchParams.get('tab') === live_tab.title,
            r.sandbox.location.href);
        /// Reload the workspace exactly as the browser would: same URL and `history.state` the
        /// first load left behind, seeded from what it persisted.
        const r2 = await runScenario(js, {
            href: r.sandbox.location.href,
            historyState: r.sandbox.history.state,
            seedTabs: r.persisted,
            seedMeta: r.persistedMeta,
        });
        check('dirty-startup-allblank-entry-reowned', 'the second reload does not recreate a blank tab under the dropped name',
            r2.live.tabs.length === 1 && r2.live.tabs[0].query === 'SELECT 999',
            r2.live);
        check('dirty-startup-allblank-entry-reowned', 'the second reload persists no blank tab',
            r2.persisted.length === 1 && !r2.persisted.some(p => (p.query || '').trim() === ''),
            r2.persisted.map(p => ({ id: p.id, title: p.title, query: p.query })));
    }

    /// Guard (dirty-startup merge, entry re-owned): the same dirty-startup race, but with a saved
    /// tab that SURVIVES the pruning. Reload `?tab=Scratch#<SELECT 111>` — `history.state` still
    /// names the blank, now-pruned `Scratch` tab from the previous session — and type `SELECT 999`
    /// into the bootstrap editor before `IndexedDB` resolves. Reconciliation takes the saved-tabs
    /// merge branch (`savedTabs.length` truthy AND `bootstrap_dirty`): it keeps the live edit and
    /// brings the surviving `Report` alongside it. The current entry still belonged to the dropped
    /// `Scratch` tab — the live edit could not claim it (`refreshCurrentHistoryEntry` bails on
    /// another tab's entry) — so it carries `Scratch`'s stale `#SELECT 111` hash and foreign
    /// `history.state`. Merely restamping `?tab=` would leave that stale hash in place: on the next
    /// reload startup treats it as an authoritative shared URL and overwrites the persisted
    /// `SELECT 999` back to `SELECT 111`. The merge branch must re-own the entry for the live tab,
    /// exactly as the all-blank branch does.
    {
        const stale_hash = Buffer.from('SELECT 111', 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Scratch#' + stale_hash,
            historyState: { tabId: 't7', tabName: 'Scratch' },
            /// A zero-delay open leaves no wall-clock margin, so the load-window interaction below
            /// holds only if it is ordered structurally rather than by timing.
            openDelayMs: 0,
            duringLoad: (sandbox) => {
                vm.runInContext(
                    "query_area.value = 'SELECT 999';" +
                    "query_area.dispatchEvent({ type: 'input', isTrusted: true });",
                    sandbox);
            },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: { ran: true, query: 'SELECT 1', params: {} }, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('dirty-startup-merge-entry-reowned', 'the live typed tab and the restored Report both survive the merge',
            r.live.tabs.length === 2 && r.live.tabs.some(t => t.query === 'SELECT 999') && r.live.tabs.some(t => t.title === 'Report'),
            r.live);
        check('dirty-startup-merge-entry-reowned', 'the live edit is what gets persisted, alongside the surviving Report',
            r.persisted.some(p => p.query === 'SELECT 999') && r.persisted.some(p => p.query === 'SELECT 1')
                && !r.persisted.some(p => (p.query || '').trim() === ''),
            r.persisted.map(p => ({ id: p.id, title: p.title, query: p.query })));

        const live_tab = r.live.tabs.find(t => t.query === 'SELECT 999');
        check('dirty-startup-merge-entry-reowned', 'the current entry is re-owned by the live tab',
            r.sandbox.history.state && r.sandbox.history.state.tabId === live_tab.id,
            r.sandbox.history.state);
        const reowned_url = new URL(r.sandbox.location.href);
        check('dirty-startup-merge-entry-reowned', 'the URL hash carries the live query, not the dropped blank tab stale hash',
            Buffer.from(reowned_url.hash.slice(1), 'base64').toString('utf8') === 'SELECT 999'
                && reowned_url.searchParams.get('tab') === live_tab.title,
            r.sandbox.location.href);

        /// Reload the workspace exactly as the browser would: same URL and `history.state` the first
        /// load left behind, seeded from what it persisted. With the stale hash cleared, the URL is
        /// now the live tab's own `SELECT 999`, so nothing overwrites the persisted query.
        const r2 = await runScenario(js, {
            href: r.sandbox.location.href,
            historyState: r.sandbox.history.state,
            seedTabs: r.persisted,
            seedMeta: r.persistedMeta,
        });
        check('dirty-startup-merge-entry-reowned', 'the second reload keeps the persisted live query, not the stale hash',
            r2.live.tabs.some(t => t.query === 'SELECT 999') && !r2.live.tabs.some(t => t.query === 'SELECT 111'),
            r2.live);
        check('dirty-startup-merge-entry-reowned', 'the second reload persists the live query and Report, no stale or blank tab',
            r2.persisted.some(p => p.query === 'SELECT 999') && r2.persisted.some(p => p.query === 'SELECT 1')
                && !r2.persisted.some(p => p.query === 'SELECT 111') && !r2.persisted.some(p => (p.query || '').trim() === ''),
            r2.persisted.map(p => ({ id: p.id, title: p.title, query: p.query })));
    }

    /// Guard (no-saved-tabs adopt, entry re-owned + later edit survives): the analog of the merge/
    /// all-blank re-own races, but for the branch where NO saved tab survives the pruning and the URL
    /// carries an authoritative non-blank hash. Reload `?tab=Scratch#<SELECT 111>` from the stale
    /// history entry of a now-pruned blank `Scratch` tab; the adopt branch recreates the bootstrap
    /// tab from the hash and adopts the name. Unlike the dirty cases above there is no live edit
    /// during load — the second edit lands AFTER reconciliation completes. If the branch only
    /// restamped `?tab=`, the current entry would keep the dropped tab's foreign `history.state`
    /// (`tabId === 't7'`), so that later trusted edit could not re-own it (`refreshCurrentHistoryEntry`
    /// bails), and a reload before the debounced save would restore the stale `SELECT 111` and lose
    /// the edit. Reconciliation must re-own the entry for the recreated tab, exactly as the dirty
    /// branches do.
    {
        const stale_hash = Buffer.from('SELECT 111', 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Scratch#' + stale_hash,
            historyState: { tabId: 't7', tabName: 'Scratch' },
            seedTabs: [
                { id: 't7', title: 'Scratch', query: '', params: {}, result: null, lastSavedQuery: '' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        check('adopt-stale-reload-entry-reowned', 'the recreated tab adopts the name and the authoritative hash query',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Scratch' && r.live.tabs[0].query === 'SELECT 111',
            r.live);
        const live_tab = r.live.tabs[0];
        check('adopt-stale-reload-entry-reowned', 'the current entry is re-owned by the recreated tab, not the dropped blank one',
            r.sandbox.history.state && r.sandbox.history.state.tabId === live_tab.id,
            r.sandbox.history.state);
        const adopted_url = new URL(r.sandbox.location.href);
        check('adopt-stale-reload-entry-reowned', 'the URL hash carries the adopted query and names the recreated tab',
            Buffer.from(adopted_url.hash.slice(1), 'base64').toString('utf8') === 'SELECT 111'
                && adopted_url.searchParams.get('tab') === live_tab.title,
            r.sandbox.location.href);

        /// A trusted keystroke AFTER reconciliation completes. It must NOT touch the browser
        /// history or the URL — that is the per-keystroke work this page deliberately does not do
        /// (see `onQueryInput`) — but it must reach the tab and the persisted workspace.
        vm.runInContext(
            "query_area.value = 'SELECT 999';" +
            "query_area.dispatchEvent({ type: 'input', isTrusted: true });",
            r.sandbox);
        const edited_url = new URL(r.sandbox.location.href);
        check('adopt-stale-reload-keystroke-not-in-history', 'a keystroke leaves the entry and the URL untouched',
            Buffer.from(edited_url.hash.slice(1), 'base64').toString('utf8') === 'SELECT 111'
                && r.sandbox.history.state && r.sandbox.history.state.query === 'SELECT 111'
                && r.sandbox.history.state.tabId === live_tab.id,
            { hash: r.sandbox.location.href, state: r.sandbox.history.state });
        check('adopt-stale-reload-keystroke-not-in-history', 'the keystroke does reach the live tab',
            vm.runInContext("getActiveTab().query", r.sandbox) === 'SELECT 999',
            vm.runInContext("getActiveTab().query", r.sandbox));

        /// ...and the debounced save carries it to `IndexedDB` as a draft: `query` moves on while
        /// `lastSavedQuery` stays at what the entry holds. That pair is exactly what marks a stale
        /// reload for `reconcileStartup`.
        const db_after_edit = await waitForNextPersist(r);
        check('adopt-stale-reload-keystroke-not-in-history', 'the draft is persisted as query-ahead-of-lastSavedQuery',
            db_after_edit.length === 1 && db_after_edit[0].query === 'SELECT 999'
                && db_after_edit[0].lastSavedQuery === 'SELECT 111',
            db_after_edit.map(p => ({ query: p.query, lastSavedQuery: p.lastSavedQuery })));

        /// Reload with the entry/URL still holding `SELECT 111` and the DB holding the newer draft:
        /// the stale-reload branch must restore the DRAFT as editor text, and must not auto-run it.
        const r2 = await runScenario(js, {
            href: r.sandbox.location.href,
            historyState: r.sandbox.history.state,
            seedTabs: db_after_edit,
            seedMeta: r.persistedMeta,
        });
        check('adopt-stale-reload-draft-restored', 'the reload restores the unrun draft, not the stale hash',
            r2.live.tabs.some(t => t.query === 'SELECT 999') && !r2.live.tabs.some(t => t.query === 'SELECT 111'),
            r2.live);
        check('adopt-stale-reload-draft-restored', 'the reload persists the draft, no stale or blank tab',
            r2.persisted.some(p => p.query === 'SELECT 999') && !r2.persisted.some(p => p.query === 'SELECT 111')
                && !r2.persisted.some(p => (p.query || '').trim() === ''),
            r2.persisted.map(p => ({ id: p.id, title: p.title, query: p.query })));
        check('adopt-stale-reload-draft-restored', 'the restored draft is not auto-runnable',
            new URL(r2.sandbox.location.href).searchParams.get('run') === null
                && !r2.live.tabs.some(t => t.ran),
            r2.sandbox.location.href);
    }

    /// Guard (no-saved-tabs adopt, authoritative `param_*` preserved): the adopt branch deliberately
    /// defers its `refreshCurrentHistoryEntry` re-own to the tail so it runs AFTER the URL's
    /// placeholder parameters are reconciled into the recreated tab — the rebuilt entry/URL must
    /// carry the adopted title, query AND the `param_*` values together. Open a fresh/shared link
    /// `?tab=Report&param_x=42#<SELECT {x:Int32}>` on an empty workspace (no saved tabs, no history
    /// state), so reconciliation takes the no-saved-tabs adopt branch: it recreates the bootstrap
    /// tab, adopts the name, then folds `param_x=42` into the tab before the tail re-own rebuilds the
    /// entry. If someone moved that re-own back before the URL-parameter reconciliation, or stopped
    /// copying the reconciled parameters into `tab.params`, the rebuilt entry/URL would silently lose
    /// `param_x` and the placeholder query would load/run with an empty binding. Assert both the
    /// first load and a reload preserve `x = 42` in the URL, `history.state` and IndexedDB.
    {
        const param_query = 'SELECT {x:Int32}';
        const param_hash = Buffer.from(param_query, 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Report&param_x=42#' + param_hash,
            historyState: null,
            seedTabs: [],
            seedMeta: null,
        });
        check('adopt-param-authoritative', 'the adopt branch recreates the tab with the shared name and placeholder query',
            r.live.tabs.length === 1 && r.live.tabs[0].title === 'Report' && r.live.tabs[0].query === param_query,
            r.live);
        const live_tab = r.live.tabs[0];
        const adopted_url = new URL(r.sandbox.location.href);
        check('adopt-param-authoritative', 'the re-owned URL carries the placeholder value, the adopted name and the query hash',
            adopted_url.searchParams.get('param_x') === '42'
                && adopted_url.searchParams.get('tab') === 'Report'
                && Buffer.from(adopted_url.hash.slice(1), 'base64').toString('utf8') === param_query,
            r.sandbox.location.href);
        check('adopt-param-authoritative', 'the re-owned history entry belongs to the recreated tab and carries the reconciled param',
            r.sandbox.history.state && r.sandbox.history.state.tabId === live_tab.id
                && r.sandbox.history.state.params && r.sandbox.history.state.params.x === '42',
            r.sandbox.history.state);
        check('adopt-param-authoritative', 'the reconciled param is persisted with the recreated tab',
            r.persisted.length === 1 && r.persisted[0].params && r.persisted[0].params.x === '42',
            r.persisted.map(p => ({ id: p.id, title: p.title, params: p.params })));

        /// Reload the shared link exactly as the browser would: same URL and `history.state` the
        /// first load left behind, seeded from what it persisted. The named tab now matches, so
        /// reconciliation activates it and re-applies the URL parameters, which must still resolve to
        /// the same `x = 42` rather than being dropped or reset to the empty default.
        const r2 = await runScenario(js, {
            href: r.sandbox.location.href,
            historyState: r.sandbox.history.state,
            seedTabs: r.persisted,
            seedMeta: r.persistedMeta,
        });
        const reloaded_url = new URL(r2.sandbox.location.href);
        check('adopt-param-authoritative', 'the reload keeps a single Report tab with the placeholder query',
            r2.live.tabs.length === 1 && r2.live.tabs[0].title === 'Report' && r2.live.tabs[0].query === param_query,
            r2.live);
        check('adopt-param-authoritative', 'the reload preserves the param value in the URL, history state and IndexedDB',
            reloaded_url.searchParams.get('param_x') === '42'
                && r2.sandbox.history.state && r2.sandbox.history.state.params && r2.sandbox.history.state.params.x === '42'
                && r2.persisted.length === 1 && r2.persisted[0].params && r2.persisted[0].params.x === '42',
            { url: r2.sandbox.location.href, state: r2.sandbox.history.state, persisted: r2.persisted.map(p => p.params) });
    }

    /// Guard (the `run=1` marker is per-tab, not per-session): opening a `?run=1` link must not
    /// make OTHER tabs' URLs auto-runnable. The directive belongs to the load's own target tab;
    /// a clean, run-backed tab that an editor-only writer happens to sync next (here: a tab
    /// switch) must keep writing plain URLs, or a later ordinary reload would auto-execute its
    /// query — possibly a write or DDL statement — that the user never asked to re-run.
    {
        const scratch_hash = Buffer.from('SELECT 7', 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Scratch&run=1#' + scratch_hash,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Scratch', query: 'SELECT 7', params: {}, result: null, lastSavedQuery: 'SELECT 7' },
                /// The result's connection must MATCH the live one, otherwise `run=1` would be
                /// dropped by the connection-divergence check instead of by the policy under test.
                { id: 't8', title: 'Report', query: 'SELECT 8', params: {},
                  result: { ran: true, query: 'SELECT 8', params: {}, database: null,
                            url: new URL(base).origin, user: '', implicitUser: 'default' },
                  lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
            learnImplicitUser: 'default',
        });
        /// Sanity: `Report` really is the clean, run-backed tab this contract is about — otherwise
        /// the assertion below would pass for the trivial reason that no tab could carry `run=1`.
        check('run-marker-per-tab', 'the Report tab is clean, run-backed and on the live connection',
            vm.runInContext("(() => { const t = tabs.find(x => x.title === 'Report');" +
                " return tabReflectsRun(t) && !liveDivergedFromRun(t.result); })()", r.sandbox),
            vm.runInContext("JSON.stringify(tabs.map(t => ({ t: t.title, reflects: tabReflectsRun(t)," +
                " diverged: liveDivergedFromRun(t.result) })))", r.sandbox));
        /// Sanity: the load's directive is still live at the moment of the switch, so the
        /// assertion below is about the per-tab policy and not about a spent global.
        check('run-marker-per-tab', 'the load carries the `run=1` directive',
            vm.runInContext('run_immediately', r.sandbox), null);
        await vm.runInContext("switchToTab(tabs.find(t => t.title === 'Report').id)", r.sandbox);
        await sleep(50);
        check('run-marker-per-tab', "the switched-to tab's URL does not inherit the load's `run=1`",
            new URL(r.sandbox.location.href).searchParams.get('run') === null,
            r.sandbox.location.href);
        check('run-marker-per-tab', "the switched-to tab's history entry does not inherit the policy",
            !(r.sandbox.history.state && r.sandbox.history.state.runnableUrl),
            r.sandbox.history.state);
    }

    /// Guard (a legacy Back/Forward entry clears an adopted policy): a history entry written
    /// before `runnableUrl` was serialized carries no policy field; its own `run` marker is the
    /// only evidence. Navigating from a modern `runnableUrl: true` entry to such a plain legacy
    /// entry must CLEAR the tab's adopted policy, not merely fail to promote it: the restored tab
    /// is clean and run-backed, so the next structural rewrite (`refreshCurrentHistoryEntry`)
    /// would otherwise re-stamp the plain legacy entry as `?run=1`, and a later ordinary reload
    /// would auto-execute a query the user never asked to re-run.
    {
        const origin = new URL(base).origin;
        const report_hash = Buffer.from('SELECT 8', 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Report',
            historyState: null,
            seedTabs: [
                /// The result's connection must MATCH the live one, otherwise `run=1` would be
                /// dropped by the connection-divergence check instead of by the policy under test.
                { id: 't8', title: 'Report', query: 'SELECT 8', params: {},
                  result: { ran: true, query: 'SELECT 8', params: {}, database: null,
                            url: origin, user: '', implicitUser: 'default' },
                  lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t8'], tabSeq: 8, tabTitleSeq: 2 },
            learnImplicitUser: 'default',
        });
        const entryState = (extra) => Object.assign({
            tabId: 't8', tabName: 'Report', query: 'SELECT 8', params: {},
            result: { ran: true, query: 'SELECT 8', params: {}, database: null,
                      url: origin, user: '', implicitUser: 'default' },
            connectionServer: origin, connectionUser: '', connectionImplicitUser: 'default',
        }, extra);
        /// Back to a MODERN entry carrying the policy: the tab adopts it. This is the "promote"
        /// direction, asserted so the clearing below cannot pass by never adopting a policy at all.
        const modern = entryState({ runnableUrl: true });
        r.sandbox.location._apply(base + '?tab=Report#' + report_hash);
        r.sandbox.history.state = modern;
        vm.runInContext(`window.onpopstate({ isTrusted: true, state: ${JSON.stringify(modern)} })`, r.sandbox);
        await sleep(50);
        check('legacy-popstate-clears-policy', 'a Back to a modern `runnableUrl: true` entry adopts the policy',
            vm.runInContext("!!tabs.find(t => t.id === 't8').runnableUrl", r.sandbox),
            vm.runInContext("JSON.stringify(tabs.map(t => ({ t: t.title, runnableUrl: t.runnableUrl })))", r.sandbox));
        /// Back again, to a LEGACY entry of the same tab: `history.state` predates `runnableUrl`
        /// (no such field) and the popped URL carries no `run`. The adopted policy must be cleared.
        const legacy = entryState({});
        r.sandbox.location._apply(base + '?tab=Report#' + report_hash);
        r.sandbox.history.state = legacy;
        vm.runInContext(`window.onpopstate({ isTrusted: true, state: ${JSON.stringify(legacy)} })`, r.sandbox);
        await sleep(50);
        check('legacy-popstate-clears-policy', 'a Back to a plain legacy entry clears the adopted policy',
            vm.runInContext("tabs.find(t => t.id === 't8').runnableUrl === false", r.sandbox),
            vm.runInContext("JSON.stringify(tabs.map(t => ({ t: t.title, runnableUrl: t.runnableUrl })))", r.sandbox));
        /// Sanity: the restored tab really is clean, run-backed and on the live connection — the
        /// exact state whose structural rewrite would re-stamp `run=1` were the policy left in place.
        check('legacy-popstate-clears-policy', 'the restored tab is clean, run-backed and on the live connection',
            vm.runInContext("(() => { const t = tabs.find(x => x.id === 't8');" +
                " return tabReflectsRun(t) && !liveDivergedFromRun(t.result); })()", r.sandbox),
            vm.runInContext("JSON.stringify(tabs.map(t => ({ t: t.title, reflects: tabReflectsRun(t)," +
                " diverged: liveDivergedFromRun(t.result) })))", r.sandbox));
        /// The structural rewrite itself: with a stale `true` policy it would rewrite this plain
        /// legacy entry as `?run=1&tab=Report#...`; with the policy cleared it stays plain.
        vm.runInContext('refreshCurrentHistoryEntry(getActiveTab())', r.sandbox);
        await sleep(50);
        check('legacy-popstate-clears-policy', 'a structural rewrite of the legacy entry does not stamp run=1',
            new URL(r.sandbox.location.href).searchParams.get('run') === null,
            r.sandbox.location.href);
        check('legacy-popstate-clears-policy', 'the rewritten entry does not carry the policy either',
            !(r.sandbox.history.state && r.sandbox.history.state.runnableUrl),
            r.sandbox.history.state);
    }

    /// Guard (the marker is not lost either): the per-tab policy must still let a genuine run
    /// under a `?run=1` load write an auto-runnable URL — that is what makes a shared `run=1`
    /// link reproducible. On `master` the session-global was cleared for the whole page by a
    /// stale reload or a dirty startup, which silently disabled the feature for every later run.
    {
        const q = 'SELECT 5';
        const r = await runScenario(js, {
            href: base + '?run=1#' + Buffer.from(q, 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
        });
        vm.runInContext(
            "(() => { const t = getActiveTab();" +
            " saveHistory({ query: t.query, params: {}, database: selected_database," +
            " url: url_elem.value, user: user_elem.value, implicitUser: implicitUserStamp(url_elem.value, user_elem.value)," +
            " ok: true, data: null, fullEditor: true }, undefined, t); })()",
            r.sandbox);
        await sleep(50);
        check('run-marker-kept-for-own-run', 'a genuine run under a `run=1` load keeps `run=1` on its own URL',
            new URL(r.sandbox.location.href).searchParams.get('run') === '1',
            r.sandbox.location.href);
    }

    /// Guard (a plain load never produces an auto-runnable URL): the same genuine run under a
    /// plain `/play` load must NOT stamp `run=1`, so an ordinary session never leaves behind a
    /// URL that a later reload would execute.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: 'SELECT 5', params: {}, result: null, lastSavedQuery: 'SELECT 5' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        vm.runInContext(
            "(() => { const t = getActiveTab();" +
            " saveHistory({ query: t.query, params: {}, database: selected_database," +
            " url: url_elem.value, user: user_elem.value, ok: true, data: null, fullEditor: true }, undefined, t); })()",
            r.sandbox);
        await sleep(50);
        check('run-marker-plain-load', 'a run under a plain load writes a plain URL',
            new URL(r.sandbox.location.href).searchParams.get('run') === null,
            r.sandbox.location.href);
    }

    /// Contract (a result shape reaches the URL and the history entry only through the run that
    /// applies it): `commitResultShape` launches the re-run WITHOUT stamping the chosen shape, because
    /// the launch is what decides whether the shape still belongs to the statement (and the context)
    /// being run. Stamping it first would leave a `sort_columns` / `filters` / `page` in the entry and
    /// the URL that a `Stop` or a reload before the run's own history write turns into a shape rebound
    /// to an unrelated draft on the next load.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: 'SELECT a FROM t', params: {}, result: null,
                  lastSavedQuery: 'SELECT a FROM t' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        /// Stand in for the launch: the shape must be committed by a click in the result view exactly
        /// as the header arrows do it, but nothing must actually run here - the point is what the page
        /// looks like BETWEEN the click and the run.
        vm.runInContext(
            "(() => { globalThis.__launched = 0; postOne = async () => { ++globalThis.__launched; };" +
            " const t = getActiveTab(); const c = activeCell(t); c.sortColumns.push({ name: 'a', desc: true });" +
            " commitResultShape({ _ownerCell: c, _queryText: c.query }); })()",
            r.sandbox);
        await sleep(50);
        check('shape-not-stamped-before-run', 'the shape change launched the re-run',
            vm.runInContext('globalThis.__launched', r.sandbox) === 1,
            vm.runInContext('globalThis.__launched', r.sandbox));
        check('shape-not-stamped-before-run', 'the URL carries no shape until the run applies it',
            new URL(r.sandbox.location.href).searchParams.get('sort_columns') === null,
            r.sandbox.location.href);
        check('shape-not-stamped-before-run', 'the history entry carries none either',
            !(r.sandbox.history.state && r.sandbox.history.state.sort_columns
                && r.sandbox.history.state.sort_columns.length),
            r.sandbox.history.state);
        /// And the launch DOES stamp it, once it has resolved the shape for the statement it runs -
        /// this is the call `postSingle` makes right after `resolveShapeForRun`.
        vm.runInContext('persistResultShape(activeCell(getActiveTab()))', r.sandbox);
        await sleep(50);
        check('shape-not-stamped-before-run', 'the run stamps the shape it resolved',
            new URL(r.sandbox.location.href).searchParams.get('sort_columns')
                === JSON.stringify([{ name: 'a', desc: true }]),
            r.sandbox.location.href);
    }

    /// Contract (parameters follow the editor on every keystroke): the query parameters, unlike the
    /// browser history, ARE kept in sync per keypress. An edit that removes a placeholder must drop
    /// its binding from the tab's snapshot right away, so the next history write — a run or a
    /// structural tab change — cannot pair the newer text with a removed placeholder's value.
    {
        const param_query = 'SELECT {x:Int32}';
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: param_query, params: { x: '42' }, result: null,
                  lastSavedQuery: param_query },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        /// Sanity: the embedded lexer really did detect the placeholder, so the drop below is
        /// meaningful rather than vacuous.
        check('params-follow-keystrokes', 'the placeholder and its value are live before the edit',
            vm.runInContext("JSON.stringify(getActiveTab().params)", r.sandbox) === '{"x":"42"}'
                && vm.runInContext('currentQueryParams.length', r.sandbox) === 1,
            vm.runInContext("JSON.stringify({p: getActiveTab().params, n: currentQueryParams.length})", r.sandbox));
        await vm.runInContext(
            "query_area.value = 'SELECT 1';" +
            "onQueryInput({ type: 'input', isTrusted: true });",
            r.sandbox);
        await sleep(50);
        check('params-follow-keystrokes', 'the removed placeholder binding is dropped from the tab',
            vm.runInContext("JSON.stringify(getActiveTab().params)", r.sandbox) === '{}',
            vm.runInContext("JSON.stringify(getActiveTab().params)", r.sandbox));
        check('params-follow-keystrokes', 'the keystroke still wrote no history entry',
            r.sandbox.history.state && r.sandbox.history.state.query === param_query,
            r.sandbox.history.state);
        /// The structural write that follows must therefore carry the new text with NO stale binding.
        vm.runInContext('addTab()', r.sandbox);
        await sleep(50);
        const after_add = new URL(r.sandbox.location.href);
        check('params-follow-keystrokes', 'the structural write leaves no stale `param_x` in the URL',
            after_add.searchParams.get('param_x') === null, r.sandbox.location.href);
    }

    /// Contract (a history write racing the parameter rebuild stays coherent): a structural change
    /// can snapshot the tab BEFORE a keystroke's asynchronous parameter rebuild lands — most
    /// visibly while the first `WebAssembly.instantiate` of the lexer is still in flight. The
    /// capture must not pair the new draft with the previous text's `param_*` inputs: it
    /// re-derives the placeholder set synchronously from the captured text, dropping bindings the
    /// edit removed while keeping the ones that survive. Both closes below run in the same
    /// synchronous turn as the edit, so the rebuild's microtasks have deliberately NOT run yet.
    {
        const param_query = 'SELECT {x:Int32}';
        const seed = () => ({
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: param_query, params: { x: '42' }, result: null,
                  lastSavedQuery: param_query },
                { id: 't8', title: 'Other', query: 'SELECT 8', params: {}, result: null, lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });

        /// The edit REMOVES the placeholder: the entry folded at close time must not carry it.
        {
            const r = await runScenario(js, seed());
            const closed_entry = JSON.parse(vm.runInContext(
                "query_area.value = 'SELECT 1';" +
                "onQueryInput({ type: 'input', isTrusted: true });" +
                "closeTab(activeTabId);" +
                "JSON.stringify(history.state)",
                r.sandbox));
            check('capture-races-param-rebuild', 'the entry folded at close pairs the draft with no removed binding',
                closed_entry && closed_entry.query === 'SELECT 1'
                    && !(closed_entry.params && 'x' in closed_entry.params),
                closed_entry);
        }

        /// The edit KEEPS the placeholder: the pruning must not drop its surviving value.
        {
            const r = await runScenario(js, seed());
            const closed_entry = JSON.parse(vm.runInContext(
                "query_area.value = 'SELECT {x:Int32} + 1';" +
                "onQueryInput({ type: 'input', isTrusted: true });" +
                "closeTab(activeTabId);" +
                "JSON.stringify(history.state)",
                r.sandbox));
            check('capture-races-param-rebuild', 'a surviving placeholder keeps its value through the racing capture',
                closed_entry && closed_entry.query === 'SELECT {x:Int32} + 1'
                    && closed_entry.params && closed_entry.params.x === '42',
                closed_entry);
        }
    }

    /// Contract (a history write while the lexer is STILL LOADING prunes textually): the
    /// synchronous re-derivation above is only possible once `WebAssembly.instantiate` has
    /// resolved. Delay it past startup settlement, so the whole scenario runs inside the "first
    /// instantiate still in flight" window: the startup restore has not committed (`params_ok`
    /// pending), no `param_*` input was ever rebuilt, and `captureActiveTab` can neither trust
    /// the DOM nor re-derive. The entry a `closeTab` folds in that window must still not pair
    /// the new draft with a binding for a placeholder the draft no longer has — but it also
    /// must not clear a binding whose placeholder survived the edit: `writeHistoryEntry` prunes
    /// the tab's snapshot textually against the recorded text (`pruneParamsToText`) when the
    /// snapshot is not provably coherent with it (`paramsSyncedQuery`), so the removed-placeholder
    /// edit publishes no `x` while the surviving-placeholder edit keeps `x=42`.
    {
        const param_query = 'SELECT {x:Int32}';
        const seed = () => ({
            href: base,
            historyState: null,
            wasmInstantiateDelayMs: 5000,
            seedTabs: [
                { id: 't7', title: 'Report', query: param_query, params: { x: '42' }, result: null,
                  lastSavedQuery: param_query },
                { id: 't8', title: 'Other', query: 'SELECT 8', params: {}, result: null, lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });

        /// The edit REMOVES the placeholder: the entry folded inside the loading window must not
        /// carry its binding.
        {
            const r = await runScenario(js, seed());
            /// Sanity: the startup persist has happened (the restore's editor sync schedules it),
            /// but the delayed instantiate keeps the lexer genuinely unavailable — the racing
            /// close below is meaningful only inside that window.
            check('capture-races-lexer-load', 'the lexer module is still loading when the scenario acts',
                vm.runInContext('typeof lexer_module', r.sandbox) === 'undefined',
                vm.runInContext('typeof lexer_module', r.sandbox));
            const closed_entry = JSON.parse(vm.runInContext(
                "query_area.value = 'SELECT 1';" +
                "onQueryInput({ type: 'input', isTrusted: true });" +
                "closeTab(activeTabId);" +
                "JSON.stringify(history.state)",
                r.sandbox));
            check('capture-races-lexer-load', 'the entry folded during the lexer load carries the draft',
                closed_entry && closed_entry.query === 'SELECT 1',
                closed_entry);
            check('capture-races-lexer-load', 'the entry folded during the lexer load carries no stale binding',
                closed_entry && !(closed_entry.params && 'x' in closed_entry.params),
                closed_entry);
        }

        /// The edit KEEPS the placeholder: the fail-closed publish must degrade to a textual
        /// prune, not to an empty map — Back or a copied URL would otherwise recreate the draft
        /// without a value that was still valid for a placeholder that survived.
        {
            const r = await runScenario(js, seed());
            check('capture-races-lexer-load', 'the lexer module is still loading when the surviving-placeholder edit acts',
                vm.runInContext('typeof lexer_module', r.sandbox) === 'undefined',
                vm.runInContext('typeof lexer_module', r.sandbox));
            const closed_entry = JSON.parse(vm.runInContext(
                "query_area.value = 'SELECT {x:Int32} + 1';" +
                "onQueryInput({ type: 'input', isTrusted: true });" +
                "closeTab(activeTabId);" +
                "JSON.stringify(history.state)",
                r.sandbox));
            check('capture-races-lexer-load', 'a surviving placeholder keeps its value through the lexer-load window',
                closed_entry && closed_entry.query === 'SELECT {x:Int32} + 1'
                    && closed_entry.params && closed_entry.params.x === '42',
                closed_entry);
        }
    }

    /// Contract (a draft persisted while the lexer NEVER loads does not launder its stale snapshot
    /// through a reload): with `WebAssembly` unavailable, an edit only advances `tab.query` before
    /// the debounced persist, so `IndexedDB` records the new text with the old parameter snapshot.
    /// The record carries the snapshot's provenance (`paramsSyncedQuery`), and the reload's
    /// `restoreEditor` — which cannot rebuild the inputs either — must NOT stamp that never-rebuilt
    /// pair as coherent for the new text: the startup history write publishes it pruned textually
    /// instead, exactly like the same-session lexer-load window above. Without the provenance, the
    /// reload came back with `history.state.params = {x: '42'}` and `?param_x=42` under a
    /// `SELECT 1` that no longer has the placeholder.
    {
        const param_query = 'SELECT {x:Int32}';
        const seed = () => ({
            href: base,
            historyState: null,
            disableWasm: true,
            seedTabs: [
                { id: 't7', title: 'Report', query: param_query, params: { x: '42' }, result: null,
                  lastSavedQuery: param_query },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });

        const editThenReload = async (draft) => {
            const r = await runScenario(js, seed());
            /// Sanity: the lexer is genuinely unavailable, and the startup sync still published
            /// the seeded pair — it IS coherent, so the textual prune must be a no-op for it.
            check('persisted-draft-stale-params', 'the lexer is unavailable and the coherent seeded pair is still published',
                vm.runInContext('wasmAvailable()', r.sandbox) === false
                    && new URL(r.sandbox.location.href).searchParams.get('param_x') === '42',
                r.sandbox.location.href);
            /// Edit the parameterized tab; the rebuild cannot run, only the debounced save does.
            vm.runInContext(
                'query_area.value = ' + JSON.stringify(draft) + ';' +
                "onQueryInput({ type: 'input', isTrusted: true });",
                r.sandbox);
            const persisted = await waitForNextPersist(r);
            check('persisted-draft-stale-params', 'the debounced save persisted the draft',
                persisted.length === 1 && persisted[0].query === draft,
                persisted.map(p => p.query));
            /// Reload exactly as the browser would: same URL and `history.state` the session left
            /// behind, workspace seeded from what it persisted, lexer still unavailable.
            return runScenario(js, {
                href: r.sandbox.location.href,
                historyState: JSON.parse(JSON.stringify(r.sandbox.history.state)),
                seedTabs: persisted,
                seedMeta: r.persistedMeta,
                disableWasm: true,
            });
        };

        /// The edit REMOVES the placeholder: the reloaded history entry / URL must not carry its
        /// binding, while the draft itself is restored (unrun).
        {
            const r2 = await editThenReload('SELECT 1');
            const reloaded_url = new URL(r2.sandbox.location.href);
            check('persisted-draft-stale-params', 'the reload restores the unrun draft',
                r2.live.tabs.length === 1 && r2.live.tabs[0].query === 'SELECT 1' && !r2.live.tabs[0].ran,
                r2.live);
            check('persisted-draft-stale-params', 'the reloaded entry does not carry the removed placeholder binding',
                r2.sandbox.history.state && !(r2.sandbox.history.state.params && 'x' in r2.sandbox.history.state.params),
                r2.sandbox.history.state);
            check('persisted-draft-stale-params', 'the reloaded URL carries no stale `param_x`',
                reloaded_url.searchParams.get('param_x') === null,
                r2.sandbox.location.href);
        }

        /// The edit KEEPS the placeholder: the textual prune must preserve its still-valid value
        /// across the reload rather than degrade to an empty map.
        {
            const r2 = await editThenReload('SELECT {x:Int32} + 1');
            const reloaded_url = new URL(r2.sandbox.location.href);
            check('persisted-draft-stale-params', 'the reload restores the surviving-placeholder draft',
                r2.live.tabs.length === 1 && r2.live.tabs[0].query === 'SELECT {x:Int32} + 1',
                r2.live);
            check('persisted-draft-stale-params', 'a surviving placeholder keeps its value through the reload',
                reloaded_url.searchParams.get('param_x') === '42'
                    && r2.sandbox.history.state && r2.sandbox.history.state.params
                    && r2.sandbox.history.state.params.x === '42',
                { url: r2.sandbox.location.href, state: r2.sandbox.history.state });
        }
    }

    /// Contract (a run completing after the editor moved on records what it RAN): the entry a
    /// finished run writes must be a coherent query/params pair. When the draft has diverged from
    /// the launched text, the entry records the launch snapshot — the live draft's own parameter
    /// rebuild is asynchronous and need not have landed, so pairing the newer text with whatever
    /// `tab.params` currently holds would publish a binding for a placeholder the draft no longer
    /// has. The draft itself stays in the editor and is persisted as a draft.
    {
        const launched = 'SELECT {x:Int32}';
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: launched, params: { x: '42' }, result: null,
                  lastSavedQuery: launched },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        /// Launch a run of the parameterized text, then move the editor on before it completes.
        vm.runInContext("getActiveTab().launchQuery = " + JSON.stringify(launched) + ";", r.sandbox);
        vm.runInContext(
            "query_area.value = 'SELECT 1';" +
            "onQueryInput({ type: 'input', isTrusted: true });",
            r.sandbox);
        /// The run completes now — deliberately WITHOUT awaiting the edit's parameter rebuild, which
        /// is the window the entry has to survive.
        vm.runInContext(
            "(() => { const t = getActiveTab();" +
            " saveHistory({ query: " + JSON.stringify(launched) + ", params: { x: '42' }," +
            " database: selected_database, url: url_elem.value, user: user_elem.value," +
            " ok: true, data: null, fullEditor: true }, undefined, t); })()",
            r.sandbox);
        await sleep(50);
        const run_url = new URL(r.sandbox.location.href);
        const entry_query = Buffer.from(run_url.hash.slice(1), 'base64').toString('utf8');
        check('run-entry-coherent', 'the entry records the launched text, not the newer draft',
            entry_query === launched && r.sandbox.history.state.query === launched,
            { hash: entry_query, state_query: r.sandbox.history.state.query });
        check('run-entry-coherent', 'the entry pairs that text with the parameters it ran with',
            run_url.searchParams.get('param_x') === '42'
                && r.sandbox.history.state.params && r.sandbox.history.state.params.x === '42',
            { url: r.sandbox.location.href, state_params: r.sandbox.history.state.params });
        check('run-entry-coherent', 'the draft is untouched in the editor and marked unrun',
            vm.runInContext("getActiveTab().query", r.sandbox) === 'SELECT 1'
                && vm.runInContext("getActiveTab().lastSavedQuery", r.sandbox) === launched,
            vm.runInContext("JSON.stringify({q: getActiveTab().query, l: getActiveTab().lastSavedQuery})", r.sandbox));
    }

    /// Contract (Back/Forward keeps a newer unrun draft): with history no longer written per
    /// keystroke, an ordinary same-session round trip must not restore an older entry's query over
    /// a draft the user has typed since. Run `SELECT 1`, type `SELECT 2`, then navigate.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: 'SELECT 1', params: {}, result: null,
                  lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7'], tabSeq: 7, tabTitleSeq: 1 },
        });
        vm.runInContext(
            "query_area.value = 'SELECT 2';" +
            "onQueryInput({ type: 'input', isTrusted: true });",
            r.sandbox);
        await sleep(50);
        /// Navigate back onto the tab's own older entry (still holding `SELECT 1`).
        const older_entry = JSON.parse(JSON.stringify(r.sandbox.history.state));
        vm.runInContext("window.onpopstate({ type: 'popstate', isTrusted: true, state: " +
            JSON.stringify(older_entry) + " })", r.sandbox);
        await sleep(100);
        check('popstate-keeps-draft', 'the older entry does not clobber the newer unrun draft',
            vm.runInContext("getActiveTab().query", r.sandbox) === 'SELECT 2',
            vm.runInContext("getActiveTab().query", r.sandbox));
    }

    /// Guard (Back/Forward between mismatched implicit accounts): an entry stamped with implicit user
    /// `alice` cannot import its `database=` into a visit that has learned `bob` for the same empty
    /// user field — and it must not keep `bob`'s selection either, otherwise the entry's restored
    /// query would run against a database selected for a different entry. The control entry of the
    /// live account proves the gate does restore a matching entry's `database=`.
    {
        const origin = new URL(base).origin;
        const q = 'DELETE FROM target WHERE id = 1';
        const hash = Buffer.from(q, 'utf8').toString('base64');
        const r = await runScenario(js, {
            href: base + '?tab=Report',
            historyState: null,
            seedTabs: [
                { id: 't8', title: 'Report', query: q, params: {}, result: null, lastSavedQuery: q },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t8'], tabSeq: 8, tabTitleSeq: 2 },
            learnImplicitUser: 'bob',
        });
        const navigate = (implicit_user, database) => {
            const state = { tabId: 't8', tabName: 'Report', query: q, params: {}, result: null,
                connectionServer: origin, connectionUser: '', connectionImplicitUser: implicit_user };
            r.sandbox.location._apply(base + '?tab=Report&database=' + database + '#' + hash);
            r.sandbox.history.state = state;
            vm.runInContext(`window.onpopstate({ isTrusted: true, state: ${JSON.stringify(state)} })`, r.sandbox);
        };
        navigate('bob', 'bob_db');
        await sleep(50);
        check('popstate-implicit-account-database', "an entry of the live implicit account restores its database",
            vm.runInContext('selected_database', r.sandbox) === 'bob_db',
            vm.runInContext('selected_database', r.sandbox));
        navigate('alice', 'alice_db');
        await sleep(50);
        check('popstate-implicit-account-database', "an entry of another implicit account clears the previous selection",
            vm.runInContext('selected_database', r.sandbox) === null,
            vm.runInContext('selected_database', r.sandbox));
    }

    /// Contract (closing the active tab folds its draft into its own entry): a later Back that
    /// recreates the closed tab from `history.state` must restore the draft, not the stale text the
    /// last run left in the entry.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't7', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
                { id: 't8', title: 'Other', query: 'SELECT 8', params: {}, result: null, lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't7', tabOrder: ['t7', 't8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        vm.runInContext(
            "query_area.value = 'SELECT 2';" +
            "onQueryInput({ type: 'input', isTrusted: true });",
            r.sandbox);
        await sleep(50);
        const closed_id = vm.runInContext("activeTabId", r.sandbox);
        vm.runInContext("closeTab(activeTabId)", r.sandbox);
        /// Snapshot the entry the fold produced before the activation of the neighbouring tab
        /// replaces `history.state` with its own.
        const closed_entry = JSON.parse(JSON.stringify(r.sandbox.history.state));
        await sleep(100);
        /// `closeTab` folds the draft into the ACTIVE tab's entry before removing it, so the entry
        /// that was current at the moment of the close records `SELECT 2`, not the stale `SELECT 1`.
        check('close-folds-draft', "the closed tab's own entry carried the draft at close time",
            closed_entry && closed_entry.tabId === closed_id && closed_entry.query === 'SELECT 2',
            closed_entry);
        /// Back onto the closed tab's entry recreates it; it must come back with the draft.
        vm.runInContext("window.onpopstate({ type: 'popstate', isTrusted: true, state: " +
            JSON.stringify(closed_entry) +
            " })", r.sandbox);
        await sleep(100);
        check('close-folds-draft', 'Back recreates the closed tab with the draft',
            vm.runInContext("tabs.some(t => t.query === 'SELECT 2')", r.sandbox),
            vm.runInContext("JSON.stringify(tabs.map(t => t.query))", r.sandbox));
    }

    /// Guard (dirty-startup Format): clicking "Format" while the saved workspace is still loading
    /// is a user action on the live editor. It must mark the bootstrap workspace dirty before its
    /// server round-trip (`runScenario` asserts that `duringLoad` did), otherwise reconciliation can
    /// activate the saved tab and the formatted text is discarded as stale when the response arrives.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            openDelayMs: 30,
            duringLoad: (sandbox) => {
                vm.runInContext(
                    "query_area.value = 'select 999';" +
                    "format_button.dispatchEvent({ type: 'click', isTrusted: true });",
                    sandbox);
            },
            seedTabs: [
                { id: 't8', title: 'Report', query: 'SELECT 1', params: {}, result: null, lastSavedQuery: 'SELECT 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t8'], tabSeq: 8, tabTitleSeq: 2 },
        });
        check('dirty-startup-format', 'reconciliation keeps the live editor text the Format click was sent for',
            vm.runInContext("query_area.value", r.sandbox) === 'select 999',
            vm.runInContext("query_area.value", r.sandbox));
    }

    /// Guard (Format across a connection change): the result of a `formatQuery` request sent to the
    /// previous server/user must not replace the editor text once the connection has changed, even
    /// though the tab and the text are the same. The control run (no connection change) proves the
    /// stubbed round-trip does apply the result.
    /// The stubbed server "formats" each statement (`param_q<N>`) by upper-casing it and returns it
    /// as `f<N>`, like `SELECT formatQuery({q0:String}) AS f0, ...` does.
    const formatScenario = async (config) => {
        const r = await runScenario(js, Object.assign({
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't8', title: 'Report', query: 'select 1', params: {}, result: null, lastSavedQuery: 'select 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't8', tabOrder: ['t8'], tabSeq: 8, tabTitleSeq: 2 },
        }, config));
        const query_area = r.sandbox.document.getElementById('query');
        r.sandbox.document.execCommand = (command, show_ui, text) => {
            query_area.value = text;
            return true;
        };
        /// `requests` collects the statements of every request sent; `error` makes the stubbed
        /// server answer with an exception, as for a syntax error in one of the statements.
        const formatWith = async (text, during_request, { error = false, wait_ms = 50 } = {}) => {
            let respond;
            const responded = new Promise(resolve => { respond = resolve; });
            const requests = [];
            r.sandbox.fetch = async (url, init) => {
                const statements = [];
                for (let i = 0; init.body.has(`param_q${i}`); ++i) statements.push(init.body.get(`param_q${i}`));
                requests.push(statements);
                await responded;
                const row = {};
                statements.forEach((statement, i) => { row[`f${i}`] = statement.toUpperCase(); });
                return {
                    ok: !error,
                    status: error ? 400 : 200,
                    headers: { get: () => null },
                    text: async () => 'Code: 62. DB::Exception: Syntax error',
                    json: async () => ({ data: [row] }),
                };
            };
            vm.runInContext("query_area.value = " + JSON.stringify(text) + ";" +
                "format_button.dispatchEvent({ type: 'click', isTrusted: true });", r.sandbox);
            during_request();
            respond();
            await sleep(wait_ms);
            return { text: query_area.value, requests };
        };
        return { r, formatWith };
    };

    {
        const { formatWith } = await formatScenario({});
        const control = await formatWith('select 1', () => {});
        check('format-connection-change', 'the Format result is applied when the connection is unchanged',
            control.text === 'SELECT 1', control.text);
    }
    {
        const { r, formatWith } = await formatScenario({});
        const switched = await formatWith('select 1', () => {
            vm.runInContext("user_elem.value = 'other_user';" +
                "user_elem.dispatchEvent({ type: 'input', isTrusted: true });", r.sandbox);
        });
        check('format-connection-change', 'the Format result for the previous connection is discarded',
            switched.text === 'select 1', switched.text);
    }

    /// Guard (Format of several statements): every statement is formatted separately and replaced
    /// in place; the delimiters, whitespace and comments between the statements are kept as is.
    {
        const { formatWith } = await formatScenario({});
        const multi = await formatWith('select 1;\n-- comment; not a delimiter\nselect 2 ;  ', () => {});
        check('format-multi-statement', 'each statement is sent separately, without delimiters and comments',
            JSON.stringify(multi.requests) === JSON.stringify([['select 1', 'select 2']]), multi.requests);
        check('format-multi-statement', 'each statement is replaced in place',
            multi.text === 'SELECT 1;\n-- comment; not a delimiter\nSELECT 2 ;  ', multi.text);

        /// All or nothing: an error in any statement leaves the whole editor text unchanged.
        const failed = await formatWith('select 1; selec 2', () => {}, { error: true });
        check('format-multi-statement', 'an error in one statement leaves the editor unchanged',
            failed.text === 'select 1; selec 2', failed.text);

        /// The lexer stops at an unterminated string literal or comment: the remainder must still be
        /// sent (for the server to report the error), not silently dropped while the valid prefix
        /// is formatted.
        const unterminated = await formatWith("select 1; select 2 'unterminated", () => {});
        check('format-multi-statement', 'the text after a lexer error is sent with the last statement',
            JSON.stringify(unterminated.requests) === JSON.stringify([['select 1', "select 2 'unterminated"]]),
            unterminated.requests);
        const only_comment = await formatWith('select 1; /* unterminated', () => {});
        check('format-multi-statement', 'an unterminated comment after the last delimiter is sent as a statement',
            JSON.stringify(only_comment.requests) === JSON.stringify([['select 1', '/* unterminated']]),
            only_comment.requests);

        /// A leading byte order mark is whitespace for the lexer, so it stays outside the statements,
        /// but it is a part of the text: the statement offsets must account for it, or the
        /// statements are cut short (`\uFEFFselect ` instead of `select 1`).
        const bom = await formatWith('\uFEFFselect 1;', () => {});
        check('format-multi-statement', 'a leading BOM does not shift the statement boundaries',
            JSON.stringify(bom.requests) === JSON.stringify([['select 1']]), bom.requests);
        check('format-multi-statement', 'a leading BOM is kept in the editor',
            bom.text === '\uFEFFSELECT 1;', bom.text);
        const bom_multi = await formatWith('\uFEFFselect 1; select 2;', () => {});
        check('format-multi-statement', 'a leading BOM does not shift the boundaries of later statements',
            JSON.stringify(bom_multi.requests) === JSON.stringify([['select 1', 'select 2']]),
            bom_multi.requests);
    }

    /// Guard (Format across a connection change during the lexer load): the first click loads the
    /// lexer before the request is built; a connection selected meanwhile must not receive the
    /// text the click was made for.
    {
        const { r, formatWith } = await formatScenario({ wasmInstantiateDelayMs: 1000 });
        check('format-connection-change-lexer-load', 'the lexer module is still loading when the scenario acts',
            vm.runInContext('typeof lexer_module', r.sandbox) === 'undefined',
            vm.runInContext('typeof lexer_module', r.sandbox));
        const switched = await formatWith('select 1', () => {
            vm.runInContext("user_elem.value = 'other_user';" +
                "user_elem.dispatchEvent({ type: 'input', isTrusted: true });", r.sandbox);
        }, { wait_ms: 1500 });
        check('format-connection-change-lexer-load', 'no request is sent for the previous connection',
            switched.requests.length === 0, switched.requests);
        check('format-connection-change-lexer-load', 'the editor text is unchanged',
            switched.text === 'select 1', switched.text);
    }

    /// Guard (implicit account of a `run=1` link): a link of an implicit run carries the account it ran
    /// as (`implicit_user`) instead of naming it as `user`, which a proxy-authenticated server would
    /// reject. The startup auto-run proceeds only once the server confirms that a request without a
    /// user is authenticated as that account; otherwise the query stays in the editor and the URL
    /// loses `run=1`.
    for (const [server_user, expect_run] of [['alice', true], ['bob', false]]) {
        const q = 'SELECT 7';
        const probes = [];
        let runs = 0;
        const r = await runScenario(js, {
            href: base + '?run=1&implicit_user=alice#' + Buffer.from(q, 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
            afterBoot: (sandbox) => {
                sandbox.postAll = async () => { ++runs; };
                sandbox.fetch = async (url, options) => {
                    probes.push({ url: String(url), body: options && options.body });
                    return {
                        ok: true,
                        status: 200,
                        headers: { get: () => null },
                        text: async () => '',
                        json: async () => ({ v: 'test', t: 0, u: server_user }),
                    };
                };
            },
        });
        await sleep(50);
        const what = expect_run ? 'the confirmed implicit account' : 'another implicit account';
        check('run-link-implicit-user', `the server is asked which account an empty user is (${what})`,
            probes.some(p => String(p.body).includes('currentUser()') && !/[?&]user=/.test(p.url)), probes);
        check('run-link-implicit-user', `the query is auto-run only for ${expect_run ? 'it' : 'the linked account'} (${what})`,
            runs === (expect_run ? 1 : 0), runs);
        if (!expect_run) {
            check('run-link-implicit-user', 'the refused link no longer carries run=1',
                new URL(r.sandbox.location.href).searchParams.get('run') === null, r.sandbox.location.href);
            check('run-link-implicit-user', 'the query stays in the editor',
                vm.runInContext('query_area.value', r.sandbox) === q, vm.runInContext('query_area.value', r.sandbox));
        }
    }

    /// Guard (silent password-manager refill before a `run=1` link of an implicit run): the password
    /// manager may fill the user field with a saved login without an `input` event, so nothing cancels
    /// the deferred auto-run. The query runs only when that explicit user is the linked account;
    /// a refill of another login leaves the query in the editor and drops `run=1`. A matching name is
    /// not enough: a handler configured with its own user (`handler.user`) ignores the `user`
    /// parameter and authenticates every request as that user, so the query runs only once the
    /// server confirms that the request with the refilled login is authenticated as the linked
    /// account. A server that cannot be asked refuses the auto-run as well.
    for (const [refilled_user, server_user, expect_run, what] of [
        ['alice', 'alice', true, 'refilled with the linked account'],
        ['bob', 'bob', false, 'refilled with another account'],
        ['alice', 'bob', false, 'refilled with the linked account, authenticated as the user of the handler'],
        ['alice', null, false, 'refilled with the linked account, the server does not answer'],
    ]) {
        const q = 'DELETE FROM target WHERE id = 1';
        const run_users = [];
        const probes = [];
        const r = await runScenario(js, {
            href: base + '?run=1&implicit_user=alice#' + Buffer.from(q, 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
            afterBoot: (sandbox) => {
                vm.runInContext(`user_elem.value = ${JSON.stringify(refilled_user)};`, sandbox);
                sandbox.postAll = async () => { run_users.push(vm.runInContext('user_elem.value', sandbox)); };
                sandbox.fetch = async (url, options) => {
                    probes.push({ url: String(url), body: options && options.body });
                    return {
                        ok: server_user !== null,
                        status: server_user !== null ? 200 : 503,
                        headers: { get: () => null },
                        text: async () => '',
                        json: async () => ({ v: 'test', t: 0, u: server_user }),
                    };
                };
            },
        });
        await sleep(50);
        check('run-link-silent-refill', `the query is auto-run only as the linked account (${what})`,
            JSON.stringify(run_users) === JSON.stringify(expect_run ? ['alice'] : []), run_users);
        if (refilled_user === 'alice') {
            check('run-link-silent-refill', `the server is asked which account the refilled login is (${what})`,
                probes.some(p => String(p.body).includes('currentUser()') && /[?&]user=alice(&|$)/.test(p.url)), probes);
        }
        if (!expect_run) {
            check('run-link-silent-refill', `the refused link no longer carries run=1 (${what})`,
                new URL(r.sandbox.location.href).searchParams.get('run') === null, r.sandbox.location.href);
            check('run-link-silent-refill', `the query stays in the editor (${what})`,
                vm.runInContext('query_area.value', r.sandbox) === q, vm.runInContext('query_area.value', r.sandbox));
        }
    }

    /// Guard (silent refill of an obsolete password before a `run=1` link of an implicit run): the
    /// password manager may refill the linked account together with an old password although the
    /// login is remembered as passwordless. The launch drops such a password
    /// (`dropAutofilledStalePassword`), so the verification of the refilled login must drop it too,
    /// or the server rejects the old password and the auto-run is refused although the launch would
    /// authenticate. A password of a login not remembered as passwordless is kept and verified.
    for (const [remembered_passwordless, expect_run, what] of [
        [true, true, 'the login is remembered as passwordless'],
        [false, false, 'the login is not remembered as passwordless'],
    ]) {
        const q = 'SELECT 7';
        const run_passwords = [];
        const probes = [];
        const r = await runScenario(js, {
            href: base + '?run=1&implicit_user=alice#' + Buffer.from(q, 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
            autofillDetection: true,
            afterBoot: (sandbox) => {
                vm.runInContext(`
                    user_elem.value = 'alice';
                    password_elem.value = 'old';
                    password_elem.matches = (selector) => selector === ':autofill';
                    if (${remembered_passwordless})
                        localStorage.setItem(PASSWORDLESS_LOGINS_KEY, JSON.stringify([passwordlessLoginKey(url_elem.value, 'alice')]));
                `, sandbox);
                sandbox.postAll = async () => { run_passwords.push(vm.runInContext('password_elem.value', sandbox)); };
                sandbox.fetch = async (url, options) => {
                    probes.push({ url: String(url), body: options && options.body });
                    /// The server accepts alice only without a password.
                    const accepted = !/[?&]password=/.test(String(url));
                    return {
                        ok: accepted,
                        status: accepted ? 200 : 403,
                        headers: { get: () => null },
                        text: async () => '',
                        json: async () => ({ v: 'test', t: 0, u: 'alice' }),
                    };
                };
            },
        });
        await sleep(50);
        const verifications = probes.filter(p => String(p.body).includes('currentUser()') && /[?&]user=alice(&|$)/.test(p.url));
        check('run-link-stale-password-refill', `the refilled login is verified (${what})`,
            verifications.length > 0, probes);
        check('run-link-stale-password-refill', `the verification sends the password only if the launch keeps it (${what})`,
            verifications.every(p => /[?&]password=/.test(p.url) === !remembered_passwordless), verifications);
        check('run-link-stale-password-refill', `the query is auto-run only when the verification authenticates (${what})`,
            JSON.stringify(run_passwords) === JSON.stringify(expect_run ? [''] : []), run_passwords);
        if (!expect_run) {
            check('run-link-stale-password-refill', `the refused link no longer carries run=1 (${what})`,
                new URL(r.sandbox.location.href).searchParams.get('run') === null, r.sandbox.location.href);
        }
    }

    /// Guard (cancellation while the refilled login is verified): the verification of a matching
    /// refill is asynchronous, so an action that cancels a deferred auto-run while it is pending
    /// must cancel the auto-run once the server answers, as for the implicit account below.
    for (const [interaction, act] of [
        ['none', () => {}],
        ['database', (sandbox) => vm.runInContext("commitSelectedDatabase('changed_by_user')", sandbox)],
    ]) {
        const probes = [];
        let respond;
        const responded = new Promise(resolve => { respond = resolve; });
        let runs = 0;
        const r = await runScenario(js, {
            href: base + '?run=1&implicit_user=alice&database=original#' + Buffer.from('SELECT 7', 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
            afterBoot: (sandbox) => {
                vm.runInContext("user_elem.value = 'alice';", sandbox);
                sandbox.postAll = async () => { ++runs; };
                sandbox.fetch = async (url, options) => {
                    const is_probe = String(options && options.body).includes('currentUser()');
                    if (is_probe) {
                        probes.push(String(url));
                        await responded;
                    }
                    return {
                        ok: is_probe,
                        status: is_probe ? 200 : 503,
                        headers: { get: () => null },
                        text: async () => '',
                        json: async () => ({ v: 'test', t: 0, u: 'alice' }),
                    };
                };
            },
        });
        for (let i = 0; i < 100 && !probes.length; ++i) await sleep(10);
        check('run-link-silent-refill-cancel', `the server is asked which account the refilled login is (${interaction})`,
            probes.some(url => /[?&]user=alice(&|$)/.test(url)), probes);
        act(r.sandbox);
        await sleep(20);
        respond();
        await sleep(50);
        check('run-link-silent-refill-cancel', `the query is auto-run only without an interaction (${interaction})`,
            runs === (interaction === 'none' ? 1 : 0), runs);
    }

    /// Guard (cancellation while the implicit account is asked): an action that cancels a deferred
    /// auto-run (a database selection) or a run of the user (here one that has already completed,
    /// which bumps `tab.reqNum`) while the probe is pending must cancel the auto-run once the probe
    /// answers, although the connection, the tab and the query are unchanged. The control case
    /// proves the delayed probe alone does not cancel it.
    for (const [interaction, act] of [
        ['none', () => {}],
        ['database', (sandbox) => vm.runInContext("commitSelectedDatabase('changed_by_user')", sandbox)],
        ['completed-run', (sandbox) => vm.runInContext('++getActiveTab().reqNum', sandbox)],
        /// A switch to another, already materialized notebook cell with the same query but another
        /// parameter value keeps the tab, the query text and `tab.reqNum`, and once bootstrap has
        /// settled it cancels nothing else when both cells hold matching completed results (their
        /// history writes keep `run=1` and `deferred_run_cancelled` false).
        ['cell-switch', (sandbox) => vm.runInContext(`{
            const tab = getActiveTab();
            const completed = (params) => ({ ran: true, query: query_area.value, params, database: selected_database,
                url: url_elem.value, user: '', implicitUser: implicitUserStamp(url_elem.value, user_elem.value) });
            captureActiveTab();
            tab.result = completed(Object.assign({}, tab.params));
            const other = makeQueryCell(query_area.value, { p: '2' });
            other.tab = tab;
            other.materialized = true;
            other.result = completed({ p: '2' });
            tab.cells.push(other);
            /// As after a run of the \`run=1\` link, whose entries stay auto-runnable.
            tab.runnableUrl = true;
            globalThis.cell_switch_done = setActiveCell(tab, other.id);
        }`, sandbox)],
    ]) {
        const q = 'DELETE FROM target WHERE id = {p:UInt64}';
        const probes = [];
        let respond;
        const responded = new Promise(resolve => { respond = resolve; });
        let runs = 0;
        const r = await runScenario(js, {
            href: base + '?run=1&implicit_user=alice&database=original&param_p=1#' + Buffer.from(q, 'utf8').toString('base64'),
            historyState: null,
            seedTabs: [],
            seedMeta: null,
            afterBoot: (sandbox) => {
                sandbox.postAll = async () => { ++runs; };
                sandbox.fetch = async (url, options) => {
                    const is_probe = String(options && options.body).includes('currentUser()');
                    if (is_probe) {
                        probes.push(String(url));
                        await responded;
                    }
                    return {
                        ok: is_probe,
                        status: is_probe ? 200 : 503,
                        headers: { get: () => null },
                        text: async () => '',
                        json: async () => ({ v: 'test', t: 0, u: 'alice' }),
                    };
                };
            },
        });
        for (let i = 0; i < 100 && !probes.length; ++i) await sleep(10);
        check('run-link-delayed-probe', `the server is asked which account an empty user is (${interaction})`,
            probes.length > 0, probes);
        act(r.sandbox);
        await sleep(20);
        if (interaction === 'cell-switch')
        {
            await vm.runInContext('cell_switch_done', r.sandbox);
        }
        if (interaction === 'cell-switch')
            check('run-link-delayed-probe', 'the cell switch leaves the tab, query, run generation and cancellation flags unchanged',
                vm.runInContext("query_area.value === " + JSON.stringify(q) + " && getActiveTab().reqNum === 0 && !deferred_run_cancelled && !bootstrap_dirty", r.sandbox),
                vm.runInContext('JSON.stringify([query_area.value, getActiveTab().reqNum, deferred_run_cancelled, bootstrap_dirty])', r.sandbox));
        respond();
        await sleep(50);
        check('run-link-delayed-probe', `the query is auto-run only without an interaction (${interaction})`,
            runs === (interaction === 'none' ? 1 : 0), runs);
    }

    /// Guard (Download of an implicit result while its account is asked): a restored implicit result
    /// whose account this visit has not learned waits for the server (`replayConnectionUser`). A tab or
    /// connection switch meanwhile replaces the live password and the `last_*_for_download` state;
    /// the submitted request must still carry the query, password, database, shape and parameters
    /// taken when Download was clicked, all for the server of that result.
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't9', title: 'Report', query: 'select 1', params: {}, result: null, lastSavedQuery: 'select 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't9', tabOrder: ['t9'], tabSeq: 9, tabTitleSeq: 2 },
        });
        const probes = [];
        let respond;
        const responded = new Promise(resolve => { respond = resolve; });
        r.sandbox.fetch = async (url, options) => {
            const is_probe = String(options && options.body).includes('currentUser()');
            if (is_probe) {
                probes.push(String(url));
                await responded;
            }
            return {
                ok: is_probe,
                status: is_probe ? 200 : 503,
                headers: { get: () => null },
                text: async () => '',
                json: async () => ({ v: 'test', t: 0, u: 'alice' }),
            };
        };
        const forms = [];
        const create_element = r.sandbox.document.createElement;
        r.sandbox.document.createElement = (tag) => {
            const el = create_element(tag);
            if (String(tag).toLowerCase() === 'form') {
                el.submit = () => {
                    const input = (el.children || []).find(c => c.name === 'query');
                    forms.push({ action: el.action, query: input && input.value });
                };
            }
            return el;
        };
        vm.runInContext(`
            last_url_for_download = 'http://a:8123/';
            last_user_for_download = '';
            last_implicit_user_for_download = 'alice';
            last_query_for_download = 'SELECT a';
            last_database_for_download = 'db_a';
            last_shape_for_download = '&shape=a';
            last_params_for_download = { p: 'a' };
            password_elem.value = 'secret_a';
            document.getElementById('download-format').value = 'CSV';
            document.getElementById('download-button').dispatchEvent({ type: 'click', isTrusted: true });
        `, r.sandbox);
        for (let i = 0; i < 100 && !probes.length; ++i) await sleep(10);
        check('download-snapshot', 'the account of the implicit result is asked from its server',
            probes.length === 1 && probes[0].startsWith('http://a:8123/?') && probes[0].includes('password=secret_a'), probes);
        vm.runInContext(`
            last_url_for_download = 'http://b:8123/';
            last_user_for_download = 'bob';
            last_query_for_download = 'SELECT b';
            last_database_for_download = 'db_b';
            last_shape_for_download = '&shape=b';
            last_params_for_download.p = 'b';
            password_elem.value = 'secret_b';
        `, r.sandbox);
        respond();
        await sleep(50);
        const form = forms[0];
        check('download-snapshot', 'the download is submitted once', forms.length === 1, forms);
        if (form) {
            const action = form.action;
            check('download-snapshot', 'to the server of the result, as the empty user',
                action.startsWith('http://a:8123/?') && !/[?&]user=/.test(action), action);
            check('download-snapshot', 'with the password, database, shape and parameters taken at the click',
                action.includes('&password=secret_a') && action.includes('&database=db_a') && action.includes('&shape=a')
                    && action.includes('&param_p=a') && !/secret_b|db_b|shape=b|param_p=b/.test(action), action);
            check('download-snapshot', 'and the query taken at the click', form.query === 'SELECT a', form.query);
        }
    }

    /// Guard (Download of an implicit result with no password): the export is a form submission, which
    /// cannot suppress the HTTP Basic login the browser may have cached for the origin, and with neither
    /// `user` nor `password` the server would authenticate it as that login instead of the implicit
    /// account the verification confirmed. The submitted request carries an explicit empty `password`
    /// (preferred by the server over the header) once that exact request has been verified as the
    /// recorded account; a verification that fails refuses the export.
    for (const outcome of ['verified', 'failed']) {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't11', title: 'Report', query: 'select 1', params: {}, result: null, lastSavedQuery: 'select 1' },
            ],
            seedMeta: { key: 'state', activeTabId: 't11', tabOrder: ['t11'], tabSeq: 11, tabTitleSeq: 2 },
        });
        const probes = [];
        r.sandbox.fetch = async (url, options) => {
            const is_probe = String(options && options.body).includes('currentUser()');
            const pinned = /[?&]password=(&|$)/.test(String(url));
            if (is_probe) probes.push({ url: String(url), authorization: options.headers && options.headers.Authorization });
            const ok = is_probe && (outcome === 'verified' || !pinned);
            return {
                ok,
                status: ok ? 200 : 503,
                headers: { get: () => null },
                text: async () => '',
                json: async () => ({ v: 'test', t: 0, u: 'alice' }),
            };
        };
        const forms = [];
        let alerts = 0;
        r.sandbox.alert = () => { ++alerts; };
        const create_element = r.sandbox.document.createElement;
        r.sandbox.document.createElement = (tag) => {
            const el = create_element(tag);
            if (String(tag).toLowerCase() === 'form') el.submit = () => { forms.push(el.action); };
            return el;
        };
        vm.runInContext(`
            last_url_for_download = 'http://a:8123/';
            last_user_for_download = '';
            last_implicit_user_for_download = 'alice';
            last_query_for_download = 'SELECT a';
            last_database_for_download = '';
            last_shape_for_download = '';
            last_params_for_download = {};
            password_elem.value = '';
            document.getElementById('download-format').value = 'CSV';
            document.getElementById('download-button').dispatchEvent({ type: 'click', isTrusted: true });
        `, r.sandbox);
        for (let i = 0; i < 100 && !forms.length && !alerts; ++i) await sleep(10);
        const pinned_probes = probes.filter(p => /[?&]password=(&|$)/.test(p.url));
        check('download-cached-basic', `the request the export sends is verified first (${outcome})`,
            pinned_probes.length === 1 && pinned_probes[0].authorization === 'never', probes);
        if (outcome === 'verified') {
            const action = forms[0] || '';
            check('download-cached-basic', 'the export is submitted once, with an empty password and no user',
                forms.length === 1 && /[?&]password=(&|$)/.test(action) && !/[?&]user=/.test(action), forms);
        } else {
            check('download-cached-basic', 'a failed verification refuses the export', forms.length === 0 && alerts === 1,
                { forms, alerts });
        }
    }

    /// Guard (implicit-user probes never take the query slot of a run): a probe is an ordinary query
    /// of the same user, so with `max_concurrent_queries_for_user = 1` it would make the query of a
    /// concurrent run fail with `TOO_MANY_SIMULTANEOUS_QUERIES`. A probe started by the bookkeeping of
    /// another request (`rememberAuthenticationOutcome`, as after the database panel) holds the query
    /// of a Run back until it settles, and a probe wanted while the query of a Run is in flight waits
    /// for it to finish. The admission is per server, not per connection: a probe started for one
    /// HTTP session (`session_id=a`) also holds back the Run of another one (`session_id=b`).
    for (const order of ['probe-first', 'run-first', 'probe-first-other-session']) {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't10', title: 'Report', query: 'SELECT 7', params: {}, result: null, lastSavedQuery: 'SELECT 7' },
            ],
            seedMeta: { key: 'state', activeTabId: 't10', tabOrder: ['t10'], tabSeq: 10, tabTitleSeq: 2 },
        });
        const events = [];
        const holds = { probe: null, query: null };
        const release = { probe: null, query: null };
        for (const kind of ['probe', 'query'])
            holds[kind] = new Promise(resolve => { release[kind] = resolve; });
        r.sandbox.fetch = async (url, options) => {
            const body = String(options && options.body);
            const kind = body.includes('currentUser()') ? 'probe' : body.includes('SELECT 7') ? 'query' : null;
            if (kind) {
                events.push(kind + ':start');
                await holds[kind];
                events.push(kind + ':end');
            }
            return {
                ok: kind === 'probe',
                status: kind === 'probe' ? 200 : 503,
                headers: { get: () => null },
                text: async () => '',
                json: async () => ({ v: 'test', t: 0, u: 'alice' }),
            };
        };
        const remember = () => vm.runInContext(`
            user_elem.value = '';
            password_elem.value = '';
            rememberAuthenticationOutcome({ ok: true, status: 200, headers: { get: () => null } }, url_elem.value, '', '');
        `, r.sandbox);
        const wait_for = async (event) => { for (let i = 0; i < 100 && !events.includes(event); ++i) await sleep(10); };
        if (order === 'probe-first' || order === 'probe-first-other-session') {
            const other_session = order === 'probe-first-other-session';
            const origin = new URL(base).origin;
            if (other_session) vm.runInContext(`url_elem.value = ${JSON.stringify(origin + '/?session_id=a')};`, r.sandbox);
            remember();
            await wait_for('probe:start');
            if (other_session) vm.runInContext(`url_elem.value = ${JSON.stringify(origin + '/?session_id=b')};`, r.sandbox);
            vm.runInContext("query_area.value = 'SELECT 7'; postAll();", r.sandbox);
            await sleep(50);
            const what = other_session ? 'the query of a Run in another HTTP session' : 'the query of the Run';
            check('probe-admission', what + ' is held back while the probe is in flight',
                !events.includes('query:start'), events);
            release.probe();
            release.query();
            await wait_for('query:end');
            check('probe-admission', 'and is sent once the probe has settled',
                events.indexOf('query:start') > events.indexOf('probe:end'), events);
        } else {
            vm.runInContext("query_area.value = 'SELECT 7'; postAll();", r.sandbox);
            await wait_for('query:start');
            remember();
            await sleep(50);
            check('probe-admission', 'the probe waits while the query of a Run is in flight',
                !events.includes('probe:start'), events);
            release.query();
            release.probe();
            await wait_for('probe:end');
            check('probe-admission', 'and is sent once the query has finished',
                events.indexOf('probe:start') > events.indexOf('query:end'), events);
        }
    }

    /// Guard (a stalled probe never disables the runs): the probe that holds the queries of the runs
    /// back has a bounded lifetime, and a run stopped while it waits for the probe stops waiting. A run
    /// that is stopped while held back settles at once without sending its query, and the next run is
    /// held back only until the probe is aborted by its timeout (`IMPLICIT_USER_PROBE_TIMEOUT_MS`).
    {
        const r = await runScenario(js, {
            href: base,
            historyState: null,
            seedTabs: [
                { id: 't11', title: 'Report', query: 'SELECT 8', params: {}, result: null, lastSavedQuery: 'SELECT 8' },
            ],
            seedMeta: { key: 'state', activeTabId: 't11', tabOrder: ['t11'], tabSeq: 11, tabTitleSeq: 2 },
        });
        const events = [];
        r.sandbox.fetch = async (url, options) => {
            const body = String(options && options.body);
            const kind = body.includes('currentUser()') ? 'probe' : body.includes('SELECT 8') ? 'query' : null;
            const signal = options && options.signal;
            /// Like the browser: an aborted request is not sent and rejects with `AbortError`.
            const abort_error = () => Object.assign(new Error('The operation was aborted.'), { name: 'AbortError' });
            if (signal && signal.aborted) {
                if (kind) events.push(kind + ':not-sent');
                throw abort_error();
            }
            if (kind) events.push(kind + ':start');
            if (kind === 'probe') {
                /// The probe stalls until it is aborted, or forever if it cannot be.
                await new Promise((resolve, reject) => signal && signal.addEventListener('abort', () => {
                    events.push('probe:aborted');
                    reject(abort_error());
                }, { once: true }));
            }
            return {
                ok: false,
                status: 503,
                headers: { get: () => null },
                text: async () => '',
                json: async () => ({}),
            };
        };
        const wait_for = async (event, ms = 1000) => { for (let i = 0; i < ms / 10 && !events.includes(event); ++i) await sleep(10); };
        vm.runInContext(`
            user_elem.value = '';
            password_elem.value = '';
            rememberAuthenticationOutcome({ ok: true, status: 200, headers: { get: () => null } }, url_elem.value, '', '');
        `, r.sandbox);
        await wait_for('probe:start');
        vm.runInContext("query_area.value = 'SELECT 8'; globalThis.first_run = postAll();", r.sandbox);
        await sleep(50);
        vm.runInContext('cancel()', r.sandbox);
        const first_settled = await Promise.race([
            vm.runInContext('first_run', r.sandbox).then(() => true, () => true),
            sleep(1000).then(() => false)]);
        check('probe-admission-cancel', 'a run stopped while held back by a stalled probe settles at once',
            first_settled && !events.includes('probe:aborted'), events);
        check('probe-admission-cancel', 'without sending its query', !events.includes('query:start'), events);
        vm.runInContext("postAll();", r.sandbox);
        await sleep(50);
        check('probe-admission-cancel', 'the next run is held back while the probe is in flight',
            !events.includes('query:start'), events);
        await wait_for('query:start', 10000);
        check('probe-admission-cancel', 'and is sent once the stalled probe is aborted by its timeout',
            events.includes('probe:aborted') && events.indexOf('query:start') > events.indexOf('probe:aborted'), events);
    }

    if (failures) {
        console.log(`${failures} check(s) FAILED`);
        process.exit(1);
    }
    console.log('All scenarios passed');
}

main().catch((e) => {
    console.log('HARNESS ERROR: ' + (e && e.stack || e));
    process.exit(1);
});
