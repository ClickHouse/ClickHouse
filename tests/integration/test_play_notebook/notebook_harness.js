#!/usr/bin/env node
/// Executable regression harness for the `/play` NOTEBOOK mode: several query / text cells in one
/// tab, the shared run row docked under one of them, and the per-cell display state.
///
/// Runs the REAL script extracted from the served `play.html` inside a Node `vm` context with a
/// stubbed browser environment (DOM elements, `history`, `location`, `localStorage` and a small
/// functional in-memory IndexedDB fake), then drives the notebook the way the UI does and asserts
/// where the state lands. It covers the contracts a grep of the page cannot check:
///   * the shared Logs / Metrics toggles and the logo follow the cell the run row is DOCKED under
///     (`chromeCell`) - the RUNNING cell while a run is in flight - not the cell the editor moved to;
///   * color modes and pinned columns are per CELL: a toggle in one cell persists onto that cell's
///     own result snapshot (so it survives a reload) and does not rewrite another cell's state,
///     while the several result tables of one cell's "Run all" share one object;
///   * Markdown link/image targets: relative targets are allowed, schemes other than
///     `http`/`https`/`mailto` and protocol-relative `//host` are not.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine),
/// against the `/play` page served by a real ClickHouse server. Can also be run standalone
/// against a checkout for development: node notebook_harness.js programs/server/play.html
///
/// Usage: node notebook_harness.js <path-or-url-of-play.html>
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
        startProfileTraces(requested) {
            /// Ordinary snapshots initialize this lifecycle; profiler rendering needs the real element.
            if (requested) throw new Error('Notebook result stub cannot render profile traces');
            el._flame_requested = false;
        },
        abandonProfileTraces() {},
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
        expandSingleValueIfNeeded() {},
        _changeTableLayout() {},
        finalizeFailedTable() {},
        start() {},
        finish() {},
        clearBar() {},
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

function makeContext({ href, historyState, seedTabs, seedMeta, openDelayMs, wasmInstantiateDelayMs, disableWasm }) {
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
            userAgent: 'play-notebook-harness',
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
        URL, URLSearchParams,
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

/// Wait until the saves a post-startup interaction started have landed - the debounced `persist`
/// (400 ms) if one is pending, or the immediate one a notebook change writes (`saveNow`, which
/// takes over a pending debounce) - then read back what they wrote. Used by the scenarios that
/// assert what a reload would find in `IndexedDB`.
async function waitForNextPersist(r) {
    const deadline = Date.now() + 5000;
    while (vm.runInContext('save_timer', r.sandbox) !== null) {
        if (Date.now() > deadline) throw new Error('timed out waiting for the debounced persist');
        await sleep(25);
    }
    await sleep(25);
    return [...r.stores.get('tabs').data.values()];
}

/// The page keeps the current query in the URL hash as base64 (see `toBase64`/`fromBase64`);
/// decode it here to assert which cell's query the URL claims.
function fromBase64Node(hash) {
    try { return Buffer.from(decodeURIComponent(hash), 'base64').toString('utf8'); }
    catch (e) { return null; }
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

/// Evaluate an expression inside the page's realm and bring the result back as plain data.
function evalJSON(sandbox, expr) {
    return JSON.parse(vm.runInContext(`JSON.stringify((() => { ${expr} })())`, sandbox));
}

/// Same, for a scenario that has to let the page's own awaits (an editor restore, a debounce)
/// run: the expression body may use `await`, and the promise it returns is awaited here.
async function evalJSONAsync(sandbox, expr) {
    return JSON.parse(await vm.runInContext(`(async () => { ${expr} })().then(JSON.stringify)`, sandbox));
}

async function main() {
    const src = process.argv[2];
    if (!src) {
        console.error('usage: node notebook_harness.js <path-or-url-of-play.html>');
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

    /// Contract 1: the shared run row - its Logs / Metrics toggles and the logo - describes the
    /// cell it is DOCKED under. While a run is in flight that is the RUNNING cell, so moving the
    /// editor to another cell mid-run must not retarget the toggles at the newly active cell nor
    /// regrow the idle logo over a running (multi-query) row. Once the run is over the row goes
    /// back to following the active cell.
    {
        const scenario = 'chrome-follows-running-cell';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            /// Two query cells; \`addCell\` hands the editor to the new one.
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            tab.activeCellId = b.id;
            a.view = 'result'; b.view = 'result';
            /// A "Run all" in cell A hides the logo for A only (see \`postMulti\`).
            a.logoVisible = false; b.logoVisible = true;
            tab.inFlight = true; tab.runCell = a;
            progressEl.dispatchEvent(new CustomEvent('set-view', { detail: { view: 'logs' } }));
            syncActiveTabChrome();
            const running = { aView: a.view, bView: b.view, logo: logoEl.style.display };
            tab.inFlight = false; tab.runCell = null;
            progressEl.dispatchEvent(new CustomEvent('set-view', { detail: { view: 'metrics' } }));
            syncActiveTabChrome();
            const idle = { aView: a.view, bView: b.view, logo: logoEl.style.display };
            return { running, idle, cells: tab.cells.length };
        `);
        check(scenario, 'the notebook has two cells', out.cells === 2, out.cells);
        check(scenario, 'a mid-run view toggle acts on the running cell',
              out.running.aView === 'logs', out.running);
        check(scenario, 'the cell the editor moved to is not retargeted',
              out.running.bView === 'result', out.running);
        check(scenario, 'the logo stays hidden for the running cell',
              out.running.logo === 'none', out.running);
        check(scenario, 'after the run the toggles follow the active cell again',
              out.idle.bView === 'metrics' && out.idle.aView === 'logs', out.idle);
        check(scenario, 'after the run the logo follows the active cell again',
              out.idle.logo === 'block', out.idle);
    }

    /// Contract 2: color modes and pinned columns belong to ONE cell. A toggle made in a cell that
    /// is not the active one records onto THAT cell's result snapshot (which is what a reload
    /// reads back) and leaves the other cells alone; the URL and the history entry, which describe
    /// the active cell, are only re-stamped for a toggle made in the active cell.
    {
        const scenario = 'color-state-is-per-cell';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            tab.activeCellId = b.id;
            /// Both cells hold a result whose snapshot carried no explicit color state.
            /// B holds the shared editor, so its query lives in the editor until captureActiveTab
            /// folds it back - set it there, the way a user typing into the active cell would.
            a.query = 'SELECT 1 AS id';
            query_area.value = 'SELECT 2 AS id';
            a.result = { ok: true, data: null };
            b.result = { ok: true, data: null };

            /// A toggle in the NON-active cell A.
            a.colorModes['id'] = 'heatmap';
            a.pinnedColumns['id'] = true;
            persistColorModes(a);
            persistPinnedColumns(a);
            const after_a = {
                a_snapshot: a.result.color_modes,
                a_pins: a.result.pinned_columns,
                b_modes: { ...b.colorModes },
                b_snapshot_modes: b.result.color_modes ?? null,
                url: location.href,
                a_id: a.id, b_id: b.id,
                shared_with_element: a.resultEl ? a.resultEl._colorModes === a.colorModes : null,
                distinct_objects: a.colorModes !== b.colorModes,
            };

            /// A toggle in the ACTIVE cell B additionally re-stamps the URL and history entry.
            b.colorModes['value'] = 'bar';
            persistColorModes(b);
            const after_b = {
                url_modes: new URL(location.href).searchParams.get('color_modes'),
                b_snapshot: b.result.color_modes,
                a_untouched: { ...a.colorModes },
            };
            return { after_a, after_b };
        `);
        const a = out.after_a;
        check(scenario, "a non-active cell's toggle lands on its own snapshot",
              a.a_snapshot && a.a_snapshot.id === 'heatmap', a.a_snapshot);
        check(scenario, "a non-active cell's pin lands on its own snapshot",
              a.a_pins && a.a_pins.id === true, a.a_pins);
        check(scenario, 'the other cell keeps its own (empty) state',
              Object.keys(a.b_modes).length === 0 && a.b_snapshot_modes === null, a);
        check(scenario, 'the cells hold distinct state objects', a.distinct_objects === true, a);
        check(scenario, "the cell's result element shares the cell's object",
              a.shared_with_element === true, a);
        check(scenario, 'the URL is not re-stamped from a non-active cell',
              !/color_modes|pinned_columns/.test(a.url), a.url);
        const b = out.after_b;
        check(scenario, "the active cell's toggle re-stamps the URL",
              b.url_modes === JSON.stringify({ value: 'bar' }), b.url_modes);
        check(scenario, "the active cell's toggle lands on its own snapshot",
              b.b_snapshot && b.b_snapshot.value === 'bar', b.b_snapshot);
        check(scenario, "it does not rewrite the other cell's state",
              b.a_untouched && b.a_untouched.id === 'heatmap' && !b.a_untouched.value, b.a_untouched);

        /// The real persistence round-trip: wait for the debounced `persist` the toggles scheduled,
        /// then boot a FRESH page whose IndexedDB holds exactly those records and read back what
        /// `deserializeCells` rehydrated. A snapshot that is written but not restored - or restored
        /// onto the wrong cell - only shows up here.
        const records = await waitForNextPersist(r);
        const meta = r.stores.get('meta').data.get('state') || null;
        check(scenario, 'the workspace was persisted', records.length === 1, records.length);
        const reloaded = await runScenario(js, { href: base, seedTabs: records, seedMeta: meta });
        const back = evalJSON(reloaded.sandbox, `
            const tab = getActiveTab();
            const [a, b] = tab.cells;
            return {
                cells: tab.cells.length,
                a_modes: { ...a.colorModes }, a_pins: { ...a.pinnedColumns },
                b_modes: { ...b.colorModes }, b_pins: { ...b.pinnedColumns },
                a_query: a.query, b_query: b.query,
                distinct_objects: a.colorModes !== b.colorModes,
            };
        `);
        check(scenario, 'the reloaded page rebuilds the notebook', back.cells === 2, back);
        check(scenario, 'the reload restores the cells in order',
              back.a_query === 'SELECT 1 AS id' && back.b_query === 'SELECT 2 AS id', back);
        check(scenario, "the reload restores the toggled cell's color mode",
              back.a_modes.id === 'heatmap', back.a_modes);
        check(scenario, "the reload restores the toggled cell's pin",
              back.a_pins.id === true, back.a_pins);
        check(scenario, 'the reload restores the active cell\'s own color mode',
              back.b_modes.value === 'bar', back.b_modes);
        check(scenario, 'the reload does not leak one cell\'s state onto the other',
              back.b_modes.id === undefined && Object.keys(back.b_pins).length === 0
              && back.a_modes.value === undefined, back);
        check(scenario, 'the reloaded cells hold distinct state objects',
              back.distinct_objects === true, back);
    }

    /// Contract 3: a text cell's Markdown may link to ordinary relative targets of the page, while
    /// anything naming a scheme other than `http`/`https`/`mailto` - and a protocol-relative
    /// `//host`, which is another origin rather than a relative target - is left unrendered.
    {
        const scenario = 'markdown-relative-links';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const allowed = ['guide.md', 'images/pic.png', '?q=1', '#section', '/absolute',
                             './rel', '../up', 'a/b/c.md?x=1#f', 'https://clickhouse.com/',
                             'mailto:x@example.com'];
            const rejected = ['javascript:alert(1)', 'JavaScript:alert(1)', 'data:text/html,<b>',
                              'vbscript:msgbox', '//evil.example.com/x', '\\u0000javascript:alert(1)'];
            return {
                allowed: allowed.filter(u => safeMarkdownUrl(u) !== u),
                rejected: rejected.filter(u => safeMarkdownUrl(u) !== ''),
                link: renderMarkdown('[guide](guide.md)'),
                image: renderMarkdown('![pic](images/pic.png)'),
                query: renderMarkdown('[search](?q=1)'),
                script: renderMarkdown('[x](javascript:alert(1))'),
                protocol_relative: renderMarkdown('[x](//evil.example.com/x)'),
            };
        `);
        check(scenario, 'relative targets are allowed', out.allowed.length === 0, out.allowed);
        check(scenario, 'other schemes are rejected', out.rejected.length === 0, out.rejected);
        check(scenario, 'a relative link renders', out.link.includes('href="guide.md"'), out.link);
        check(scenario, 'a relative image renders', out.image.includes('src="images/pic.png"'), out.image);
        check(scenario, 'a query-only link renders', out.query.includes('href="?q=1"'), out.query);
        check(scenario, 'a javascript: link does not render',
              !out.script.includes('<a href'), out.script);
        check(scenario, 'a protocol-relative link does not render',
              !out.protocol_relative.includes('<a href'), out.protocol_relative);
    }

    /// Contract 3b: the other half of the Markdown safety contract. A text cell's rendered output is
    /// inserted with `innerHTML`, so the renderer must emit the source's own HTML as TEXT: nothing a
    /// notebook author (or whoever shared the workspace URL that seeded the cell) writes may become
    /// DOM. `safeMarkdownUrl` covers only the targets the renderer itself puts into attributes;
    /// raw tags, raw attributes and raw entities are covered here.
    {
        const scenario = 'markdown-escapes-raw-html';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const cases = {
                script: '<script>alert(1)</' + 'script>',
                img_onerror: '<img src=x onerror=alert(1)>',
                iframe: '<iframe src="https://evil.example.com/"></iframe>',
                svg_onload: '<svg onload=alert(1)></svg>',
                style: '<style>body{display:none}</style>',
                in_heading: '# <b>bold</b> heading',
                in_quote: '> <img src=x onerror=alert(1)>',
                in_list: '- <script>alert(1)</' + 'script>',
                in_emphasis: '*<b>x</b>*',
                in_code: '\\u0060<b>x</b>\\u0060',
                in_link_text: '[<b>x</b>](guide.md)',
                comment: '<!-- <img src=x onerror=alert(1)> -->',
                attr_break: '[x](guide.md")onerror="alert(1))',
                entity: '&lt;script&gt; &amp; &#60;b&#62;',
            };
            const rendered = {};
            for (const [k, v] of Object.entries(cases)) rendered[k] = renderMarkdown(v);
            /// The cell's own render path (what the page actually inserts), not just the function.
            const tab = getActiveTab();
            addCell(tab, 'text', tab.cells.length);
            const text_cell = tab.cells[tab.cells.length - 1];
            text_cell.text = '<img src=x onerror=alert(1)>\\n\\n<script>alert(1)</' + 'script>';
            text_cell.editing = false;
            renderTextCell(tab, text_cell);
            /// The DOM fake's querySelector is a stub, so walk the cell's own subtree for the
            /// rendered-Markdown view the page inserted (matching on className, which is how the
            /// page sets it).
            const findByClass = (el, cls) => {
                if (!el) return null;
                if (String(el.className || '').split(/\\s+/).includes(cls)) return el;
                for (const child of (el.children || [])) {
                    const hit = findByClass(child, cls);
                    if (hit) return hit;
                }
                return null;
            };
            const view = findByClass(text_cell.el, 'cell-text-view');
            return { rendered, cell_html: view ? view.innerHTML : null };
        `);
        const rd = out.rendered;
        /// No case may produce a tag the source asked for: every '<' of the source must have been
        /// escaped, so the only '<' left in the output are the renderer's own tags.
        const dangerous = /<\s*\/?\s*(script|img|iframe|svg|style)\b/i;
        for (const [name, html] of Object.entries(rd)) {
            check(scenario, 'raw HTML in ' + name + ' is not emitted as DOM',
                  !dangerous.test(html), html);
        }
        check(scenario, 'a raw script tag is shown as text',
              rd.script.includes('&lt;script&gt;'), rd.script);
        check(scenario, 'a raw event-handler attribute is shown as text',
              rd.img_onerror.includes('&lt;img src=x onerror=alert(1)&gt;'), rd.img_onerror);
        check(scenario, 'raw HTML inside a heading is shown as text',
              rd.in_heading.includes('&lt;b&gt;bold&lt;/b&gt;'), rd.in_heading);
        check(scenario, 'raw HTML inside a block quote is shown as text',
              rd.in_quote.includes('&lt;img'), rd.in_quote);
        check(scenario, 'raw HTML inside a list item is shown as text',
              rd.in_list.includes('&lt;script&gt;'), rd.in_list);
        check(scenario, 'raw HTML inside emphasis is shown as text',
              rd.in_emphasis.includes('&lt;b&gt;') && rd.in_emphasis.includes('<em>'), rd.in_emphasis);
        check(scenario, 'raw HTML inside inline code is shown as text',
              rd.in_code.includes('&lt;b&gt;') && rd.in_code.includes('<code>'), rd.in_code);
        check(scenario, 'raw HTML inside a link label is shown as text',
              rd.in_link_text.includes('&lt;b&gt;') && rd.in_link_text.includes('href="guide.md"'),
              rd.in_link_text);
        check(scenario, 'an HTML comment is shown as text, not a comment node',
              rd.comment.includes('&lt;!--'), rd.comment);
        /// A crafted link target must not be able to close the renderer's own href attribute and
        /// add one of its own (see `escapeAttr`).
        const anchor_tag = (/<a\s[^>]*>/.exec(rd.attr_break) || [''])[0];
        check(scenario, 'a link target cannot break out of its attribute',
              anchor_tag !== '' && !/onerror/i.test(anchor_tag)
              && anchor_tag.includes('href="guide.md&quot;"'), anchor_tag);
        /// Escaping runs once: an author writing an entity sees the entity, not a double escape.
        check(scenario, 'source entities are escaped once, not twice',
              rd.entity.includes('&amp;lt;script&amp;gt;') && !rd.entity.includes('&amp;amp;lt;'),
              rd.entity);
        check(scenario, 'the rendered text cell inserts no raw tag',
              out.cell_html !== null && !dangerous.test(out.cell_html)
              && out.cell_html.includes('&lt;img') && out.cell_html.includes('&lt;script&gt;'),
              out.cell_html);
        /// A code span is stashed before the image and link rules run, so its quotes must still be
        /// escaped when it ends up inside one of their attribute values - as must the quotes of an
        /// image placed in a link target.
        const in_attribute = evalJSON(r.sandbox, `
            const cases = {
                image_alt: '![x\\u0060" onerror=alert(1) x="\\u0060](missing.png)',
                image_url: '![x](a.png\\u0060"onerror=alert(1)//\\u0060)',
                link_url: '[x](https://e.com/\\u0060"onmouseover=alert(1) x="\\u0060)',
                image_in_link_url: '[x](![y](onmouseover=alert\\u00601\\u0060))',
                code_in_alt: '![the \\u0060foo\\u0060 fn](pic.png)',
            };
            const rendered = {};
            for (const [k, v] of Object.entries(cases)) rendered[k] = renderMarkdown(v);
            return rendered;
        `);
        check(scenario, 'a code span in an image alt cannot break out of the attribute',
              in_attribute.image_alt
              === '<p><img src="missing.png" alt="x<code>&quot; onerror=alert(1) x=&quot;</code>"></p>',
              in_attribute.image_alt);
        check(scenario, 'a code span in an image target cannot break out of the attribute',
              in_attribute.image_url === '<p><img src="a.png<code>&quot;onerror=alert(1)//</code>" alt="x"></p>',
              in_attribute.image_url);
        check(scenario, 'a code span in a link target cannot break out of the attribute',
              in_attribute.link_url === '<p><a href="https://e.com/<code>&quot;onmouseover=alert(1) x=&quot;</code>"'
              + ' target="_blank" rel="noopener noreferrer">x</a></p>',
              in_attribute.link_url);
        check(scenario, 'an image in a link target cannot break out of the attribute',
              in_attribute.image_in_link_url === '<p><a href="<img src=&quot;onmouseover=alert<code>1</code>&quot;'
              + ' alt=&quot;y&quot;>" target="_blank" rel="noopener noreferrer">x</a></p>',
              in_attribute.image_in_link_url);
        check(scenario, 'an image whose alt holds a code span still renders',
              in_attribute.code_in_alt === '<p><img src="pic.png" alt="the <code>foo</code> fn"></p>',
              in_attribute.code_in_alt);
    }

    /// Contract 3a: block structure of the Markdown renderer. A block quote ends at the first
    /// line that does not itself start with '>', and a fenced code block only closes on a fence
    /// of the same character that is at least as long as the opener - so a longer fence can show
    /// a shorter one inside a code block.
    {
        const scenario = 'markdown-block-boundaries';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            return {
                quote_then_text: renderMarkdown('> quoted\\nnot quoted'),
                quote_two_lines: renderMarkdown('> first\\n> second\\nafter'),
                long_fence: renderMarkdown('\\u0060\\u0060\\u0060\\u0060\\n\\u0060\\u0060\\u0060\\n\\u0060\\u0060\\u0060\\u0060'),
                tilde_fence: renderMarkdown('~~~~\\n~~~\\n~~~~'),
                fence_trailing_text: renderMarkdown('\\u0060\\u0060\\u0060\\ncode\\n\\u0060\\u0060\\u0060'),
            };
        `);
        check(scenario, 'a quote ends at the first non-quoted line',
              out.quote_then_text.includes('quoted</p></blockquote>')
              && !out.quote_then_text.match(/<blockquote>[\s\S]*not quoted[\s\S]*<\/blockquote>/),
              out.quote_then_text);
        check(scenario, 'the non-quoted line becomes its own paragraph',
              out.quote_then_text.includes('<p>not quoted</p>'), out.quote_then_text);
        check(scenario, 'consecutive quoted lines stay one quote',
              (out.quote_two_lines.match(/<blockquote>/g) || []).length === 1
              && out.quote_two_lines.match(/<blockquote>[\s\S]*first[\s\S]*second[\s\S]*<\/blockquote>/)
              && !out.quote_two_lines.match(/<blockquote>[\s\S]*after[\s\S]*<\/blockquote>/),
              out.quote_two_lines);
        check(scenario, 'a longer backtick fence shows a shorter one inside',
              (out.long_fence.match(/<pre>/g) || []).length === 1
              && out.long_fence.includes('<pre><code>\`\`\`</code></pre>'),
              out.long_fence);
        check(scenario, 'a longer tilde fence shows a shorter one inside',
              (out.tilde_fence.match(/<pre>/g) || []).length === 1
              && out.tilde_fence.includes('<pre><code>~~~</code></pre>'),
              out.tilde_fence);
        check(scenario, 'an equal-length fence still closes the block',
              out.fence_trailing_text.includes('<pre><code>code</code></pre>'),
              out.fence_trailing_text);
    }

    /// Contract 3c: the notebook STRUCTURE itself - the primary user behavior of this mode.
    /// Inserting a cell at a position, moving one up or down, deleting one, and having the editor
    /// hand over to a neighbour are the operations everything else in a notebook rests on, and the
    /// ordered list they produce has to survive the write to IndexedDB and the next page load
    /// (`serializeCell` -> `deserializeCells`). Driven through the real commands - `addCell`,
    /// `moveCell`, `deleteCell` - then persisted and rebooted from the saved records, so a
    /// regression in cell ordering, in the type of a restored cell, or in per-tab notebook
    /// isolation cannot stay green.
    {
        const scenario = 'notebook-structure-round-trip';
        const r = await runScenario(js, { href: base });
        const built = await evalJSONAsync(r.sandbox, `
            const settle = () => new Promise(res => setTimeout(res, 30));
            /// Every command hands the editor over asynchronously, and a cell's own query is only
            /// read back from the shared editor by captureActiveTab - so type into the editor after
            /// the handover has settled, and fold it in before reading the notebook's shape.
            const shape = (tab) => {
                captureActiveTab();
                return tab.cells.map(c => c.type + ':' + (c.type === 'text' ? c.text : c.query));
            };
            const tab = getActiveTab();
            /// The bootstrap tab holds a single query cell; give it a query through the editor,
            /// the way the user would.
            query_area.value = 'SELECT 1';

            /// Append a query cell, then a text cell, then INSERT one in the middle (index 1).
            addCell(tab, 'query', tab.cells.length);
            await settle();
            query_area.value = 'SELECT 2';
            addCell(tab, 'text', tab.cells.length);
            await settle();
            tab.cells[2].text = 'notes';
            addCell(tab, 'query', 1);
            await settle();
            query_area.value = 'SELECT middle';
            const after_insert = shape(tab);

            /// Move the text cell up one position, then the first cell down one.
            moveCell(tab, tab.cells[3], -1);
            const after_move_up = shape(tab);
            moveCell(tab, tab.cells[0], 1);
            const after_move_down = shape(tab);

            /// Delete a cell that is NOT the active one, then the active one - which must hand the
            /// editor to a remaining QUERY cell (never to the text cell).
            const active_before = activeCell(tab).id;
            const victim = tab.cells.find(c => c.id !== active_before && c.type === 'query');
            deleteCell(tab, victim);
            await settle();
            const after_delete = shape(tab);
            const still_active = activeCell(tab).id === active_before;
            deleteCell(tab, activeCell(tab));
            await settle();
            const after_delete_active = shape(tab);
            const handover = activeCell(tab);

            /// Duplicating the tab copies the WHOLE notebook, and the copy is then independent:
            /// the structure is per tab.
            duplicateTab(tab.id);
            await settle();
            const other = getActiveTab();
            const duplicated_shape = shape(other);
            addCell(other, 'text', other.cells.length);
            await settle();
            /// Typed into the new cell's editor, whose input handler schedules the save.
            const typed = other.cells[other.cells.length - 1];
            typed.textarea.value = 'other tab';
            typed.textarea.dispatchEvent(new Event('input'));
            const other_shape = shape(other);
            const first_shape = shape(tab);
            const shared_cells = tab.cells.some(c => other.cells.includes(c));

            return { after_insert, after_move_up, after_move_down, after_delete,
                     after_delete_active, still_active,
                     handover_type: handover ? handover.type : null,
                     duplicated_shape, other_shape, first_shape, shared_cells,
                     tabs: tabs.length,
                     active_tab_is_other: activeTabId === other.id };
        `);
        check(scenario, 'a cell is inserted at the requested position',
              JSON.stringify(built.after_insert)
                  === JSON.stringify(['query:SELECT 1', 'query:SELECT middle', 'query:SELECT 2', 'text:notes']),
              built.after_insert);
        check(scenario, 'moving a cell up reorders the notebook',
              JSON.stringify(built.after_move_up)
                  === JSON.stringify(['query:SELECT 1', 'query:SELECT middle', 'text:notes', 'query:SELECT 2']),
              built.after_move_up);
        check(scenario, 'moving a cell down reorders the notebook',
              JSON.stringify(built.after_move_down)
                  === JSON.stringify(['query:SELECT middle', 'query:SELECT 1', 'text:notes', 'query:SELECT 2']),
              built.after_move_down);
        check(scenario, 'deleting an inactive cell leaves the editor where it was',
              built.still_active === true, built);
        check(scenario, 'deleting an inactive cell removes exactly that cell',
              built.after_delete.length === 3 && !built.after_delete.includes('query:SELECT 1'),
              built.after_delete);
        check(scenario, 'deleting the active cell hands the editor to a query cell',
              built.handover_type === 'query', built);
        check(scenario, 'duplicating the tab copies the whole notebook',
              JSON.stringify(built.duplicated_shape) === JSON.stringify(built.after_delete_active),
              { got: built.duplicated_shape, expected: built.after_delete_active });
        check(scenario, 'the copy holds its own cell objects',
              built.shared_cells === false, built.shared_cells);
        check(scenario, 'the copy grows its own notebook',
              JSON.stringify(built.other_shape)
                  === JSON.stringify(built.duplicated_shape.concat(['text:other tab'])),
              built.other_shape);
        check(scenario, "the first tab's notebook is untouched by the copy",
              JSON.stringify(built.first_shape) === JSON.stringify(built.after_delete_active),
              { first: built.first_shape, expected: built.after_delete_active });

        /// The round trip: the debounced `persist` the commands scheduled, then a FRESH page whose
        /// IndexedDB holds only those records.
        const records = await waitForNextPersist(r);
        const meta = r.stores.get('meta').data.get('state') || null;
        check(scenario, 'both notebooks are persisted', records.length === 2, records.length);
        const reloaded = await runScenario(js, { href: base, seedTabs: records, seedMeta: meta });
        const back = evalJSON(reloaded.sandbox, `
            const shape = (tab) => tab.cells.map(c => c.type + ':' + (c.type === 'text' ? c.text : c.query));
            return {
                tabs: tabs.length,
                shapes: tabs.map(shape),
                active_is_query: tabs.map(t => { const c = activeCell(t); return c ? c.type : null; }),
                /// Distinct cells, each wired back to its own tab.
                ids_unique: new Set(tabs.flatMap(t => t.cells.map(c => t.id + '/' + c.id))).size
                            === tabs.reduce((n, t) => n + t.cells.length, 0),
                owners_ok: tabs.every(t => t.cells.every(c => c.tab === t)),
            };
        `);
        check(scenario, 'the reload restores both notebooks', back.tabs === 2, back);
        check(scenario, "the reload restores the first tab's cell order",
              JSON.stringify(back.shapes[0]) === JSON.stringify(built.first_shape),
              { got: back.shapes[0], expected: built.first_shape });
        check(scenario, "the reload restores the second tab's cell order",
              JSON.stringify(back.shapes[1]) === JSON.stringify(built.other_shape),
              { got: back.shapes[1], expected: built.other_shape });
        check(scenario, 'the reload gives every tab a query cell for the editor',
              back.active_is_query.every(t => t === 'query'), back.active_is_query);
        check(scenario, 'the restored cells are distinct and owned by their tab',
              back.ids_unique === true && back.owners_ok === true, back);
    }

    /// Contract 4: stopping a run AFTER the editor moved to another cell repaints the shared row
    /// from the newly active cell right away. `cancelTabRun` goes through `abortTabQuery`, which
    /// forgets `tab.runCell` before `endFlight` decides how to repaint - the stopped cell must be
    /// handed through explicitly, or the row stays painted with the stopped cell's cleared state
    /// under the active cell until some later activation.
    {
        const scenario = 'stop-after-editor-moved-repaints-chrome';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            tab.activeCellId = b.id;
            a.view = 'result'; b.view = 'result';
            /// Cell A's (multi-query) run hid the logo for A; B has an idle result showing it,
            /// with the finished stats its own run left ("7 rows in result").
            a.logoVisible = false; b.logoVisible = true;
            b.progressPhase = 'done';
            b.finalStats = { rowCount: 7, elapsedNs: 1000, incomplete: false };
            tab.inFlight = true; tab.runCell = a;
            a.progressPhase = 'running';
            syncActiveTabChrome();
            const running = { logo: logoEl.style.display };
            /// What the shared widget is told from here on: the stop must leave it showing B's
            /// stats, i.e. the last call must be the repaint of B's text, not a clear after it.
            const widget_log = [];
            progressEl.clear = () => widget_log.push('clear');
            progressEl.updateText = (rows) => widget_log.push('text:' + rows);
            /// The Run->Stop button, pressed while the editor is on B.
            cancelTabRun(tab);
            const stopped = {
                logo: logoEl.style.display,
                inFlight: tab.inFlight,
                runCell: tab.runCell,
                aPhase: a.progressPhase,
                widget_last: widget_log[widget_log.length - 1],
            };
            /// A view toggle right after the stop must act on B, not on the stopped A.
            progressEl.dispatchEvent(new CustomEvent('set-view', { detail: { view: 'logs' } }));
            return { running, stopped, aView: a.view, bView: b.view };
        `);
        check(scenario, 'while running the chrome follows the running cell',
              out.running.logo === 'none', out.running);
        check(scenario, 'the stop ends the flight',
              out.stopped.inFlight === false && out.stopped.runCell === null, out.stopped);
        check(scenario, "the stopped cell's progress state is reset",
              out.stopped.aPhase === 'idle', out.stopped);
        check(scenario, 'the shared row is repainted from the active cell immediately',
              out.stopped.logo === 'block', out.stopped);
        check(scenario, "the stop leaves the active cell's stats on the shared widget",
              out.stopped.widget_last === 'text:7', out.stopped);
        check(scenario, 'a toggle right after the stop acts on the active cell',
              out.bView === 'logs' && out.aView === 'result', { aView: out.aView, bView: out.bView });
    }

    /// Contract 3b: deleting the RUNNING cell while the editor is on another cell goes through the
    /// same stop path. `endFlight` repaints the shared row from the surviving active cell; the
    /// deletion must not clear the widget afterwards, or the active cell's stats vanish the moment
    /// the running cell is removed (the delete path never re-renders the row for a non-active
    /// deletion).
    {
        const scenario = 'delete-running-cell-keeps-active-chrome';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            tab.activeCellId = b.id;
            a.view = 'result'; b.view = 'result';
            a.logoVisible = false; b.logoVisible = true;
            b.progressPhase = 'done';
            b.finalStats = { rowCount: 7, elapsedNs: 1000, incomplete: false };
            tab.inFlight = true; tab.runCell = a;
            a.progressPhase = 'running';
            syncActiveTabChrome();
            const widget_log = [];
            progressEl.clear = () => widget_log.push('clear');
            progressEl.updateText = (rows) => widget_log.push('text:' + rows);
            /// The header's X on the running cell A, while the editor is on B.
            deleteCell(tab, a);
            return {
                cells: tab.cells.length,
                a_gone: !tab.cells.includes(a),
                inFlight: tab.inFlight,
                runCell: tab.runCell,
                active_is_b: activeCell(tab) === b,
                logo: logoEl.style.display,
                widget_last: widget_log[widget_log.length - 1],
                widget_log,
            };
        `);
        check(scenario, 'the running cell is deleted and its run ended',
              out.a_gone && out.cells === 1 && out.inFlight === false && out.runCell === null, out);
        check(scenario, 'the editor stays on the surviving cell', out.active_is_b, out);
        check(scenario, 'the shared row is repainted from the surviving cell', out.logo === 'block', out);
        check(scenario, "the deletion leaves the surviving cell's stats on the shared widget",
              out.widget_last === 'text:7', out.widget_log);
    }

    /// Contract 4a: the same contract as Contract 1, driven through the REAL notebook run path
    /// instead of hand-seeded state. `runCell` -> `postAll` -> `beginFlight` -> `postMulti` are the
    /// code that decides which cell owns the run and hides its logo, so a regression there (a
    /// `beginFlight` that stops recording `tab.runCell`, a `postMulti` that paints the active cell
    /// instead of its own) is only caught by letting them run. Only the transport boundary is
    /// replaced - `postImpl`, gated on a promise so the run stays IN FLIGHT while the editor moves
    /// to another cell - because a stream response cannot be built from this minimal DOM fake
    /// (the same technique as `run-all-framed-failure` in `image_preview_harness.js`).
    {
        const scenario = 'real-run-chrome-follows-running-cell';
        const r = await runScenario(js, { href: base });
        const out = await evalJSONAsync(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            /// The run starts from cell A, and a multi-statement editor takes the "Run all" path
            /// whose logo handling is per cell.
            await setActiveCell(tab, a.id);
            query_area.value = 'SELECT 1; SELECT 2';
            const sleep = (ms) => new Promise(res => setTimeout(res, ms));

            /// The transport, held open until this scenario releases it.
            let release = null;
            const gate = new Promise(res => { release = res; });
            const saved_post_impl = postImpl;
            const posted = [];
            postImpl = async (cell, req, query) => {
                posted.push(query);
                await gate;
                return { format: '', reply: '', response_ok: true, is_error: false,
                         is_table: false, is_raw: true, is_chart: false, is_image: false,
                         is_base64: false, is_truncated: false, framing_kind: '' };
            };

            runCell(tab, a);
            await sleep(60);
            /// What the real run wired up, with the editor still on A.
            const running = {
                inFlight: tab.inFlight,
                run_cell_is_a: tab.runCell === a,
                chrome_is_a: chromeCell(tab) === a,
                a_logo_hidden: a.logoVisible === false,
                logo: logoEl.style.display,
                statements: posted.length,
            };

            /// The editor moves to B mid-run - a real activation, not an assignment.
            const moved = await setActiveCell(tab, b.id);
            const after_move = {
                moved,
                active_is_b: activeCell(tab) === b,
                chrome_is_a: chromeCell(tab) === a,
                logo: logoEl.style.display,
            };
            /// A shared-row toggle now must still act on the RUNNING cell A.
            progressEl.dispatchEvent(new CustomEvent('set-view', { detail: { view: 'logs' } }));
            const toggled = { a_view: a.view, b_view: b.view };

            /// Let the run finish; the row goes back to following the active cell.
            release();
            await sleep(120);
            const idle = {
                inFlight: tab.inFlight,
                run_cell: tab.runCell,
                chrome_is_b: chromeCell(tab) === b,
                logo: logoEl.style.display,
            };
            postImpl = saved_post_impl;
            return { running, after_move, toggled, idle };
        `);
        check(scenario, 'the real run path enters flight', out.running.inFlight === true, out.running);
        check(scenario, 'the real run path records the cell it runs',
              out.running.run_cell_is_a === true, out.running);
        check(scenario, 'both statements of the "Run all" reach the transport',
              out.running.statements === 2, out.running);
        check(scenario, 'the real run hides the running cell\'s logo',
              out.running.a_logo_hidden === true && out.running.logo === 'none', out.running);
        check(scenario, 'the editor really moves to the other cell mid-run',
              out.after_move.moved === true && out.after_move.active_is_b === true, out.after_move);
        check(scenario, 'the chrome keeps following the running cell after the move',
              out.after_move.chrome_is_a === true && out.after_move.logo === 'none', out.after_move);
        check(scenario, 'a toggle after the move acts on the running cell',
              out.toggled.a_view === 'logs' && out.toggled.b_view === 'result', out.toggled);
        check(scenario, 'the run ends',
              out.idle.inFlight === false && out.idle.run_cell === null, out.idle);
        check(scenario, 'once idle the chrome follows the active cell',
              out.idle.chrome_is_b === true, out.idle);
    }

    /// Contract 4b: deleting the ACTIVE cell must re-own the history entry and the URL from the
    /// post-delete notebook. Both are read back as AUTHORITATIVE for the tab - `reconcileStartup`
    /// substitutes the URL query into the saved tab when it matches neither its query nor its
    /// `lastSavedQuery` (dropping the result with it), and `window.onpopstate` writes the entry's
    /// query into whatever cell is active - so an entry left describing the deleted cell resurrects
    /// its query in the surviving cell on the next reload or Back. The deletion must also not push
    /// a new entry: it is a structural change, not a navigation step.
    {
        const scenario = 'delete-active-cell-reowns-history';
        const r = await runScenario(js, { href: base });
        const built = await evalJSONAsync(r.sandbox, `
            const settle = () => new Promise(res => setTimeout(res, 30));
            const tab = getActiveTab();
            query_area.value = 'SELECT A';
            addCell(tab, 'query', tab.cells.length);
            await settle();
            query_area.value = 'SELECT B';
            captureActiveTab();
            const [a, b] = tab.cells;
            b.result = { ok: true, data: 'b-result' };
            /// Give the editor back to A and make the entry + URL authoritative for A's query.
            await setActiveCell(tab, a.id);
            await settle();
            writeHistoryEntry(tab);
            const before = { entry_query: history.state.query, entries: history.length,
                             hash: location.hash };

            deleteCell(tab, a);
            await settle();
            const after = { entry_query: history.state.query, entries: history.length,
                            hash: location.hash, url: location.href,
                            cell_id_is_b: history.state.cellId === b.id,
                            cells: tab.cells.length,
                            b_result: b.result ? b.result.data : null };
            return { before, after, entry: history.state };
        `);
        check(scenario, 'the entry described the deleted cell before the delete',
              built.before.entry_query === 'SELECT A', built.before);
        check(scenario, 'the delete re-owns the entry from the surviving cell',
              built.after.entry_query === 'SELECT B' && built.after.cell_id_is_b === true,
              built.after);
        check(scenario, 'the delete re-owns the URL hash',
              built.after.hash !== built.before.hash
              && fromBase64Node(built.after.hash.slice(1)) === 'SELECT B', built.after);
        check(scenario, 'the delete pushes no Back target',
              built.after.entries === built.before.entries, built.after);
        check(scenario, "the surviving cell's result is not dropped",
              built.after.b_result === 'b-result', built.after);

        /// A reload through the URL the page is left with must keep the surviving cell intact.
        const records = await waitForNextPersist(r);
        const meta = r.stores.get('meta').data.get('state') || null;
        const reloaded = await runScenario(js, { href: built.after.url, seedTabs: records, seedMeta: meta });
        const back = evalJSON(reloaded.sandbox, `
            const tab = getActiveTab();
            return {
                queries: tab.cells.map(c => c.query),
                results: tab.cells.map(c => (c.result && c.result.data) || null),
            };
        `);
        check(scenario, 'a reload keeps the surviving cell\'s query',
              JSON.stringify(back.queries) === JSON.stringify(['SELECT B']), back);
        check(scenario, 'a reload keeps the surviving cell\'s result',
              back.results[0] === 'b-result', back);

        /// A Back to the re-owned entry must restore the surviving cell, not the deleted query.
        const popped = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            window.onpopstate({ state: history.state });
            return { query: tab.query, cells: tab.cells.length };
        `);
        check(scenario, 'a Back to the re-owned entry restores the surviving cell',
              popped.query === 'SELECT B' && popped.cells === 1, popped);

        /// The last query cell is where the shared editor lives, so it cannot be deleted - the
        /// header disables the action, and `deleteCell` refuses it for any other caller. A notebook
        /// of text cells alone would have no query, no parameters and no result to describe.
        const r2 = await runScenario(js, { href: base });
        const guarded = await evalJSONAsync(r2.sandbox, `
            const settle = () => new Promise(res => setTimeout(res, 30));
            const tab = getActiveTab();
            query_area.value = 'SELECT ONLY';
            addCell(tab, 'text', tab.cells.length);
            await settle();
            tab.cells[1].text = 'notes';
            const only = tab.cells[0];
            await setActiveCell(tab, only.id);
            await settle();
            writeHistoryEntry(tab);
            /// Refused: the notebook keeps its single query cell.
            deleteCell(tab, only);
            await settle();
            const after_query = { shape: tab.cells.map(c => c.type), query: tab.query,
                                  active: tab.activeCellId === only.id };
            /// The text cell around it deletes normally, and that is not the active cell, so the
            /// entry keeps describing the query cell.
            deleteCell(tab, tab.cells[1]);
            await settle();
            return { after_query, shape: tab.cells.map(c => c.type),
                     entry_query: history.state.query, query: tab.query };
        `);
        check(scenario, 'the last query cell cannot be deleted',
              JSON.stringify(guarded.after_query.shape) === JSON.stringify(['query', 'text'])
              && guarded.after_query.query === 'SELECT ONLY'
              && guarded.after_query.active === true, guarded.after_query);
        check(scenario, 'a text cell beside it still deletes',
              JSON.stringify(guarded.shape) === JSON.stringify(['query'])
              && guarded.query === 'SELECT ONLY', guarded);
        check(scenario, 'deleting an inactive text cell leaves the entry alone',
              guarded.entry_query === 'SELECT ONLY', guarded);
    }

    /// Contract 5: a toggle in a non-active cell also refreshes that cell's serialized copy inside
    /// the CURRENT history entry. The entry's notebook (\`state.cells\`) is what Close tab + Back
    /// rebuilds the tab from, and \`closeTab\` does not refresh a background tab's entries - so
    /// without the in-place patch the toggle would be silently lost on that restore.
    {
        const scenario = 'history-entry-keeps-off-active-cell-state';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            tab.activeCellId = b.id;
            a.query = 'SELECT 1'; a.result = { ok: true, data: null };
            b.result = { ok: true, data: null };
            /// Write the entry the browser would hold before the user leaves via Back.
            writeHistoryEntry(tab);
            /// A color toggle and a pin in the VISIBLE, non-active cell A.
            a.colorModes['id'] = 'heatmap';
            persistColorModes(a);
            a.pinnedColumns['id'] = true;
            persistPinnedColumns(a);
            const entry = history.state;
            const a_copy = (entry.cells || []).find(c => c.id === a.id) || null;
            const b_copy = (entry.cells || []).find(c => c.id === b.id) || null;
            return {
                cells: (entry.cells || []).length,
                a_modes: (a_copy && a_copy.result && a_copy.result.color_modes) || null,
                a_pins: (a_copy && a_copy.result && a_copy.result.pinned_columns) || null,
                b_modes: (b_copy && b_copy.result && b_copy.result.color_modes) || null,
                url: location.href,
            };
        `);
        check(scenario, 'the entry carries the notebook', out.cells === 2, out.cells);
        check(scenario, "the entry's copy of the toggled cell carries the color mode",
              out.a_modes && out.a_modes.id === 'heatmap', out.a_modes);
        check(scenario, "the entry's copy of the toggled cell carries the pin",
              out.a_pins && out.a_pins.id === true, out.a_pins);
        check(scenario, "the other cell's copy is untouched",
              !out.b_modes || Object.keys(out.b_modes).length === 0, out.b_modes);
        check(scenario, 'the URL is still not re-stamped from a non-active cell',
              !/color_modes|pinned_columns/.test(out.url), out.url);
    }

    /// Contract 6: the history entry's notebook payload is bounded. Each cell's result snapshot is
    /// individually capped, so a LONG notebook would otherwise grow \`history.state\` linearly with
    /// the cell count until the browser rejects the write. Over the budget the largest snapshots
    /// are stripped (those cells restore query-only from the entry, like an oversized single
    /// result already does), and a write the browser still rejects degrades in place instead of
    /// throwing out of the run or tab operation that triggered it.
    {
        const scenario = 'history-payload-is-bounded';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            /// A notebook whose per-cell snapshots are each under the per-result cap while their
            /// sum is far over the notebook-wide budget.
            const chunk = 'x'.repeat(90000);
            for (let i = 0; i < 40; ++i) addCell(tab, 'query', tab.cells.length);
            for (const c of tab.cells) { c.query = 'SELECT 1'; c.result = { ok: true, data: chunk }; }
            writeHistoryEntry(tab);
            const entry = history.state;
            const kept = entry.cells.filter(c => c.result).length;
            const size = JSON.stringify(entry.cells).length;
            /// The live notebook (and through it IndexedDB) keeps every snapshot; only the entry
            /// is trimmed.
            const live = tab.cells.filter(c => c.result).length;

            /// A browser rejecting even the bounded entry: the write must degrade, not throw.
            const real_replace = history.replaceState.bind(history);
            let rejected = 0;
            history.replaceState = (st, title, url) => {
                if (st && st.cells && st.cells.some(c => c.result)) { ++rejected; throw new Error('quota'); }
                real_replace(st, title, url);
            };
            let threw = false;
            try { writeHistoryEntry(tab, null, true); } catch (e) { threw = true; }
            history.replaceState = real_replace;
            const degraded = history.state;
            return { cells: entry.cells.length, kept, size, live, threw, rejected,
                     degraded_results: degraded.cells.filter(c => c.result).length,
                     degraded_cells: degraded.cells.length,
                     degraded_query: degraded.cells[0] && degraded.cells[0].query };
        `);
        check(scenario, 'the entry still carries every cell', out.cells === 41, out.cells);
        check(scenario, 'the payload is bounded by the notebook budget', out.size <= 2100000, out.size);
        check(scenario, 'the snapshots that fit are kept', out.kept > 0 && out.kept < 41, out.kept);
        check(scenario, 'the trim strips snapshots only from the entry', out.live === 41, out.live);
        check(scenario, 'a rejected write degrades instead of throwing',
              out.threw === false && out.rejected > 0, out);
        check(scenario, 'the degraded entry keeps the notebook structure query-only',
              out.degraded_results === 0 && out.degraded_cells === 41 && out.degraded_query === 'SELECT 1',
              out);
    }

    /// Contract 6a: the entry budget covers the WHOLE cell payload, not just result snapshots. A
    /// text-heavy notebook (large Markdown, every result small or absent) must still produce a
    /// bounded entry; the trim strips results before it touches any text, cuts text largest first
    /// and only by the excess, never cuts a query, and keeps every cell. When the browser rejects
    /// even that, the degraded entry drops results and then text but keeps the structure and the
    /// queries, so Back can recreate a closed notebook with all of its cells instead of the active
    /// query alone.
    {
        const scenario = 'history-budget-covers-text';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const tab = getActiveTab();
            const budget = HISTORY_NOTEBOOK_BUDGET;
            /// 30 Markdown cells of 100k characters (3 MB in total) around one query cell whose
            /// result is small (and still goes first: results are re-runnable, text is not).
            for (let i = 0; i < 30; ++i) addCell(tab, 'text', tab.cells.length);
            const query_cell = tab.cells[0];
            query_cell.query = 'SELECT 1';
            query_cell.result = { ok: true, data: 'small' };
            const text_cells = tab.cells.filter(c => c.type === 'text');
            text_cells.forEach((c, i) => { c.text = String.fromCharCode(97 + (i % 26)).repeat(100000); });
            writeHistoryEntry(tab);
            const entry = history.state;
            const entry_texts = entry.cells.filter(c => c.type === 'text');
            const text_total = entry_texts.reduce((n, c) => n + c.text.length, 0);
            const heavy = {
                cells: entry.cells.length,
                types_kept: entry.cells.every((c, i) => c.type === tab.cells[i].type && c.id === tab.cells[i].id),
                size: JSON.stringify(entry.cells).length,
                query: entry.cells[0].query,
                result_kept: !!entry.cells[0].result,
                untouched_texts: entry_texts.filter(c => c.text.length === 100000).length,
                empty_texts: entry_texts.filter(c => c.text.length === 0).length,
                text_total,
                live_texts_intact: text_cells.every(c => c.text.length === 100000),
            };

            /// Results go first: with results large enough to push the payload over the budget and
            /// texts small enough to fit once they are gone, no text is touched.
            for (const c of text_cells) c.text = 'y'.repeat(1000);
            for (let i = 0; i < 25; ++i) addCell(tab, 'query', tab.cells.length);
            for (const c of tab.cells) if (c.type === 'query') { c.query = 'SELECT 2'; c.result = { ok: true, data: 'x'.repeat(90000) }; }
            writeHistoryEntry(tab);
            const mixed_entry = history.state;
            const mixed = {
                size: JSON.stringify(mixed_entry.cells).length,
                results_kept: mixed_entry.cells.filter(c => c.result).length,
                texts_intact: mixed_entry.cells.filter(c => c.type === 'text').every(c => c.text.length === 1000),
                queries_intact: mixed_entry.cells.filter(c => c.type === 'query').every(c => c.query === 'SELECT 2'),
            };

            /// The browser rejecting every entry that still carries text or results: the degraded
            /// entry keeps the structure and the queries.
            const real_replace = history.replaceState.bind(history);
            let rejected = 0;
            history.replaceState = (st, title, url) => {
                if (st && st.cells && st.cells.some(c => c.result || (c.type === 'text' && c.text))) { ++rejected; throw new Error('quota'); }
                real_replace(st, title, url);
            };
            let threw = false;
            try { writeHistoryEntry(tab, null, true); } catch (e) { threw = true; }
            history.replaceState = real_replace;
            const degraded_entry = history.state;
            const degraded = {
                threw, rejected,
                cells: degraded_entry.cells.length,
                types_kept: degraded_entry.cells.every((c, i) => c.type === tab.cells[i].type && c.id === tab.cells[i].id),
                queries_intact: degraded_entry.cells.filter(c => c.type === 'query').every(c => c.query === 'SELECT 2'),
                results: degraded_entry.cells.filter(c => c.result).length,
                texts: degraded_entry.cells.filter(c => c.type === 'text' && c.text).length,
            };
            return { budget, heavy, mixed, degraded, live_cells: tab.cells.length };
        `);
        const h = out.heavy;
        check(scenario, 'a text-heavy entry still carries every cell, in order', h.cells === 31 && h.types_kept, h);
        check(scenario, 'a text-heavy payload is bounded by the notebook budget', h.size <= out.budget + 5000, h.size);
        check(scenario, 'the query is kept in full, its result goes before any text',
              h.query === 'SELECT 1' && h.result_kept === false, h);
        check(scenario, 'text is cut largest first and only by the excess',
              h.untouched_texts > 0 && h.untouched_texts < 30 && h.text_total >= out.budget - 200000 && h.empty_texts < 30, h);
        check(scenario, 'the trim shortens text only in the entry', h.live_texts_intact, h);
        const m = out.mixed;
        check(scenario, 'results are stripped before any text is touched',
              m.size <= out.budget + 5000 && m.results_kept > 0 && m.results_kept < 26 && m.texts_intact && m.queries_intact, m);
        const d = out.degraded;
        check(scenario, 'a rejected text-heavy write degrades instead of throwing', d.threw === false && d.rejected > 0, d);
        check(scenario, 'the degraded entry keeps the structure and every query',
              d.cells === out.live_cells && d.types_kept && d.queries_intact && d.results === 0 && d.texts === 0, d);
    }

    /// Contract 7: a run started on a cell that does not hold the editor waits for the editor to
    /// move there, and that wait can be superseded - by another activation, a tab switch or another
    /// run. `setActiveCell` reports whether its activation completed and the cell is still on
    /// screen; a continuation that launched anyway would post the query of a background tab's cell
    /// into whatever tab the user switched to, i.e. run the wrong statement.
    {
        const scenario = 'superseded-activation-does-not-launch';
        const r = await runScenario(js, { href: base });
        const out = await evalJSONAsync(r.sandbox, `
            const tab = getActiveTab();
            addCell(tab, 'query', tab.cells.length);
            const [a, b] = tab.cells;
            const real_post_all = postAll;
            let launched = 0;
            postAll = () => { ++launched; };

            /// The editor is docked in B; the user clicks the header run of A and switches away
            /// while the restore is still awaiting - exactly what \`activateTab\` bumps
            /// \`activation_num\` for.
            tab.activeCellId = b.id;
            runCell(tab, a);
            ++activation_num;
            await new Promise(res => setTimeout(res, 50));
            const superseded = launched;

            /// The same click with nothing interfering does run.
            tab.activeCellId = b.id;
            runCell(tab, a);
            await new Promise(res => setTimeout(res, 50));
            const clean = launched;
            const active_after = activeCell(tab) === a;

            /// An activation that completes while its tab is no longer the one on screen is not a
            /// success either: nothing may be launched into the tab the user is looking at.
            tab.activeCellId = b.id;
            const real_active_tab = activeTabId;
            activeTabId = 'no-such-tab';
            let background_ok = null;
            try { background_ok = await setActiveCell(tab, a.id); } finally { activeTabId = real_active_tab; }

            postAll = real_post_all;
            return { superseded, clean, active_after, background_ok };
        `);
        check(scenario, 'a superseded activation launches nothing', out.superseded === 0, out);
        check(scenario, 'an uncontested run of an inactive cell still launches', out.clean === 1, out);
        check(scenario, 'the run happens with that cell holding the editor', out.active_after === true, out);
        check(scenario, 'activating a cell of a background tab does not report success',
              out.background_ok === false, out);
    }

    /// Contract 8: the editing backdrop and the renderer agree on where a fenced code block ends.
    /// `highlightMarkdown` paints the textarea underlay, so a fence it closes early highlights the
    /// rest of the cell as ordinary Markdown while `renderMarkdown` still shows it as code.
    {
        const scenario = 'markdown-edit-backdrop-fences';
        const r = await runScenario(js, { href: base });
        const out = evalJSON(r.sandbox, `
            const B = '\\u0060';
            return {
                long: highlightMarkdown(B.repeat(4) + '\\n' + B.repeat(3) + '\\nstill code\\n' + B.repeat(4) + '\\ndone'),
                equal: highlightMarkdown(B.repeat(3) + '\\ncode\\n' + B.repeat(3) + '\\ndone'),
                tilde: highlightMarkdown('~~~~\\n~~~\\nstill code\\n~~~~\\ndone'),
            };
        `);
        const code = (text) => '<span class="md-code">' + text + '</span>';
        check(scenario, 'a shorter fence inside a longer one stays code',
              out.long.includes(code('\u0060\u0060\u0060')), out.long);
        check(scenario, 'the lines after it stay code', out.long.includes(code('still code')), out.long);
        check(scenario, 'the equal-length fence ends the block',
              !out.long.includes(code('done')), out.long);
        check(scenario, 'a plain fence still opens and closes a block',
              out.equal.includes(code('code')) && !out.equal.includes(code('done')), out.equal);
        check(scenario, 'tilde fences follow the same rule',
              out.tilde.includes(code('~~~')) && out.tilde.includes(code('still code'))
              && !out.tilde.includes(code('done')), out.tilde);
    }

    /// Contract 9: a notebook change that keeps the active query cell - a Markdown cell added or
    /// edited, a cell moved, an inactive query cell deleted - survives a reload made right after it,
    /// before the debounced `persist`. No cell activation or run follows such a change, so nothing
    /// else records it: both `IndexedDB` (what a reload restores) and the current history entry
    /// (whose `cells` recreate the tab on Back/Forward) must be written at once. Each step below
    /// snapshots both well inside the 400 ms debounce and reboots a fresh page from the snapshot.
    {
        const scenario = 'notebook-change-survives-immediate-reload';
        const r = await runScenario(js, { href: base });
        const shapeExpr = "tab.cells.map(c => c.type + ':' + (c.type === 'text' ? c.text : c.query))";
        /// Two query cells to start from, persisted, so every step below begins from a saved state.
        await evalJSONAsync(r.sandbox, `
            const tab = getActiveTab();
            query_area.value = 'SELECT 1';
            addCell(tab, 'query', 1);
            await new Promise(res => setTimeout(res, 30));
            query_area.value = 'SELECT 2';
            captureActiveTab();
            return null;
        `);
        /// Past any debounce the setup armed, so each step starts from a settled, saved workspace.
        await sleep(500);

        const steps = [
            ['adding a Markdown cell', `addCell(tab, 'text', 0);`],
            ['editing a Markdown cell', `
                const cell = tab.cells.find(c => c.type === 'text');
                cell.editing = true;
                renderTextCell(tab, cell);
                cell.textarea.value = 'edited notes';
                cell.textarea.dispatchEvent(new Event('input'));
                cell.textarea.dispatchEvent(new Event('blur'));`],
            ['moving a cell', `moveCell(tab, tab.cells[0], 1);`],
            ['deleting an inactive query cell', `
                deleteCell(tab, tab.cells.find(c => c.type === 'query' && c !== activeCell(tab)));`],
        ];
        for (const [what, action] of steps) {
            const live = await evalJSONAsync(r.sandbox, `
                const tab = getActiveTab();
                ${action}
                await new Promise(res => setTimeout(res, 30));
                captureActiveTab();
                return {
                    shape: ${shapeExpr},
                    history: (history.state && history.state.cells || [])
                        .map(c => c.type + ':' + (c.type === 'text' ? c.text : c.query)),
                };
            `);
            check(scenario, `the history entry records the notebook after ${what}`,
                  JSON.stringify(live.history) === JSON.stringify(live.shape), live);
            const records = [...r.stores.get('tabs').data.values()];
            const meta = r.stores.get('meta').data.get('state') || null;
            const reloaded = await runScenario(js, { href: r.sandbox.location.href, historyState: r.sandbox.history.state,
                                                     seedTabs: records, seedMeta: meta });
            const back = evalJSON(reloaded.sandbox, `const tab = getActiveTab(); return ${shapeExpr};`);
            check(scenario, `a reload right after ${what} restores it`,
                  JSON.stringify(back) === JSON.stringify(live.shape), { reloaded: back, expected: live.shape });
        }
    }

    /// Contract 10: saving the workspace as Markdown and loading it back keeps a notebook whole -
    /// every cell, in order, each with its type, and the parameters of the query cell they belong
    /// to - while a single-query tab still writes exactly the document it did before notebooks.
    {
        const scenario = 'save-load-round-trips-notebook';
        const r = await runScenario(js, { href: base });
        const out = await evalJSONAsync(r.sandbox, `
            const B = '\\u0060';
            const settle = () => new Promise(res => setTimeout(res, 30));
            const shape = (tab) => tab.cells.map(c => c.type === 'text' ? 'text:' + c.text
                : 'query:' + c.query + ':' + JSON.stringify(c.params || {}));
            const tab = getActiveTab();
            query_area.value = 'SELECT 1';
            const single = buildTabsMarkdown();
            addCell(tab, 'text', 0);
            await settle();
            /// A Markdown cell holding a heading and a code block of its own: neither may turn into
            /// a tab or a query cell on Load.
            tab.cells[0].text = '# Notes\\n\\n' + B.repeat(3) + '\\nSELECT not a cell\\n' + B.repeat(3);
            addCell(tab, 'query', 2);
            await settle();
            query_area.value = 'SELECT {n:UInt8}';
            captureActiveTab();
            activeCell(tab).params = { n: '7' };
            const saved_shape = shape(tab);
            const doc = buildTabsMarkdown();
            globalThis.confirm = () => true;
            const loaded = loadTabsFromMarkdown(doc);
            await settle();
            return { single, doc, saved_shape, loaded, tabs: tabs.length,
                     loaded_shape: shape(tabs[0]), title: tabs[0].title };
        `);
        check(scenario, 'a single-query tab is saved as one heading and one code block',
              out.single === '# Query A\n\n```\nSELECT 1\n```\n', out.single);
        check(scenario, 'the notebook document is loaded', out.loaded === true && out.tabs === 1, out);
        check(scenario, 'every cell comes back in order, with its type and parameters',
              JSON.stringify(out.loaded_shape) === JSON.stringify(out.saved_shape),
              { loaded: out.loaded_shape, saved: out.saved_shape, doc: out.doc });
        check(scenario, 'the tab keeps its title', out.title === 'Query A', out.title);
    }

    /// Contract 11: Save writes a cell's parameters only while they describe its text. A cell whose
    /// bindings were committed for an older text (`paramsSyncedQuery` differs from `query`) must not
    /// pair them with the new text in the document, because Load stamps the pair as coherent.
    {
        const scenario = 'save-drops-stale-parameters';
        const r = await runScenario(js, { href: base });
        const out = await evalJSONAsync(r.sandbox, `
            const settle = () => new Promise(res => setTimeout(res, 30));
            const tab = getActiveTab();
            query_area.value = 'SELECT 1';
            addCell(tab, 'query', 1);
            await settle();
            query_area.value = 'SELECT 2';
            captureActiveTab();
            const stale = tab.cells[0];
            stale.query = 'SELECT {kept:UInt8}';
            stale.params = { gone: '1', kept: '2' };
            stale.paramsSyncedQuery = 'SELECT {gone:UInt8}, {kept:UInt8}';
            const doc = buildTabsMarkdown();
            return { doc, active_is_other: activeCell(tab) !== stale };
        `);
        check(scenario, 'the stale cell is not the one the editor is docked in', out.active_is_other, out);
        check(scenario, 'a binding whose placeholder is gone from the text is not saved',
              !out.doc.includes('"gone"'), out.doc);
        check(scenario, 'a binding whose placeholder survived is still saved',
              out.doc.includes('"kept": "2"'), out.doc);
    }

    /// Contract: a cell whose tab is in the background still samples its IO rate, so a running
    /// query that stopped moving data does not show its old rate when the tab is opened again.
    {
        const scenario = 'background-cell-samples-io';
        const r = await runScenario(js, { href: base });
        const out = await evalJSONAsync(r.sandbox, `
            const tab = getActiveTab();
            const cell = tab.cells[0];
            const owner = activeTabId;
            /// The stub progress element samples the IO rate like \`QueryProgressElement._sampleIo\`.
            progressEl._last_elapsed_ns = 0;
            progressEl.renderPayloadFrom = (state) => sampleIoRate(state, progressEl._last_elapsed_ns);
            progressEl.renderResourcesFrom = (state) => sampleIoRate(state, progressEl._last_elapsed_ns);
            progressEl.adoptResourceState = () => {};
            cell.progress = { elapsed_ns: 0 };
            const ev = (name, obj) => 'event: ' + name + '\\ndata: ' + JSON.stringify(obj) + '\\n\\n';
            /// 1 MB is read in the first two seconds, then the tab is in the background for 18 seconds
            /// and only progress packets arrive.
            const steps = [
                [owner, ev('progress', { elapsed_ns: '1000000000' })],
                [owner, ev('profile_events', [{ thread_id: '0', host_name: 'h', name: 'OSReadBytes', value: '1000000' }])],
                [owner, ev('progress', { elapsed_ns: '2000000000' })],
            ];
            for (let s = 3; s <= 20; ++s)
                steps.push(['another-tab', ev('progress', { elapsed_ns: String(s * 1e9) })]);
            let i = 0;
            let rate_in_foreground = null;
            const encoder = new TextEncoder();
            const response = { body: { getReader: () => ({ read: async () => {
                if (i === 3) rate_in_foreground = cell.resources.io;
                if (i >= steps.length) { activeTabId = owner; return { done: true, value: undefined }; }
                const [active, text] = steps[i++];
                activeTabId = active;
                return { done: false, value: encoder.encode(text) };
            } }) } };
            const noop = () => {};
            const target = { update: noop, appendLog: noop, updateMetrics: noop, finalizeMetrics: noop, flushFragment: noop };
            await readEventStream(response, target, new AbortController(), cell, tab.reqNum, false, false, '');
            return { rate_in_foreground, rate_after: cell.resources.io };
        `);
        check(scenario, 'the rate is about 1 MB/s while the data is read',
              out.rate_in_foreground > 900000 && out.rate_in_foreground < 1100000, out);
        check(scenario, 'the rate falls while the tab is in the background', out.rate_after < 1000, out);
    }

    if (failures) {
        console.log(`${failures} check(s) FAILED`);
        process.exit(1);
    }
    console.log('All scenarios passed');
}

main().catch(e => { console.error(e && e.stack || String(e)); process.exit(1); });
