#!/usr/bin/env node
/// Executable regression harness for the built-in `/processors-profile` page.
///
/// Evaluates the page's own main script over a minimal DOM shim, against a real server, and drives
/// its own load path: `loadQueries()` lists the matching rows of `system.query_log` and profiles the
/// newest one automatically. Per scenario it asserts:
///
///  - the page never sends a statement that re-plans a logged query (`EXPLAIN ...`, or any text that
///    names the other user's database `attacker_db`), so a query of another user is never analyzed
///    with the viewer's privileges;
///  - the pipeline graph is drawn: its nodes and edges are exactly the processors of the query in
///    `system.processors_profile_log` and the processors they feed, every node has its heat, and the
///    server's own Viz.js (`/js/viz-standalone.js`) renders the DOT with every node and edge;
///  - a query without rows in `system.processors_profile_log` gets a message instead of a graph.
///
/// The page gets a `Viz` whose `renderSVGElement` renders with that Viz.js and returns a stub SVG
/// element (no DOM here), so a DOT that Graphviz rejects fails the page's render step.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine); the page
/// is fetched from `<server>/processors-profile` unless a path is given:
///     node processors_profile_harness.js http://host:8123 '<json config>' [<path of processors_profile.html>]
/// The config holds `viewer`, `password` (the page is opened with both in its URL) and `scenarios`:
/// `own` and `cross` as `{comment, nodes, edges}`, `noprof` as `{comment}`; `comment` is the
/// `log_comment` of the scenario's query, `nodes` and `edges` the expected graph.
///
/// Exit code 0 = all scenarios pass; 1 = failure (details on stdout).

'use strict';

const vm = require('vm');
const fs = require('fs');
const os = require('os');
const path = require('path');

function extractScript(html) {
    const blocks = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
    if (!blocks.length) throw new Error('no <script> block found in the page');
    return blocks.reduce((a, b) => (a.length >= b.length ? a : b));
}

/// The page ends its script with the initial `loadQueries();`; the harness calls it per scenario.
const INITIAL_LOAD = '\n        loadQueries();\n';

function withoutInitialLoad(js) {
    const count = js.split(INITIAL_LOAD).length - 1;
    if (count !== 1) throw new Error(`expected exactly one initial loadQueries() call in the page script, found ${count}`);
    return js.replace(INITIAL_LOAD, '\n');
}

/// The state one scenario observes; replaced before each scenario.
let state;

class Element {
    constructor(id, tag = 'div') {
        this.id = id;
        this.tag = tag;
        this._value = '';
        this._html = '';
        this.children = [];
        this.textContent = '';
        this.className = '';
        this.disabled = false;
        this.style = {};
        const classes = new Set();
        this.classList = {
            add: c => classes.add(c),
            remove: c => classes.delete(c),
            contains: c => classes.has(c),
        };
    }
    get value() { return this._value; }
    set value(value) { this._value = String(value); }
    get innerHTML() { return this._html; }
    set innerHTML(value) { this._html = String(value); this.children = []; }
    appendChild(child) { this.children.push(child); return child; }
    addEventListener() {}
    getBoundingClientRect() { return { width: 0, height: 0 }; }
    /// The markup and text of the element and of the elements appended to it.
    contents() {
        return this._html + this.textContent + this.children.map(c => (c.contents ? c.contents() : '')).join('');
    }
}

const elements = new Map();
function element(id) {
    if (!elements.has(id)) elements.set(id, new Element(id));
    return elements.get(id);
}

function reset() {
    state = { requests: [], dots: [], svgs: [] };
    element('error').style.display = 'none';
    element('error').textContent = '';
    element('graph').innerHTML = '';
}

/// Records the URL and the SQL text (the POST body) of every request the page sends.
async function recordingFetch(url, options) {
    const response = await fetch(url, options);
    const text = await response.text();
    state.requests.push({ url: String(url), body: String((options && options.body) || ''), status: response.status, text });
    return new Response(text, { status: response.status, statusText: response.statusText });
}

const svgStub = { querySelectorAll: () => [], contents: () => '' };

function makeSandbox(server, config, realViz) {
    const location = new URL(`${server}/processors-profile?user=${encodeURIComponent(config.viewer)}&password=${encodeURIComponent(config.password)}`);
    const attributes = new Map();
    const storage = new Map();
    const sandbox = {
        document: {
            getElementById: id => element(id),
            createElement: tag => new Element(null, tag),
            body: new Element('body'),
            documentElement: {
                getAttribute: name => (attributes.has(name) ? attributes.get(name) : null),
                setAttribute: (name, value) => attributes.set(name, String(value)),
            },
        },
        localStorage: {
            getItem: key => (storage.has(key) ? storage.get(key) : null),
            setItem: (key, value) => storage.set(key, String(value)),
        },
        location,
        /// The page strips the password out of the address bar with `history.replaceState`.
        history: {
            state: null,
            replaceState(state, title, url) { this.state = state; location.href = new URL(url, location.href).href; },
        },
        URL,
        AbortController,
        Response,
        console,
        fetch: recordingFetch,
        viz_src: 'viz-standalone.js',
        Viz: {
            instance: async () => ({
                renderSVGElement(dot) {
                    state.dots.push(dot);
                    const result = realViz.render(dot, { format: 'svg' });
                    state.svgs.push(result);
                    if (result.status !== 'success')
                        throw new Error(result.errors.map(e => e.message).join('; ') || 'Graphviz rejected the DOT');
                    return svgStub;
                },
            }),
        },
        innerWidth: 1024,
        innerHeight: 768,
    };
    sandbox.window = sandbox;
    /// A top-level page: no opener and no embedding parent, so it waits for no connection handover.
    sandbox.parent = sandbox;
    sandbox.opener = null;
    return sandbox;
}

let failures = 0;

function check(scenario, what, actual, expected) {
    if (JSON.stringify(actual) === JSON.stringify(expected)) {
        console.log(`PASS [${scenario}] ${what}`);
        return true;
    }
    failures++;
    console.log(`FAIL [${scenario}] ${what} -- actual: ${JSON.stringify(actual)}, expected: ${JSON.stringify(expected)}`);
    return false;
}

function dumpRequests(scenario) {
    for (const r of state.requests) {
        console.log(`  [${scenario}] HTTP ${r.status} ${JSON.stringify(r.body.trim().slice(0, 300))} -> ${JSON.stringify(r.text.slice(0, 300))}`);
    }
    for (const dot of state.dots) console.log(`  [${scenario}] DOT ${JSON.stringify(dot.slice(0, 2000))}`);
}

/// Nodes and edges of a DOT graph: `nK[label="..."]` and `nA -> nB`. A node label is the first line
/// of the DOT label (the page appends the elapsed time after `\n`).
function parseDot(dot) {
    const labels = new Map();
    const heat = new Map();
    for (const m of dot.matchAll(/\bn(\d+)\s*\[\s*label\s*=\s*"((?:[^"\\]|\\.)*)"([^\]]*)\]/g)) {
        const label = m[2].split('\\n')[0].replace(/\\(["\\])/g, '$1');
        labels.set(m[1], label);
        heat.set(label, /\bfillcolor\s*=/.test(m[3]));
    }
    const edges = [];
    for (const m of dot.matchAll(/\bn(\d+)\s*->\s*n(\d+)/g)) {
        edges.push([labels.get(m[1]) || `?n${m[1]}`, labels.get(m[2]) || `?n${m[2]}`]);
    }
    return { nodes: [...labels.values()], heat, edges };
}

function sortedEdges(edges) {
    return edges.map(e => JSON.stringify(e)).sort().map(e => JSON.parse(e));
}

/// A statement that plans a logged query: `EXPLAIN ...`, or one that names the other user's database.
function replanRequests() {
    return state.requests.filter(r => /^\s*EXPLAIN\b/i.test(r.body) || r.body.includes('attacker_db')).map(r => r.body.trim().slice(0, 200));
}

async function load(sandbox, comment) {
    reset();
    element('where-filter').value = `type = 'QueryFinish' AND log_comment = '${comment}'`;
    await vm.runInContext('loadQueries()', sandbox);
}

async function graphScenario(scenario, sandbox, expected) {
    await load(sandbox, expected.comment);
    let ok = check(scenario, 'no statement re-plans the logged query', replanRequests(), []);
    ok &= check(scenario, 'no error is shown', element('error').style.display === 'block' ? element('error').textContent : '', '');
    ok &= check(scenario, 'no step failed', element('graph').contents().includes('Failed at step'), false);
    ok &= check(scenario, 'one pipeline graph is rendered', state.dots.length, 1);
    if (state.dots.length) {
        const graph = parseDot(state.dots[state.dots.length - 1]);
        ok &= check(scenario, 'the nodes are the processors of the query', [...graph.nodes].sort(), [...expected.nodes].sort());
        ok &= check(scenario, 'the edges go to the processors each one feeds', sortedEdges(graph.edges), sortedEdges(expected.edges));
        ok &= check(scenario, 'every node has its heat', [...graph.heat].filter(([, hot]) => !hot).map(([label]) => label), []);
        const svg = state.svgs.length ? state.svgs[state.svgs.length - 1] : { status: 'missing', output: '' };
        const count = re => (String(svg.output || '').match(re) || []).length;
        ok &= check(scenario, 'Graphviz draws every node and edge of the graph',
            { status: svg.status, nodes: count(/class="node"/g), edges: count(/class="edge"/g) },
            { status: 'success', nodes: graph.nodes.length, edges: graph.edges.length });
    }
    if (!ok) dumpRequests(scenario);
}

async function noProfileScenario(scenario, sandbox, expected) {
    await load(sandbox, expected.comment);
    let ok = check(scenario, 'no statement re-plans the logged query', replanRequests(), []);
    ok &= check(scenario, 'no step failed', element('graph').contents().includes('Failed at step'), false);
    ok &= check(scenario, 'no pipeline graph is rendered', state.dots.length, 0);
    ok &= check(scenario, 'the page says that the query has no rows in system.processors_profile_log',
        element('graph').contents().includes('No rows in <code>system.processors_profile_log</code>'), true);
    if (!ok) dumpRequests(scenario);
}

async function main() {
    const [server, configText, pagePath] = process.argv.slice(2);
    if (!server || !configText) {
        console.error('usage: node processors_profile_harness.js <server-url> <json-config> [<path of processors_profile.html>]');
        process.exit(2);
    }
    const config = JSON.parse(configText);
    let html;
    if (pagePath) {
        html = fs.readFileSync(pagePath, 'utf8');
    } else {
        const response = await fetch(server + '/processors-profile');
        if (!response.ok) throw new Error(`GET ${server}/processors-profile -> HTTP ${response.status}`);
        html = await response.text();
    }

    const vizResponse = await fetch(server + '/js/viz-standalone.js');
    if (!vizResponse.ok) throw new Error(`GET ${server}/js/viz-standalone.js -> HTTP ${vizResponse.status}`);
    const vizPath = path.join(os.tmpdir(), 'viz-standalone.js');
    fs.writeFileSync(vizPath, await vizResponse.text());
    const realViz = await require(vizPath).instance();

    const sandbox = makeSandbox(server, config, realViz);
    vm.createContext(sandbox);
    state = { requests: [], dots: [], svgs: [] };
    vm.runInContext(withoutInitialLoad(extractScript(html)), sandbox, { filename: 'processors_profile.js' });

    const { scenarios } = config;
    if (scenarios.own) await graphScenario('S-own', sandbox, scenarios.own);
    if (scenarios.cross) await graphScenario('S-cross', sandbox, scenarios.cross);
    if (scenarios.noprof) await noProfileScenario('S-noprof', sandbox, scenarios.noprof);

    if (failures) {
        console.log(`${failures} check(s) failed`);
        process.exit(1);
    }
    console.log('All scenarios passed');
}

main().catch(e => {
    console.log('ERROR: ' + (e && e.stack || e));
    process.exit(1);
});
