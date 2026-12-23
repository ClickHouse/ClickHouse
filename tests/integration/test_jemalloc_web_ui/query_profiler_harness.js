#!/usr/bin/env node
/// Executable regression harness for the Query Profiler panel of the built-in `/jemalloc` page.
///
/// Runs the REAL `getQueryProfile` and `getQueryCollapsedProfile`, with the page's own `buildUrl`,
/// `renderProfileOutputCard`, `saveProfileOutput` and their helpers, extracted from `jemalloc.html`,
/// over a minimal DOM shim against a real server, and asserts the contracts of the panel:
///
///  - the query ID is passed to the server as a query parameter, never inside the SQL text, so an ID
///    with a quote and a comment marker is looked up as one value and changes nothing else in the query;
///  - an ID with special characters (quotes, `<`, `&`, `%`, `+`, backslash sequences) is found as it
///    is: the overview, the chart and the collapsed profile are shown for it;
///  - the ID does not reach the markup of the result cards or the inline code of the Save button,
///    and Save still downloads a file named after the ID.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine), against a
/// real ClickHouse server; the page is fetched from `<server>/jemalloc` unless a path is given:
///     node query_profiler_harness.js http://host:8123 '<json config>' [<path of jemalloc.html>]
/// The config holds the IDs (`plain`, `special`, `injected`) and `with_samples`: whether the server
/// has JemallocSample rows for `plain` and `special` (not under sanitizers, where jemalloc is off).
///
/// Exit code 0 = all scenarios pass; 1 = failure (details on stdout).

'use strict';

const vm = require('vm');
const fs = require('fs');

function extractScript(html) {
    const blocks = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
    if (!blocks.length) throw new Error('no <script> block found in jemalloc.html');
    return blocks.reduce((a, b) => (a.length >= b.length ? a : b));
}

/// The panel's functions are top-level declarations of the page script, indented by 8 spaces; each ends
/// at the first closing brace at that indentation. A refactor that moves them fails here loudly rather
/// than silently testing nothing. The globals they use (connection state, request options) are not under
/// test and are defined by the harness.
const FUNCTIONS = [
    'function readConnectionParams(',
    'function buildUrl(',
    'function escapeHtml(',
    'function getFullProfileText(',
    'function saveProfileOutput(',
    'function renderProfileOutputCard(',
    'async function getQueryProfile(',
    'async function getQueryCollapsedProfile(',
];

function extractPanel(js) {
    const parts = [];
    for (const header of FUNCTIONS) {
        const start = js.indexOf('\n        ' + header);
        const end = js.indexOf('\n        }\n', start + 1);
        if (start < 0 || end < 0) throw new Error(`${header} not found in the page script`);
        parts.push(js.slice(start, end + 11));
    }
    return parts.join('\n');
}

/// The state one scenario observes; replaced before each scenario.
let state;

function makeElement(id) {
    let html = '';
    let pre = null;
    return {
        id, value: '', textContent: '', disabled: false, style: {}, dataset: {}, clientWidth: 800,
        get innerHTML() { return html; },
        set innerHTML(value) { html = String(value); pre = null; },
        querySelector(selector) {
            if (selector !== 'pre') throw new Error(`unexpected querySelector(${selector}) on #${id}`);
            if (!html.includes('<pre')) return null;
            if (!pre) {
                const format = /<pre[^>]*data-format="([^"]*)"/.exec(html);
                pre = { textContent: '', dataset: format ? { format: format[1] } : {} };
            }
            return pre;
        },
    };
}

function element(id) {
    if (!state.elements.has(id)) state.elements.set(id, makeElement(id));
    return state.elements.get(id);
}

function reset(server) {
    state = { elements: new Map(), requests: [], anchors: [], alerts: [], charts: [] };
    element('url').value = server;
}

/// Records the SQL text, the bound parameters and the response of every request the page sends.
async function recordingFetch(url, options) {
    const response = await fetch(url, options);
    const text = await response.text();
    const parsed = new URL(url).searchParams;
    state.requests.push({
        sql: parsed.get('query') || '',
        params: Object.fromEntries([...parsed].filter(([k]) => k.startsWith('param_'))),
        status: response.status,
        text,
    });
    return new Response(text, { status: response.status, statusText: response.statusText });
}

const sandbox = {
    document: {
        getElementById: id => element(id),
        createElement: tag => {
            const anchor = { tag, href: '', download: '', clicked: false, click() { this.clicked = true; } };
            state.anchors.push(anchor);
            return anchor;
        },
        body: { appendChild() {}, removeChild() {} },
    },
    getComputedStyle: () => ({ getPropertyValue: () => '' }),
    devicePixelRatio: 1,
    uPlot: class { constructor(opts, data) { state.charts.push({ opts, data }); } },
    URL: { createObjectURL: () => 'blob:harness', revokeObjectURL() {} },
    Blob,
    console,
    alert: message => state.alerts.push(String(message)),
    fetch: recordingFetch,
};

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
        console.log(`  [${scenario}] HTTP ${r.status} ${JSON.stringify(r.sql.slice(0, 300))} -> ${JSON.stringify(r.text.slice(0, 300))}`);
    }
}

function decodeEntities(text) {
    return text.replace(/&quot;/g, '"').replace(/&#39;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');
}

function escapeRegExp(text) {
    return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

/// The overview, the chart, the collapsed profile and its Save button, for an ID that has samples.
async function profileScenario(scenario, server, queryId) {
    reset(server);
    element('query-profile-id').value = queryId;
    await vm.runInContext('getQueryProfile()', sandbox);
    const profileHtml = element('query-profile-result').innerHTML;
    let ok = check(scenario, 'the overview is shown', profileHtml.includes('Peak Memory'), true);
    ok &= check(scenario, 'the chart gets the samples',
        state.charts.length === 1 && state.charts[0].data[0].length >= 1, true);

    const time = /id="flamegraph-time" value="([^"]*)"/.exec(profileHtml);
    ok &= check(scenario, 'the time of the flame graph is filled in', !!time, true);
    const timeValue = time ? decodeEntities(time[1]) : '';
    element('flamegraph-time').value = timeValue;
    await vm.runInContext('getQueryCollapsedProfile()', sandbox);
    const flame = state.requests[state.requests.length - 1];
    ok &= check(scenario, 'the time is not in the SQL text of the flame graph query',
        !flame || timeValue === '' || flame.sql.includes(timeValue), false);
    ok &= check(scenario, 'the time is sent as param_time', !!flame && flame.params.param_time === timeValue, true);
    const card = element('query-flamegraph-result');
    const cardHtml = card.innerHTML;
    ok &= check(scenario, 'the collapsed profile card is shown', cardHtml.includes('Profile Output (Collapsed)'), true);
    const pre = card.querySelector('pre');
    ok &= check(scenario, 'the collapsed profile is not empty',
        !!pre && pre.textContent !== '' && pre.textContent !== 'No profile data', true);

    const save = /<button[^>]*onclick="([^"]*)"[^>]*>[^<]*Save<\/button>/.exec(cardHtml);
    ok &= check(scenario, 'the Save button is found', !!save, true);
    if (save) {
        let error = null;
        try {
            vm.runInContext(decodeEntities(save[1]), sandbox);
        } catch (e) {
            error = String(e);
        }
        ok &= check(scenario, 'the Save button runs', error, null);
        const anchor = state.anchors[state.anchors.length - 1];
        const name = new RegExp(`^query-profile-${escapeRegExp(queryId)}-.*\\.collapsed$`);
        ok &= check(scenario, 'Save downloads a file named after the query ID',
            !!anchor && anchor.clicked && name.test(anchor.download), true);
        ok &= check(scenario, 'Save raises no alert', state.alerts, []);
    }
    if (scenario === 'S-B') {
        ok &= check(scenario, 'the query ID is not in the markup of the result cards',
            profileHtml.includes(queryId) || cardHtml.includes(queryId), false);
    }
    if (!ok) dumpRequests(scenario);
}

async function main() {
    const [server, configText, pagePath] = process.argv.slice(2);
    if (!server || !configText) {
        console.error('usage: node query_profiler_harness.js <server-url> <json-config> [<path of jemalloc.html>]');
        process.exit(2);
    }
    const config = JSON.parse(configText);
    let html;
    if (pagePath) {
        html = fs.readFileSync(pagePath, 'utf8');
    } else {
        const response = await fetch(server + '/jemalloc');
        if (!response.ok) throw new Error(`GET ${server}/jemalloc -> HTTP ${response.status}`);
        html = await response.text();
    }

    const prelude = `let host = ${JSON.stringify(server)}; let user = ''; let password = ''; let add_http_cors_header = false;
        const fetchOptions = { method: 'POST', headers: { 'Authorization': 'never' } };\n`;
    vm.createContext(sandbox);
    vm.runInContext(prelude + extractPanel(extractScript(html)), sandbox, { filename: 'jemalloc_query_profiler.js' });
    const escapeHtml = vm.runInContext('escapeHtml', sandbox);

    /// S-C: an ID with a quote and a comment marker, which has no samples.
    reset(server);
    element('query-profile-id').value = config.injected;
    await vm.runInContext('getQueryProfile()', sandbox);
    let ok = check('S-C', 'no response carries a row of another query',
        state.requests.some(r => r.text.includes('4242424242')), false);
    ok &= check('S-C', 'the panel reports that the query ID has no samples',
        element('query-profile-result').innerHTML.includes(
            `No JemallocSample events found for query_id: ${escapeHtml(config.injected)}`), true);
    ok &= check('S-C', 'the query ID is not in the SQL text', state.requests.some(r => r.sql.includes(config.injected)), false);
    if (!ok) dumpRequests('S-C');

    if (config.with_samples) {
        await profileScenario('S-A', server, config.plain);
        await profileScenario('S-B', server, config.special);
    } else {
        console.log('SKIP [S-A] [S-B] the server has no JemallocSample rows (jemalloc is disabled in this build)');
    }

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
