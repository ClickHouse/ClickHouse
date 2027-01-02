#!/usr/bin/env node
/// Executable regression harness for the pretty-printing of selected `JSON` and `Map` cells in `/play`.
///
/// Runs `prettyPrintJSON` and the categorical coloring methods extracted from the served `play.html`
/// against a minimal stand-in for the DOM, and asserts the contracts the selected-cell view rests on:
///
///  - the layout: two-space indentation, one member or element per line, `{}` / `[]` kept compact,
///    and nothing but whitespace changed - the text of the output, stripped of the whitespace outside
///    strings, is the input stripped the same way;
///  - the value is kept verbatim: numbers beyond the precision of a double, out of its range or
///    spelled with an exponent, string escapes, repeated keys and the order of integer-like keys all
///    come out exactly as they went in (a round trip through `JSON.parse` changes every one of them);
///  - the highlighting: keys, strings, numbers and literals are the spans the stylesheet colors, and
///    the punctuation stays plain text;
///  - ClickHouse text syntax is accepted for `Map` cells while `JSON` parsing stays strict;
///  - expanding a cell preserves its category and the emphasis on its matching peers.
///
/// Driven by `test.py` inside the `clickhouse/mysql-js-client` container (node:22-alpine),
/// against the `/play` page served by a real ClickHouse server. Can also be run standalone
/// against a checkout for development: node json_harness.js programs/server/play.html
///
/// Usage: node json_harness.js <path-or-url-of-play.html>
/// Exit code 0 = all scenarios pass; 1 = failure (details on stdout).

'use strict';

const vm = require('vm');
const fs = require('fs');

function extractScript(html) {
    const blocks = [...html.matchAll(/<script[^>]*>([\s\S]*?)<\/script>/g)].map(m => m[1]);
    if (!blocks.length) throw new Error('no <script> block found in play.html');
    return blocks.reduce((a, b) => (a.length >= b.length ? a : b));
}

/// Just enough of the DOM for `prettyPrintJSON`: a fragment collecting text nodes and spans.
const fakeDocument = {
    createDocumentFragment: () => ({ nodes: [], appendChild(node) { this.nodes.push(node); } }),
    createTextNode: (text) => ({ text }),
    createElement: (tag) => ({ tag, className: '', textContent: '' }),
};

function extractPrettyPrinter(js) {
    const start = js.indexOf('function prettyPrintJSON(');
    if (start < 0) throw new Error('prettyPrintJSON not found in the page script');
    /// The function ends at the first closing brace in the first column.
    const end = js.indexOf('\n}\n', start);
    if (end < 0) throw new Error('the end of prettyPrintJSON not found in the page script');
    const sandbox = { document: fakeDocument };
    vm.runInNewContext(js.slice(start, end + 3), sandbox, { filename: 'pretty_print_json.js' });
    if (typeof sandbox.prettyPrintJSON !== 'function') throw new Error('prettyPrintJSON did not evaluate to a function');
    return sandbox.prettyPrintJSON;
}

let failures = 0;

function check(scenario, what, actual, expected) {
    if (JSON.stringify(actual) === JSON.stringify(expected)) {
        console.log(`PASS [${scenario}] ${what}`);
    } else {
        failures++;
        console.log(`FAIL [${scenario}] ${what} -- actual: ${JSON.stringify(actual)}, expected: ${JSON.stringify(expected)}`);
    }
}

function textOf(fragment) {
    return fragment.nodes.map(node => (node.tag ? node.textContent : node.text)).join('');
}

function spansOf(fragment) {
    return fragment.nodes.filter(node => node.tag).map(node => [node.className, node.textContent]);
}

/// Drop the whitespace outside of strings, to compare two layouts of one JSON text.
function compact(json) {
    return json.replace(/"(?:[^"\\]|\\.)*"|\s+/g, m => (m[0] === '"' ? m : ''));
}

function checkCategoricalColor(js, compactText, expandedText) {
    const start = js.indexOf('class QueryResultElement extends HTMLElement');
    const end = js.indexOf("customElements.define('query-result'", start);
    if (start < 0 || end < 0) throw new Error('QueryResultElement not found in the page script');
    const proto = vm.runInNewContext(js.slice(start, end) + '\nQueryResultElement.prototype', { HTMLElement: class {} });
    const table = Object.create(proto);
    const cell = (value, innerText) => {
        const content = { innerText, style: {} };
        return { cellIndex: 1, _filterText: value, dataset: {}, style: {}, querySelector: () => content };
    };
    const selected = cell(compactText, expandedText);
    const peer = cell(compactText, compactText);
    const other = cell('{}', '{}');
    const rows = [selected, peer, other].map(td => ({ cells: [null, td] }));
    table._dataTable = { tHead: {}, tBodies: [{ rows }] };
    table._header = [{ name: 'm' }];
    table._current_selected_cell = selected;
    table._emphasized_col_idx = null;
    table._effectiveColorMode = () => 'categorical';

    table._applyColumnColor('m', 1);
    table._refreshCategoricalEmphasis();
    check('categorical', 'recoloring keeps equal cells the same color',
        selected.style.background === peer.style.background && peer.style.background !== other.style.background, true);
    check('categorical', 'only the matching peer is emphasized',
        [selected, peer, other].map(td => td.querySelector('.cell-content').style.fontWeight), ['', '600', '']);
}

async function main() {
    const src = process.argv[2];
    if (!src) {
        console.error('usage: node json_harness.js <path-or-url-of-play.html>');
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
    const prettyPrintJSON = extractPrettyPrinter(js);
    const pretty = (json) => textOf(prettyPrintJSON(json));

    /// Contract 1: the layout.
    check('layout', 'nested objects and arrays, two spaces per level',
        pretty('{"a":1,"b":{"c":[1,2],"d":{}},"e":[]}'),
        '{\n  "a": 1,\n  "b": {\n    "c": [\n      1,\n      2\n    ],\n    "d": {}\n  },\n  "e": []\n}');
    check('layout', 'the whitespace of the input does not matter',
        pretty(' { "a" : [ true , null ] , "b" : { } } '),
        '{\n  "a": [\n    true,\n    null\n  ],\n  "b": {}\n}');
    check('layout', 'a scalar at the top level', pretty('"x"'), '"x"');

    /// Contract 2: only the layout changes, never the value.
    for (const json of [
        '{"n":9007199254740993}',
        '{"n":1e309,"m":-1E-400,"k":1.50}',
        '{"s":"\\u00e9\\/\\n\\"","t":"é"}',
        '{"k":1,"k":2}',
        '{"b":1,"2":2,"1":3}',
        '[18446744073709551615,-9223372036854775808,0.1000000000000000055511151231257827]',
    ]) {
        check('verbatim', `${json} keeps its value`, compact(pretty(json)), json);
    }

    /// Contract 3: the highlighting.
    check('highlight', 'keys, strings, numbers and literals are spans; punctuation is not',
        spansOf(prettyPrintJSON('{"k":"v","n":-1.5e3,"a":[true,false,null]}')),
        [
            ['json-key', '"k"'], ['json-string', '"v"'],
            ['json-key', '"n"'], ['json-number', '-1.5e3'],
            ['json-key', '"a"'], ['json-literal', 'true'], ['json-literal', 'false'], ['json-literal', 'null'],
        ]);

    /// Contract 4: the ClickHouse syntax accepted for a Map must not leak into JSON.
    for (const json of ['', '{', '{"a":1,}', '[1 2]', '{"a" 1}', '01', 'nul', 'NaN', '{"a":1}x', '"\t"', '{a:1}',
        "{'k':1}", '{1:2}', '{"k":NULL}', '(1,2)', '{"k":1.}', '1.e2', "{'k':'it''s'}"]) {
        let threw = false;
        try { prettyPrintJSON(json); } catch (e) { threw = e instanceof SyntaxError || e.name === 'SyntaxError'; }
        check('invalid', `${JSON.stringify(json)} throws a SyntaxError`, threw, true);
    }

    /// The default `JSONCompactStrings…` format sends `Map` cells in ClickHouse text syntax.
    const map = (value) => prettyPrintJSON(value, true);
    const compactMap = "{'k':1}";
    checkCategoricalColor(js, compactMap, textOf(map(compactMap)));
    check('map', 'a decimal point without fractional digits stays part of the number',
        spansOf(map("{'k':[1.,-2.,1.25,3.e+4]}")),
        [
            ['json-key', "'k'"], ['json-number', '1.'], ['json-number', '-2.'],
            ['json-number', '1.25'], ['json-number', '3.e+4'],
        ]);
    check('map', 'doubled quotes and literal backslashes in keys and values',
        textOf(map("{'key\\':'it''s','end':['\\','a\\''b','']}")),
        "{\n  'key\\': 'it''s',\n  'end': [\n    '\\',\n    'a\\''b',\n    ''\n  ]\n}");
    check('map', 'a trailing literal backslash without any doubled quotes',
        textOf(map("{'k':'ends\\'}")), "{\n  'k': 'ends\\'\n}");
    check('map', 'an empty string does not imply doubled-quote escaping',
        textOf(map("{'k':['','it\\'s','ends\\\\']}")), "{\n  'k': [\n    '',\n    'it\\'s',\n    'ends\\\\'\n  ]\n}");
    check('map', 'escaped delimiters, repeated keys and exact integers',
        textOf(map("{'it\\'s,}':9007199254740993,'it\\'s,}':'a\\\\b'}")),
        "{\n  'it\\'s,}': 9007199254740993,\n  'it\\'s,}': 'a\\\\b'\n}");
    check('map', 'nested maps, arrays, tuples and empty containers',
        textOf(map("{1:({'k':[NULL,2]},[])}")),
        "{\n  1: (\n    {\n      'k': [\n        NULL,\n        2\n      ]\n    },\n    []\n  )\n}");
    check('map', 'an empty map stays compact', textOf(map('{}')), '{}');
    check('map', 'tuple and array keys',
        textOf(map("{(1,[2,3]):'x'}")),
        "{\n  (\n    1,\n    [\n      2,\n      3\n    ]\n  ): 'x'\n}");
    check('map', 'keys and values are highlighted without interpreting markup',
        spansOf(map("{'key':'<b>',42:[true,NULL,-1.5e3,nan,inf,-inf]}")),
        [
            ['json-key', "'key'"], ['json-string', "'<b>'"], ['json-key', '42'],
            ['json-literal', 'true'], ['json-literal', 'NULL'], ['json-number', '-1.5e3'],
            ['json-number', 'nan'], ['json-number', 'inf'], ['json-number', '-inf'],
        ]);
    check('map', 'a Map received as a JSON object', textOf(map('{"k":"v"}')), '{\n  "k": "v"\n}');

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
