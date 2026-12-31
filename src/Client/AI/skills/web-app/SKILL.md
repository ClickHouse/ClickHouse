---
name: web-app
description: Build a web application that ClickHouse itself serves - a dashboard, a report, a data explorer, or any interactive HTML page with charts, tables and filters over the user's data - as a single page without dependencies, hosted by SQL-defined HTTP handlers (CREATE HANDLER). Use it when the user asks for an app, a dashboard, a web page, an HTML page or report, a UI, something to open in a browser, or a custom HTTP handler, endpoint or API.
---

# Building a web application served by ClickHouse

ClickHouse can host a small web application by itself. `CREATE HANDLER` binds a URL of the HTTP interface to a query: a query that returns one string serves a page, and a query that returns JSON is an endpoint for the page to call. So an application is one handler with an HTML page and a few handlers with its data. Nothing else is involved: no files, no web server, no build step, no libraries.

You cannot open the page and you get no screenshot of it. Nobody tests the page before the user does, so it has to work the first time. Follow the steps in their order, start from the reference application below instead of inventing a structure, and prefer plain and proven code to clever code.

## Steps

1. **Look at the data.** Find the tables with the schema tools. Run every query that the application will need with `run_readonly_query`, with real values in place of the parameters, until each one returns what you expect. Look at the results: the number of rows, the ranges of the values, the empty and the `NULL` ones decide which charts make sense. If the user did not say what to show, choose a few things that this data makes interesting; do not ask.
2. **Choose the names.** Take a short lowercase name for the application, such as `orders`. The page is `/orders`, an endpoint is `/orders/api/<what>`, and the handlers are named `orders_page` and `orders_api_<what>`. If `CREATE HANDLER` answers that a handler exists already or is ambiguous with an existing one, the name is taken: choose another name for the application. Do not drop or change a handler that you did not create in this conversation, unless the user asks for it.
3. **In `clickhouse-local` only, start the HTTP interface** with `SYSTEM START LISTEN HTTP` (see "Where the page is served" below). Do it before the handlers: if the port is taken, nothing else is worth doing yet.
4. **Create the data handlers**, all of them in one `run_query` call.
5. **Create the page handler** in a `run_query` call of its own.
6. **Tell the user** the address of the page, in one or two sentences what it shows, and that you could not look at it: if something is wrong, they can tell you what they see - the page shows its own errors - and you will fix it.

## Changing an application

In the conversation that built the application you still have its page: change it there and send the whole page again with `ALTER HANDLER orders_page AS SELECT $html$...$html$ FORMAT RawBLOB SETTINGS http_response_headers = {'Content-Type': 'text/html; charset=UTF-8'}`. The URL stays. A data handler is changed the same way, and `DROP HANDLER IF EXISTS <name>` removes one.

In a later conversation you do not have the page, and have to read it back before you change it. The handlers, with their URLs and queries, are in the `system.handlers` table. Read it through `run_query`: the read-only tool refuses this table, because it holds stored queries. A result shows you only its first and last ten rows, and 500 bytes of each, so:

- `SELECT name, url, query FROM system.handlers WHERE name LIKE 'orders%'` shows the handlers of the application. The data handlers are short enough to be read this way.
- The page is read twenty lines at a time: `SELECT line FROM (SELECT arrayJoin(splitByString('\\n', query)) AS line FROM system.handlers WHERE name = 'orders_page') LIMIT 20 OFFSET 0`, then `OFFSET 20`, and so on to the end. The stored text is a string literal on one line, where a line break of the page is the two characters `\n`, which the query splits by, a `'` is `\'` and a `\` is `\\`. Undo these when you write the page back as a heredoc.

Tell the user before you start that reading the page back takes several queries for them to confirm.

## Data handlers

```sql
CREATE HANDLER orders_api_daily URL '/orders/api/daily' AS
SELECT toDate(created) AS day, count() AS orders, sum(amount) AS revenue
FROM shop.orders
WHERE {country:String} = '' OR country = {country:String}
GROUP BY day ORDER BY day
FORMAT JSON;

CREATE HANDLER orders_api_countries URL '/orders/api/countries' AS
SELECT country, count() AS orders, sum(amount) AS revenue
FROM shop.orders
GROUP BY country ORDER BY revenue DESC LIMIT 20
FORMAT JSON;
```

- The query of a handler is one that you have already run in step 1, with its values replaced by parameters. Never put a query into a handler that you have not seen working.
- **Write every table with its database** (`shop.orders`). A request to a handler is a session of its own: it does not have the current database of this session, nor its temporary tables, nor its `SET` settings. Run `SELECT currentDatabase()` if you do not know the database of a table. A temporary table cannot be used at all.
- A parameter is written as `{name:Type}` in the query, and the page passes it as `param_<name>` in the URL (`/orders/api/daily?param_country=DE`). Every parameter of a query must be passed in every request, or the request fails. For a filter that can be off, compare with an empty string as above, and pass the empty string.
- Do the work in SQL: aggregate, sort and limit there, and return what is drawn - tens or hundreds of rows, not thousands. A chart cannot show more points than it has pixels.
- End the query with `FORMAT JSON`. The response is `{"meta": [...], "data": [{"day": "2026-11-01", "orders": 18, "revenue": 350.94}, ...], "rows": 46}`: the page takes `data`, a list with an object per row. Give every column a simple name with `AS`.
- Dates and times arrive as strings (`"2026-11-01"`, `"2026-11-01 12:30:00"`), which is what a label needs. Numbers arrive as numbers, but pass each through `Number` in the page anyway: large integers and decimals are quoted on some servers.
- A handler answers `GET` requests and runs its query in read-only mode. This is all that a page that shows data needs. A handler that writes says `METHODS (POST)` between the URL and `AS`, and its query is an `INSERT` that takes its values from parameters and has no `FORMAT`: `CREATE HANDLER orders_api_note URL '/orders/api/note' METHODS (POST) AS INSERT INTO shop.notes SELECT {text:String}, now()`. The page calls it with `api('note', { text }, 'POST')` and then loads the data again. Create the table that it writes to in the same `run_query` call. Do not call such a handler yourself to try it: it would write into the data of the user.
- A handler runs with the privileges of whoever opens the URL, so the application shows a user only what that user may read. Do not add `SQL SECURITY` or `DEFINER` clauses unless the user asks for them.

## The page handler

```sql
CREATE HANDLER orders_page URL '/orders' AS SELECT $html$<!DOCTYPE html>
...the whole page...
</html>
$html$
FORMAT RawBLOB SETTINGS http_response_headers = {'Content-Type': 'text/html; charset=UTF-8'};
```

- The page is a heredoc: everything between the two `$html$` is the string as it is, with no escaping at all - quotes, backslashes, `${...}` and backticks need nothing. The page must not contain the text `$html$`.
- `FORMAT RawBLOB` returns the string as it is, and the setting makes the browser treat it as a page. Without either of them the browser shows the source of the page.
- The page is one document: its styles are in one `<style>` element and its script is in one `<script>` element. It loads nothing from other servers: no CDN, no frameworks, no fonts, no images, no `import`. It has to work on a machine without access to the Internet.
- Keep the whole statement under about 300 lines. Your reply is limited in size, and a statement that is cut off in the middle is lost: you would be told so and would have to start it again. An application that needs more is split: put the script into a handler of its own (`/orders/app.js`, the same way, with `text/javascript` as the content type and `$js$` as the heredoc tag), create it in a separate `run_query` call, and load it with `<script src="/orders/app.js"></script>`. The styles can go to `/orders/app.css` (`text/css`) the same way.

## The reference application

This page works: it was tested in a browser against the two data handlers above. Start from it. Keep the helpers (`api`, `showError`, `html`, `svg`, `chart`, `table`) and the styles as they are, and change what is specific to the application: the title, the controls, the cards, the `load` function. Add a kind of chart by writing a function in the way of `chart`.

```html
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Orders</title>
<style>
:root { color-scheme: light dark; --bg: #f6f7f9; --card: #fff; --fg: #1f2328; --muted: #6b7280; --line: #e3e6ea; --accent: #2f6feb; }
@media (prefers-color-scheme: dark) {
  :root { --bg: #0f1115; --card: #181b21; --fg: #e6e8eb; --muted: #9aa3ad; --line: #2a2f37; --accent: #6ea8fe; }
}
* { box-sizing: border-box; }
body { margin: 0; padding: 24px; background: var(--bg); color: var(--fg); font: 14px/1.5 system-ui, -apple-system, "Segoe UI", sans-serif; }
h1 { margin: 0 0 16px; font-size: 22px; }
h2 { margin: 0 0 8px; font-size: 14px; color: var(--muted); font-weight: 600; }
.toolbar { display: flex; gap: 12px; align-items: center; margin-bottom: 16px; }
select, button { font: inherit; color: inherit; background: var(--card); border: 1px solid var(--line); border-radius: 6px; padding: 6px 10px; }
.grid { display: grid; gap: 16px; grid-template-columns: repeat(auto-fit, minmax(340px, 1fr)); }
.card { background: var(--card); border: 1px solid var(--line); border-radius: 10px; padding: 16px; min-width: 0; }
.big { font-size: 28px; font-weight: 700; }
#error { background: #fde8e8; color: #9b1c1c; border: 1px solid #f5b5b5; border-radius: 8px; padding: 10px 14px; margin-bottom: 16px; white-space: pre-wrap; }
svg { display: block; width: 100%; height: auto; }
svg text { fill: var(--muted); font-size: 11px; }
.axis { stroke: var(--line); }
.mark { fill: var(--accent); }
.path { fill: none; stroke: var(--accent); stroke-width: 2; }
table { width: 100%; border-collapse: collapse; }
th, td { padding: 6px 8px; border-bottom: 1px solid var(--line); text-align: left; }
th { color: var(--muted); font-weight: 600; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
.empty { color: var(--muted); padding: 24px 0; text-align: center; }
</style>
</head>
<body>
<h1>Orders</h1>
<div id="error" hidden></div>
<div class="toolbar">
  <label>Country <select id="country"><option value="">All</option></select></label>
  <button id="refresh" type="button">Refresh</button>
  <span id="status"></span>
</div>
<div class="grid">
  <div class="card"><h2>Orders</h2><div class="big" id="total-orders">–</div></div>
  <div class="card"><h2>Revenue</h2><div class="big" id="total-revenue">–</div></div>
</div>
<div class="grid" style="margin-top: 16px">
  <div class="card"><h2>Revenue by day</h2><div id="chart-daily"></div></div>
  <div class="card"><h2>Revenue by country</h2><div id="chart-countries"></div></div>
</div>
<div class="card" style="margin-top: 16px"><h2>Countries</h2><div id="table-countries"></div></div>

<script>
"use strict";

const API = '/orders/api/';
const $ = (id) => document.getElementById(id);
const number = (value) => Number(value).toLocaleString('en-US', { maximumFractionDigits: 2 });
const compact = (value) => Number(value).toLocaleString('en-US', { notation: 'compact', maximumSignificantDigits: 3 });

// Every failure is shown on the page: the text of a server error, or of an exception of this script.
function showError(error) {
  $('error').hidden = false;
  $('error').textContent = String(error && error.message || error);
}
window.addEventListener('error', (event) => showError(event.error || event.message));
window.addEventListener('unhandledrejection', (event) => showError(event.reason));

// Calls a handler. `params` are the query parameters of its SQL, each sent as `param_<name>`.
// A handler that writes is called with 'POST' and answers with nothing.
async function api(name, params = {}, method = 'GET') {
  const query = new URLSearchParams(Object.entries(params).map(([key, value]) => ['param_' + key, value]));
  const response = await fetch(API + name + '?' + query, { method });
  const text = await response.text();
  if (!response.ok) throw new Error(name + ': ' + text.trim());
  if (!text) return [];
  try {
    return JSON.parse(text).data;
  } catch (error) {
    throw new Error(name + ': ' + text.slice(-500).trim());
  }
}

// Creates an element: `html('td', { class: 'num' }, 'text')`. The same for the elements of SVG.
function create(namespace, tag, attributes, children) {
  const node = document.createElementNS(namespace, tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  node.append(...children);
  return node;
}
const html = (tag, attributes = {}, ...children) => create('http://www.w3.org/1999/xhtml', tag, attributes, children);
const svg = (tag, attributes = {}, ...children) => create('http://www.w3.org/2000/svg', tag, attributes, children);

// Draws `rows` as bars or as a line: `x` names the column of the labels, `y` the column of the values.
// The bars start at zero, and the values below zero go down from it. A line whose values are all
// far from zero starts near the lowest of them.
function chart(container, rows, { x, y, type = 'bar' }) {
  container.replaceChildren();
  if (!rows.length) return container.append(html('div', { class: 'empty' }, 'No data'));
  const W = Math.max(container.clientWidth, 280), H = 240, left = 48, right = 12, top = 10, bottom = 28;
  const values = rows.map((row) => Number(row[y]) || 0);
  const highest = Math.max(...values), lowest = Math.min(...values);
  // The round number that an axis ends at: 6 for 5.3, 400 for 371.
  const round = (value) => {
    const magnitude = 10 ** Math.floor(Math.log10(value));
    return ([1, 1.2, 1.6, 2, 2.4, 3, 4, 5, 6, 8, 10].find((m) => m * magnitude >= value) || 10) * magnitude;
  };
  let max = highest > 0 ? round(highest) : 0;
  let min = lowest < 0 ? -round(-lowest) : 0;
  if (type === 'line' && lowest > max * 0.6 && highest > lowest) {
    const unit = 10 ** Math.floor(Math.log10(highest)) / 2;
    min = Math.floor(lowest / unit) * unit;
  }
  if (max === min) max = min + 1;
  const step = (W - left - right) / rows.length;
  const px = (i) => left + step * (i + 0.5);
  const py = (value) => top + (H - top - bottom) * (1 - (value - min) / (max - min));
  const root = svg('svg', { viewBox: `0 0 ${W} ${H}`, role: 'img' });
  for (let i = 0; i <= 4; i++) {
    const value = min + (max - min) * i / 4;
    root.append(svg('line', { class: 'axis', x1: left, x2: W - right, y1: py(value), y2: py(value) }),
      svg('text', { x: left - 6, y: py(value) + 4, 'text-anchor': 'end' }, compact(value)));
  }
  const every = Math.ceil(rows.length / Math.max(2, Math.floor((W - left - right) / 80)));
  rows.forEach((row, i) => {
    if (i % every === 0) root.append(svg('text', { x: px(i), y: H - 8, 'text-anchor': 'middle' }, String(row[x]).slice(0, 12)));
  });
  if (type === 'line') {
    root.append(svg('polyline', { class: 'path', points: values.map((value, i) => px(i) + ',' + py(value)).join(' ') }));
  }
  rows.forEach((row, i) => {
    const tip = svg('title', {}, row[x] + ': ' + number(values[i]));
    root.append(type === 'line'
      ? svg('circle', { class: 'mark', cx: px(i), cy: py(values[i]), r: 3 }, tip)
      : svg('rect', { class: 'mark', x: px(i) - step * 0.35, y: Math.min(py(0), py(values[i])), width: step * 0.7,
        height: Math.abs(py(0) - py(values[i])) }, tip));
  });
  container.append(root);
}

// Draws `rows` as a table. `columns` is a list of [column, title, isNumber].
function table(container, rows, columns) {
  container.replaceChildren();
  if (!rows.length) return container.append(html('div', { class: 'empty' }, 'No data'));
  const head = html('tr', {}, ...columns.map(([, title, isNumber]) => html('th', isNumber ? { class: 'num' } : {}, title)));
  const body = rows.map((row) => html('tr', {}, ...columns.map(([key, , isNumber]) =>
    html('td', isNumber ? { class: 'num' } : {}, isNumber ? number(row[key]) : String(row[key])))));
  container.append(html('table', {}, html('thead', {}, head), html('tbody', {}, ...body)));
}

// Counts the calls of `load`: a response that comes after a newer call started is dropped, so that
// a slow request for the previous selection does not overwrite what the page shows for the current one.
let generation = 0;

async function load() {
  const current = ++generation;
  $('status').textContent = 'Loading…';
  $('error').hidden = true;
  try {
    const country = $('country').value;
    const [daily, countries] = await Promise.all([api('daily', { country }), api('countries')]);
    if (current !== generation) return;
    $('total-orders').textContent = number(daily.reduce((sum, row) => sum + Number(row.orders), 0));
    $('total-revenue').textContent = number(daily.reduce((sum, row) => sum + Number(row.revenue), 0));
    chart($('chart-daily'), daily, { x: 'day', y: 'revenue', type: 'line' });
    chart($('chart-countries'), countries, { x: 'country', y: 'revenue' });
    table($('table-countries'), countries, [['country', 'Country'], ['orders', 'Orders', true], ['revenue', 'Revenue', true]]);
    if ($('country').options.length === 1) $('country').append(...countries.map((row) => html('option', {}, row.country)));
  } catch (error) {
    if (current === generation) showError(error);
  } finally {
    if (current === generation) $('status').textContent = '';
  }
}

$('country').addEventListener('change', load);
$('refresh').addEventListener('click', load);
load();
</script>
</body>
</html>
```

Rules for the script, which the reference follows:

- Every request goes through `api`, which reports a response that is not a success, and the text that came instead of JSON. Every failure ends up in `showError`, on the page, where the user can read it and tell you. Never leave an error only in the console, and never swallow one.
- The page is built with `html` and `svg`, which make elements, and with `textContent`. Do not assign `innerHTML` and do not build markup out of strings: a value with `<` or `&` in it breaks the page.
- Charts are SVG drawn by the script, with a `viewBox`, so that they scale with the page. A `<title>` inside a mark is its tooltip. A chart has to draw whatever a query returns: no rows ("No data"), one row, equal values, zeros, values below zero, and a value that is not a number. `chart` does, and a chart function that you write must too: check for these before `Math.max` and before a division, because a `NaN` in a coordinate leaves the chart empty without an error.
- A change of a control starts a new `load` while the previous one may still wait for its response, and the responses can come in any order. Only the latest `load` may update the page, the error and the status: `load` numbers its calls with `generation` and drops what comes after a newer call started. Keep that in every function that fetches data on a change.
- The addresses of the endpoints are paths from the root (`/orders/api/daily`), never with a host or a port.
- Use what every current browser has: `fetch`, `async`/`await`, `URLSearchParams`, template literals. No modules, no TypeScript, no JSX.
- The colors are CSS variables with a set for the dark scheme. Keep both, and use the variables in what you add.
- Before you send the page, read the script once more as the browser will run it: is every `$('...')` an element that exists in the markup, is every column that it reads a column that its handler returns, is every function that it calls defined, are the brackets and the quotes balanced? There is no second look.

## Where the page is served

The system prompt says which program you run in.

**`clickhouse-client`**, or the client embedded into the server: the server already has an HTTP interface. Find its port with `SELECT getServerPort('http_port')`; if that fails, the server has only the secure one, `SELECT getServerPort('https_port')`, and the address starts with `https://`. The host is the one that the client is connected to, which the system prompt names; when it does not, write the host as `<host of the server>` for the user to fill in. The address of the page is `http://<host>:<port>/orders`. The browser asks for the name and the password of a ClickHouse user, unless the default user has no password.

**`clickhouse-local`**: there is no server besides this process, and it listens to nothing until `SYSTEM START LISTEN HTTP` is run. That statement starts the HTTP interface on the local machine (`localhost`, the port of the `--http_port` option, 8123 by default); running it again changes nothing. After it, `SELECT getServerPort('http_port')` returns the port, and the address of the page is `http://localhost:<port>/orders`. If the statement fails with `Address already in use`, another program has the port, often a ClickHouse server on the same machine: tell the user to start `clickhouse-local` again with another port (`clickhouse-local --http_port 8124`) and to ask you again, and stop there. The page is served while this `clickhouse-local` runs. The handlers stay after it exits if it keeps its data, but the HTTP interface does not: the user runs `SYSTEM START LISTEN HTTP` again in the next session. Say so in the last message. The data of `clickhouse-local` is often in files: a handler can read `file('/full/path/data.parquet')` like any query, and a full path is the one that always works. A query of yours that reads a file goes through `run_query`, because the read-only tool does not read files.

`CREATE HANDLER`, `ALTER HANDLER`, `DROP HANDLER` and `SYSTEM START LISTEN` change the server, so they go through `run_query` and the user confirms each call. If a statement is refused for a missing privilege (`CREATE HANDLER` and `SHOW HANDLERS` are grants of their own), tell the user which grant is missing instead of trying another way.
