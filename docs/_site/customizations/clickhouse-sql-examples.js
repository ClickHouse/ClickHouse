// Enhance Mintlify's SQL fences with the query box from https://trillionrows.com/.
(function () {
  'use strict';
  if (customElements.get('ch-sql-example')) return;

  const CH = 'https://play.clickhouse.com';
  const AS_USER = { user: 'play' };
  const DB = 'datasets';
  const generators = new Set(['numbers', 'numbers_mt', 'zeros', 'zeros_mt', 'values',
    'generate_series', 'generateseries', 'generaterandom']);
  const endFrom = new Set(['WHERE', 'PREWHERE', 'GROUP', 'ORDER', 'LIMIT', 'HAVING',
    'QUALIFY', 'WINDOW', 'UNION', 'INTERSECT', 'EXCEPT', 'FORMAT', 'SELECT']);
  const writes = new Set(['INSERT', 'UPDATE', 'DELETE', 'ALTER', 'CREATE', 'DROP', 'TRUNCATE',
    'RENAME', 'ATTACH', 'DETACH', 'KILL', 'GRANT', 'REVOKE', 'OPTIMIZE', 'BACKUP', 'RESTORE']);
  const select = new Set(['SELECT', 'WITH', 'FROM']);
  const TT = { Comment: 1, BareWord: 2, QuotedIdentifier: 5 };

  // Look up metadata once, only when needed. Play also restricts which
  // settings the public user may change. This request contains no example text.
  let catalog;
  async function loadCatalog() {
    const params = new URLSearchParams({ ...AS_USER, query:
      `SELECT groupArray(name) AS tables,
              (SELECT groupArray(name) FROM system.settings WHERE NOT readonly) AS settings
       FROM system.tables WHERE database = 'datasets' FORMAT JSONEachRow` });
    const response = await fetch(CH + '/?' + params, { credentials: 'omit' });
    if (!response.ok) throw new Error('Play catalog unavailable');
    const { tables, settings } = await response.json();
    return { tables: new Set(tables), settings: new Set(settings) };
  }

  function playCatalog() {
    return catalog ??= loadCatalog().catch(() => ({ tables: new Set(), settings: new Set() }));
  }

  // Play enforces read-only access. This check decides where to offer Run.
  // Keep strings and quoted identifiers as single tokens throughout.
  async function runnable(sql, tokens) {
    if (!tokens) return false;
    if (tokens.map(t => t.token).join('') !== sql) return false; // lexer stopped on an error
    const words = tokens.filter(t => t.type > TT.Comment);
    if (words.at(-1)?.token === ';') words.pop();
    const key = words.map(t => t.type === TT.BareWord ? t.token.toUpperCase() : t.token);
    if (key.length < 2 || key.includes(';')) return false;
    const name = i => {
      const t = words[i];
      if (t?.type === TT.BareWord) return t.token;
      if (t?.type === TT.QuotedIdentifier) return t.token.slice(1, -1);
      return null;
    };

    // Metadata queries must name exactly one table, or the datasets database.
    if (key[0] === 'SHOW' && key[1] === 'TABLES') {
      return key.length === 2 || (key.length === 4 && ['FROM', 'IN'].includes(key[2]) && name(3) === DB);
    }
    if (['DESC', 'DESCRIBE', 'EXISTS'].includes(key[0]) || (key[0] === 'SHOW' && key[1] === 'CREATE')) {
      let i = key[0] === 'SHOW' ? 2 : 1;
      if (key[i] === 'TABLE') ++i;
      if (name(i) === DB && key[i + 1] === '.') i += 2;
      return i === key.length - 1 && !!name(i) && (await playCatalog()).tables.has(name(i));
    }
    if (!select.has(key[0]) && key[0] !== 'EXPLAIN') return false;

    // Track comma joins and CTE names independently in each nested query.
    const tables = [];
    const settings = [];
    const scopes = [];
    let scope = { ctes: new Set() };
    function source(i) {
      if (key[i] === '(') return select.has(key[i + 1]);
      let table = name(i);
      if (!table) return false;
      if (key[i + 1] === '(') return generators.has(table.toLowerCase());
      if (key[i + 1] === '.') {
        if (table !== DB || !name(i + 2) || ['.', '('].includes(key[i + 3])) return false;
        table = name(i + 2);
      } else if (scope.ctes.has(table)) return true;
      tables.push(table);
      return true;
    }

    for (let i = 0; i < key.length; ++i) {
      const k = key[i], next = key[i + 1];
      if (writes.has(k) || k === 'INTO' || k === 'PARALLEL' || k === 'FRAMING_OUTPUT_FORMAT') return false;
      // Unbound parameters and syntax templates such as `SELECT <column name>`.
      if (k === '{' || k === '?' || (k === '.' && next === '.') ||
          (k === '<' && name(i + 1) && (key[i + 2] === '>' || (name(i + 2) && key[i + 3] === '>')))) return false;
      if (next === '(' && /^(DICTGET|DICTHAS|DICTISIN|JOINGET|PG_WAL_|PG_XLOG_|PG_DROP_|PG_RELOAD_)/.test(k)) return false;
      if (k === 'SETTINGS' || (k === ',' && scope.settings)) {
        const setting = name(i + 1);
        if (!setting || key[i + 2] !== '=' || !/^(chart_|output_format_|join_use_nulls$|union_default_mode$)/.test(setting)) return false;
        settings.push(setting);
        scope.settings = true;
        scope.from = false;
      } else if (k === '(' || k === '[') {
        scopes.push(scope);
        scope = { close: k === '(' ? ')' : ']', ctes: new Set(scope.ctes), fn: key[i - 1] };
      } else if (k === ')' || k === ']') {
        if (scope.close !== k) return false;
        scope = scopes.pop();
      } else if (k === 'WITH') {
        scope.with = true;
      } else if (scope.with && k === 'AS' && next === '(' && select.has(key[i + 2])) {
        scope.ctes.add(name(i - 1));
      } else if (k === 'FROM' && !scope.select && ['EXTRACT', 'SUBSTRING', 'TRIM'].includes(scope.fn)) {
        continue;
      } else if (k === 'FROM' || (k === 'JOIN' && key[i - 1] !== 'ARRAY') || (k === ',' && scope.from)) {
        if (!source(i + 1)) return false;
        scope.from = true;
      } else if (k === 'IN' && scope.fn !== 'POSITION' && name(i + 1)) {
        if (!source(i + 1)) return false;
      } else if (endFrom.has(k) || (k === 'JOIN' && key[i - 1] === 'ARRAY')) {
        scope.from = false;
        if (k === 'SELECT') { scope.select = true; scope.with = false; }
      }
    }
    if (scopes.length || !scope.select || ['SELECT', ',', 'FROM', 'AS', 'UNION'].includes(key.at(-1))) return false;
    if (!tables.length && !settings.length) return true;
    const available = await playCatalog();
    return tables.every(table => available.tables.has(table)) &&
           settings.every(setting => available.settings.has(setting));
  }

  function loadScript(src, integrity) {
    return new Promise((resolve, reject) => {
      const script = document.createElement('script');
      script.src = src;
      script.integrity = integrity;
      script.crossOrigin = 'anonymous';
      script.onload = resolve;
      script.onerror = () => reject(new Error('Failed to load ' + src));
      document.head.appendChild(script);
    });
  }

  // Load the same version of Play as the query box, only on pages that use it.
  let ready;
  function loadPlay() {
    return ready ??= loadScript(PLAY_SRC, INTEGRITY).then(() => {
      if (!window.Play) throw new Error('Play components unavailable');
      syncTheme();
      new MutationObserver(syncTheme).observe(document.documentElement, { attributes: true, attributeFilter: ['class'] });
      return createQueryBox(window.Play);
    });
  }

  async function renderExplainGraph(el, signal) {
    // Play loads Viz.js from `/js/` on the ClickHouse server. Supply the same
    // bytes as `programs/server/js/viz-standalone.js` from the docs CDN.
    // Play still handles lazy loading, caching and retrying a failed load.
    el._loadJS = () => loadScript(
      'https://cdn.jsdelivr.net/npm/@viz-js/viz@3.7.0/lib/viz-standalone.js',
      'sha384-i+v7oCPJ8QTKrbo62sFd5ciuyBpET/wrNVPzWaU9OMVV1mjHocQfVvjbfPHJNOmT'
    );
    try {
      await el.renderGraph(() => !signal.aborted);
    } catch (error) {
      // Keep the server's DOT output alongside the rendering error.
      if (!signal.aborted) el.updateRaw(el.explainGraph);
      throw error;
    }
  }

  async function runExample(input, out, buttons, runInto, Play) {
    const sql = input.value;
    const tokens = await Play.tokenizeOrNull(sql);
    const allowed = await runnable(sql, tokens);
    if (!input.isConnected || input.value !== sql) return;
    if (!allowed) {
      input.setCustomValidity('Use a single read-only query with no tables or tables from Play’s datasets database. Check that Play allows any SETTINGS.');
      input.reportValidity();
      return;
    }
    return runInto(sql, out, buttons);
  }

  // Explicit output formats don't use pagination. Bound the amount of data
  // buffered for the preview even if a reader removes a LIMIT in the editor.
  function previewReader(response) {
    const reader = response.body.getReader();
    let size = 0;
    return {
      cancel: () => reader.cancel(),
      async read() {
        const chunk = await reader.read();
        if (!chunk.done && (size += chunk.value.byteLength) > 16 * 1024 * 1024) {
          await reader.cancel();
          throw new Error('Result exceeds the 16 MiB preview limit. Add a LIMIT or open the query in Play.');
        }
        return chunk;
      }
    };
  }

  function observeWidth(editor, fit) {
    let width = editor.clientWidth;
    const observer = new ResizeObserver(() => {
      if (width === editor.clientWidth) return;
      width = editor.clientWidth;
      fit();
    });
    observer.observe(editor);
    editor.getRootNode().host.resize = observer;
  }

  // Function reference pages can have hundreds of examples. Constructing an
  // editor measures the layout, so only do that close to the viewport.
  const visible = new IntersectionObserver(entries => {
    for (const { target, isIntersecting } of entries) {
      if (!isIntersecting) continue;
      visible.unobserve(target);
      target.activate?.();
    }
  }, { rootMargin: '600px' });

  class SqlExample extends HTMLElement {
    static enhance(block, sql, tokens) {
      // Explicit `RunnableCode` snippets have their own controls and database.
      if (block.closest('div.not-prose[style*="inline-size"]') ||
          block.querySelector('ch-sql-example')) return;
      const title = block.querySelector('[data-component-part="code-block-header-filename"]')?.textContent.trim();
      if (/^(response|output|result|syntax)$/i.test(title)) return;
      const el = new SqlExample();
      el.activate = async () => {
        if (!await runnable(sql, tokens)) return el.remove();
        const mount = await loadPlay().catch(() => null);
        if (!mount || !el.isConnected) return el.remove();
        el.mount(mount, sql, title);
        el.activate = null;
      };
      block.appendChild(el);
      visible.observe(el);
    }

    mount(mount, sql, title) {
      this.toggleAttribute('dark', document.documentElement.classList.contains('dark'));
      const root = this.attachShadow({mode: 'open'});
      root.adoptedStyleSheets = [styles];
      // Keep backticks and tildes typed here away from the terminal shortcut.
      root.addEventListener('keydown', e => {
        if (e.key === '`' || e.key === '~') e.stopPropagation();
      });
      root.innerHTML = '<div class="card"><div class="head"><span class="t"></span>' +
        '<span class="icons"><button type="button" class="ico copy">copy</button>' +
        '<button type="button" class="ico run" title="Run on ClickHouse Play (Ctrl/⌘ + Enter)">run</button>' +
        '</span></div></div>';
      root.querySelector('.t').textContent = title || 'SQL';
      const { input, out } = mount(root.querySelector('.card'), sql, root.querySelector('.run'));
      input.setAttribute('aria-label', 'SQL query');
      input.addEventListener('input', () => input.setCustomValidity(''));
      root.querySelector('.play-backdrop').setAttribute('aria-hidden', 'true');
      const copy = root.querySelector('.copy');
      copy.onclick = async () => {
        await navigator.clipboard.writeText(input.value);
        copy.textContent = 'copied';
        setTimeout(() => { copy.textContent = 'copy'; }, 1200);
      };
      this.out = out;
      this.setAttribute('ready', '');
    }

    disconnectedCallback() {
      visible.unobserve(this);
      this.resize?.disconnect();
      this.shadowRoot?.querySelector('.menu')?.close();
      this.out?._runner?.cancel();
    }
  }

  // Play reads `data-theme` when choosing the SVG chart stylesheet. Mintlify
  // sets the effective theme on the root class, including in system mode.
  function syncTheme() {
    const html = document.documentElement;
    html.dataset.theme = html.classList.contains('dark') ? 'dark' : 'light';
    for (const el of document.querySelectorAll('ch-sql-example')) {
      el.toggleAttribute('dark', html.dataset.theme === 'dark');
      el.out?._runner?.result.applyThemeToImage();
    }
  }

  // BEGIN trillionrows.com query box
  // Generated by `docs/_site/scripts/update_sql_examples.py` from
  // https://github.com/ClickHouse/datasets/tree/f0986a33ccbe86f6ee25d411fb692af9a5f9286d/site/static
  // `app.js` and `style.css` (CC BY-NC-SA 4.0) adapted for Mintlify.
  // `play.js` and `play.css` are extracted from ClickHouse's `play.html` (Apache-2.0).
  const PLAY_SRC = 'https://cdn.jsdelivr.net/gh/ClickHouse/datasets@f0986a33ccbe86f6ee25d411fb692af9a5f9286d/site/static/play.js';
  const INTEGRITY = 'sha384-GgzYYqns+hr4dpwsoOkQ+HxMdfaWZfJXLLfq9oAZr7I1d4m+wqM5OgS9ObDo4Lyv';
  const BOX_CSS = `
.play
{

    color-scheme: light;
    --background-color-rotate: 215;
    --background-color: oklch(96% 0.0296 var(--background-color-rotate));

    --active-tab-top-color: oklch(96% 0.09 var(--background-color-rotate));
    --element-background-color: #FFF;
    --element-color-ok: #080;
    --element-background-color-fail: #FEE;
    --bar-color: #FF8;
    --bar-color-negative: #FEE;

    --viz-cell-lightness: 88%;
    --viz-cell-chroma: 0.09;

    --graph-node-color: #FFF;
    --graph-cluster-color: #D3D3D3;
    --border-color: #CCC;
    --shadow-color: rgba(0, 0, 0, 0.1);
    --button-color: #FF0;
    --text-color: #000;
    --text-color-active: #000;
    --button-active-color: #FE0;
    --button-active-text-color: #000;
    --misc-text-color: #888;

    --progress-text-peak-color: #000;
    --progress-text-peak-fraction: 1;

    --metric-c0: #b0b4ba;
    --metric-c1: #8a8f96;
    --metric-c2: #15803d;
    --metric-c3: #a16207;
    --metric-c4: #c2410c;
    --metric-c5: #9a3412;
    --metric-c6: #dc2626;
    --error-color: #FEE;
    --table-header-color: #EEE;

    --active-control-color: #F0F;

    --icon-backdrop: rgba(238, 238, 238, 0.9);
    --table-hover-filter: brightness(0.9);
    --link-color: #06D;
    --logo-color: #FFF;
    --border-color-selected: #F80;
    --menu-toggle-color: #000;
    --menu-icon-color: #24292f;

    --progress-color: #0C4;
    --table-size-bar-color: #FFF;

    --selection-color: #FFF;
    --selection-background-color: #456;
    --current-query-background-color: #FFF4E0;

    --syntax-default:    var(--text-color-active);
    --syntax-keyword:    var(--text-color-active);
    --syntax-identifier: #00838F;
    --syntax-function:   #875F00;
    --syntax-number:     #008700;
    --syntax-string:     #006400;
    --syntax-qident:     #008B8B;
    --syntax-comment:    #757575;
    --syntax-operator:   var(--text-color-active);
    --syntax-error:      #B71C1C;

    --syntax-bracket-0:  #A31515;
    --syntax-bracket-1:  #8A4B00;
    --syntax-bracket-2:  #6B5D00;
    --syntax-bracket-3:  #1B5E3A;
    --syntax-bracket-4:  #0D3C8C;
    --syntax-bracket-5:  #4A2A85;
    --syntax-bracket-6:  #8A0F42;

    --json-default:      #FFF;
    --json-key:          #00CDCD;
    --json-string:       #00CD00;
    --json-number:       #CDCD00;
}

:host([dark]) .play,
.play-dark
{
    color-scheme: dark;
    --background-color-rotate: 250;
    --background-color: oklch(15% 0.0296 var(--background-color-rotate));

    --active-tab-top-color: oklch(28% 0.0296 var(--background-color-rotate));
    --element-background-color: #000;
    --element-color-ok: #8F8;
    --element-background-color-fail: #300;
    --bar-color: #320;
    --bar-color-negative: #311;

    --viz-cell-lightness: 38%;
    --viz-cell-chroma: 0.08;

    --graph-node-color: #111;
    --graph-cluster-color: #2A2A2A;
    --border-color: #444;
    --shadow-color: rgba(0, 0, 0, 0.1);
    --text-color: #CCC;
    --text-color-active: #FFF;
    --button-color: rgb(250 255 105);
    --button-text-color: #000;
    --button-active-color: #FE0;
    --button-active-text-color: #000;
    --misc-text-color: #888;

    --progress-text-peak-color: #FFF;
    --progress-text-peak-fraction: 0.25;

    --metric-c0: #4b4b4b;
    --metric-c1: #808080;
    --metric-c2: #34d058;
    --metric-c3: #e3b341;
    --metric-c4: #f0883e;
    --metric-c5: #ffd33d;
    --metric-c6: #f85149;
    --error-color: #400;
    --table-header-color: #102020;
    --active-control-color: #FF0;
    --icon-backdrop: rgba(16, 32, 32, 0.9);
    --table-hover-filter: contrast(0.9) brightness(2);
    --link-color: #4BDAF7;
    --logo-color: #444;
    --border-color-selected: #FF0;
    --menu-toggle-color: #FF0;
    --menu-icon-color: #FFF;

    --progress-color: #FF0;
    --table-size-bar-color: #104050;

    --selection-color: #000;
    --selection-background-color: #FF8;
    --current-query-background-color: #442;

    --syntax-keyword:    var(--text-color-active);
    --syntax-identifier: #00CDCD;
    --syntax-function:   #CDCD00;
    --syntax-number:     #00D700;
    --syntax-string:     #00CD00;
    --syntax-qident:     #00D7D7;
    --syntax-comment:    #9E9E9E;
    --syntax-operator:   var(--text-color-active);
    --syntax-error:      #FF6E40;

    --syntax-bracket-0:  #FF9999;
    --syntax-bracket-1:  #FFD3A6;
    --syntax-bracket-2:  #F7FCC0;
    --syntax-bracket-3:  #9BFAB8;
    --syntax-bracket-4:  #BFF3FF;
    --syntax-bracket-5:  #D7C4FC;
    --syntax-bracket-6:  #FFB0DE;

    --json-default:      #000;
    --json-key:          #00838F;
    --json-string:       #006400;
    --json-number:       #875F00;
}

.q-syntax .q-active { background-color: var(--current-query-background-color); }
.q-syntax .q-kw  { color: var(--syntax-keyword); font-weight: bold; }
.q-syntax .q-id  { color: var(--syntax-identifier); }
.q-syntax .q-fn  { color: var(--syntax-function); }
.q-syntax .q-num { color: var(--syntax-number); }
.q-syntax .q-str { color: var(--syntax-string); }
.q-syntax .q-qid { color: var(--syntax-qident); }
.q-syntax .q-com { color: var(--syntax-comment); font-style: italic; }
.q-syntax .q-op  { color: var(--syntax-operator); }
.q-syntax .q-err { color: var(--syntax-error); text-decoration: underline wavy; }
.q-syntax .q-err-pos { background-color: color-mix(in srgb, var(--syntax-error) 40%, transparent); border-radius: 2px; }
.q-syntax .q-err-pos-end { display: inline-block; width: 0; border-left: 2px solid var(--syntax-error); margin: 0 -1px; }
.q-syntax .q-br0 { color: var(--syntax-bracket-0); }
.q-syntax .q-br1 { color: var(--syntax-bracket-1); }
.q-syntax .q-br2 { color: var(--syntax-bracket-2); }
.q-syntax .q-br3 { color: var(--syntax-bracket-3); }
.q-syntax .q-br4 { color: var(--syntax-bracket-4); }
.q-syntax .q-br5 { color: var(--syntax-bracket-5); }
.q-syntax .q-br6 { color: var(--syntax-bracket-6); }
.q-syntax .q-br-match
{
    font-weight: bold;
    background-color: color-mix(in srgb, var(--syntax-default) 20%, transparent);
    border-radius: 0.15rem;
}
.q-syntax .q-underline { text-decoration: underline; }

.num-sep
{
    display: inline-block;
    width: 0.25ch;
}

.play .monospace, .play-input, .play-backdrop
{

    font-family: DejaVu Sans Mono, Liberation Mono, MonoLisa, Consolas, monospace;
}

.play-input
{
    border: 1px solid var(--border-color);

    font-size: 11pt;
    padding: 0.25rem;
    background-color: var(--element-background-color);
}

.play-input:focus
{
    color: var(--text-color-active);
}

.play-input
{
    display: block;
    position: relative;
    z-index: 1;

    height: 20vh;

    width: 100%;
    min-width: 100%;
    max-width: 100%;
    margin-top: -1px;
    resize: none;
}

.play-input.has-backdrop
{
    background: transparent;
    color: transparent;
    caret-color: var(--text-color-active);
}

.play-backdrop
{
    display: none;
    position: absolute;
    inset: 0;
    overflow: hidden;
    pointer-events: none;
    z-index: 0;

    font-family: DejaVu Sans Mono, Liberation Mono, MonoLisa, Consolas, monospace;
    font-size: 11pt;
    line-height: normal;
    padding: 0.25rem;
    border: 1px solid transparent;
    white-space: pre-wrap;
    word-wrap: break-word;
    overflow-wrap: break-word;
    background-color: var(--element-background-color);

    color: var(--syntax-default);
}

.play-backdrop::highlight(query-selection)
{
    color: var(--selection-color);
    background-color: var(--selection-background-color);
}

.play-editor
{
    position: relative;
}
:host { --mono: "Ioskeley Mono", "IBM Plex Mono", "Liberation Mono", Hack, monospace; }

:host {
  --bg: #ffffff; --fg: #000000; --dim: #000000; --line: #c8c8c8;
  --accent: #008fff; --magenta: #f0f;
  --code-bg: #0e0e0e; --code-fg: #ffffff; --tag-bg: #ffffff; --hit: #ffff00;

  --bar-from: #b4b4b4;
  --bar-to: var(--bg);
  --scroll-thumb: #c0c0c0; --scroll-thumb-hover: #9a9a9a;

  --chip-bg: #ededed; --chip-fg: #000000;

  --inline-bg: #ededed;
  --stop: #c62828;

  --header: #000000;

  color-scheme: light;
}
:host([dark]) {

  --bg: #000000; --fg: #cccccc; --dim: #888888; --line: #3a3a3a;
  --accent: #6cf; --magenta: #f0f;
  --code-bg: #0e0e0e; --code-fg: #ffffff; --tag-bg: #000000; --hit: #ffff00;

  --bar-from: #6e6e6e;
  --scroll-thumb: #3a3a3a; --scroll-thumb-hover: #5a5a5a;
  --chip-bg: #1f1f1f; --chip-fg: #e0e0e0;
  --inline-bg: #1f1f1f;
  --stop: #ff6e40;
  --header: #ffff00;
  color-scheme: dark;
}

* { box-sizing: border-box; border-radius: 0 !important; }
.play, query-result, query-progress { font-family: var(--mono); }
.card { border-top: 1px solid var(--line); margin: 0; }

.card > .head {
  padding: 10px 16px; background: var(--chip-bg); color: var(--chip-fg);
  display: flex; justify-content: space-between; align-items: center; gap: 10px;
}
.card > .head .t { font-weight: 700; font-size: 16px; color: var(--header); }
.editor .play-input {
  scrollbar-width: thin;
  scrollbar-color: var(--border-color) var(--element-background-color);
}
.editor .play-input::-webkit-scrollbar { width: 8px; height: 8px; }
.editor .play-input::-webkit-scrollbar-track { background: var(--element-background-color); }
.editor .play-input::-webkit-scrollbar-thumb { background: var(--border-color); }
.editor .play-input::-webkit-scrollbar-thumb:hover { background: var(--misc-text-color); }

.out { scrollbar-width: thin; scrollbar-color: var(--line) var(--bg); }
.out:not(:empty) { padding-bottom: 1.55rem; }

.editor, .card > .sql { border-top: 1px solid var(--line); }
.editor { margin: 0; }

.editor-grip {
  position: absolute; left: 0; right: 0; bottom: 0; height: 6px;
  z-index: 3; cursor: ns-resize; touch-action: none;
}
.editor-grip::after {
  content: ''; position: absolute; left: 50%; bottom: 1px; width: 30px; height: 2px;
  margin-left: -15px; border-radius: 1px; background: var(--misc-text-color);
  opacity: 0; transition: opacity 0.12s;
}

@media (hover: hover) {
  .play-editor:hover .editor-grip::after { opacity: 0.45; }
  .editor-grip:hover::after { opacity: 0.9; }
}
@media (hover: none) { .editor-grip::after { opacity: 0.45; } }
.play-editor.resizing .editor-grip::after { opacity: 0.9; }

.play-editor.resizing, .play-editor.resizing * { cursor: ns-resize; user-select: none; }

.editor .editor-run {
  position: absolute; right: 12px; bottom: 10px; z-index: 2;
  font-size: 13px; padding: 2px 10px; opacity: 0.85;
}
@media (hover: hover) { .editor .editor-run:hover { opacity: 1; } }
.editor .play-input, .editor .play-backdrop {
  font-size: 14px; line-height: 1.45; padding: 12px 16px;
}

.editor .play-input { height: auto; margin-top: 0; }

textarea, input { outline: none; }
textarea:focus, input:focus { outline: none; }

.out:not(:empty) { border-top: 1px solid var(--line); }

.out query-progress { padding: 6px 16px; }
.out query-result {
  display: block;
  font-size: 12px;

  border-top: 1px solid var(--border-color);
  border-bottom: 1px solid var(--border-color);
  --result-top-margin: 0;

  --result-max-height: none;
  --result-max-width: 100%;
  --result-overflow: auto hidden;
  --result-header-top: 0;
  --result-header-border: var(--border-color);
  --result-hint-top: 100%;
  --result-hint-shift: none;
  --result-last-resizer-right: 0px;
}

.card:has(.editor .play-input:focus) .ico.run {
  background: #ffff00; border-color: #ffff00; color: #000000;
}

.card .ico.run.stopping,
.card:has(.editor .play-input:focus) .ico.run.stopping {
  background: var(--bg); border-color: var(--stop); color: var(--stop); font-weight: 700;
}

button, .ico {
  font-family: inherit; font-size: 14px; padding: 4px 12px; border: 1px solid var(--line);
  background: var(--bg); color: var(--fg); cursor: pointer;
}
@media (hover: hover) { button:hover, .ico:hover { border-color: var(--accent); color: var(--accent); } }
button:disabled { opacity: .5; cursor: default; }

.ico.open-play { display: inline-flex; align-items: center; align-self: stretch; padding: 0 8px; }
.ico.open-play svg { display: block; }

.icons { display: flex; gap: 6px; align-items: center; justify-content: flex-end; }

.menu {
  position: fixed; background: var(--bg); border: 1px solid var(--fg);
  padding: 4px 0; z-index: 10000; min-width: 210px;
}
.menu a { display: block; padding: 5px 14px; color: var(--fg); font-size: 14px; }
.menu a:hover { background: var(--accent); color: var(--bg); text-decoration: none; }
.menu .sep { border-top: 1px solid var(--line); margin: 4px 0; }
.menu .lbl { padding: 4px 14px; color: var(--dim); font-size: 12px; text-transform: uppercase; letter-spacing: .6px; }
.menu .unit { color: inherit; opacity: .6; }

.menu .dlform { display: flex; flex-direction: column; gap: 8px; padding: 6px 14px 10px; }
.menu .dlform label { display: flex; align-items: center; gap: 8px; font-size: 14px; }
.menu .dlform select, .menu .dlform input {
  flex: 1; font-family: inherit; font-size: 14px; padding: 3px 4px;
  background: var(--bg); color: var(--fg); border: 1px solid var(--line);
}
.menu .dlform .go { font-weight: 700; }

@media (hover: none) and (pointer: coarse) {
  button, .ico, #theme, #stars { padding-top: 7px; padding-bottom: 7px; }
  .editor .editor-run { padding: 6px 14px; }
  .tagbar .tag { padding: 5px 10px; }
  .menu a { padding: 9px 14px; }
  .editor .play-input, .editor .play-backdrop,
  .menu .dlform select, .menu .dlform input { font-size: 16px; }
}
`;

  function createQueryBox(Play) {
    const $ = (s, r) => (r || document).querySelector(s);
    const $$ = (s, r) => Array.from((r || document).querySelectorAll(s));

    const FORMAT = 'JSONStringsEachRowWithProgress';

    const RESULT_SHADOW_CSS = '#data-unparsed { line-height: 1.2; }';

    const BINARY_FORMATS = {
      native: 'native', parquet: 'parquet', arrow: 'arrow', arrowstream: 'arrow', orc: 'orc',
      avro: 'avro', rowbinary: 'bin', rowbinarywithnames: 'bin', rowbinarywithnamesandtypes: 'bin',
      capnproto: 'capnp', protobuf: 'pb', protobufsingle: 'pb', protobuflist: 'pb',
      msgpack: 'msgpack', bsoneachrow: 'bson',
    };

    function binaryExtension(format, bytes) {
      const known = BINARY_FORMATS[String(format).toLowerCase()];
      if (known) return known;
      const head = bytes.subarray(0, 1024);
      for (let i = 0; i < head.length; ++i) if (head[i] === 0) return String(format).toLowerCase();
      return null;
    }

    function downloadBody(buffer, filename) {
      const url = URL.createObjectURL(new Blob([buffer], { type: 'application/octet-stream' }));
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();

      setTimeout(() => URL.revokeObjectURL(url), 30000);
    }

    function openMenu(btn, html) {
      btn.getRootNode().querySelector('.menu')?.close();
      const m = document.createElement('div');
      m.className = 'menu';
      m.innerHTML = html;
      btn.getRootNode().appendChild(m);
      const r = btn.getBoundingClientRect();
      m.style.top = (r.bottom + 4) + 'px';
      m.style.left = Math.max(8, r.right - m.offsetWidth) + 'px';
      const close = () => {
        m.remove();
        document.removeEventListener('click', outside);
        document.removeEventListener('keydown', key);
      };
      const outside = ev => { if (!ev.composedPath().includes(m)) close(); };
      const key = ev => { if (ev.key === 'Escape') { close(); btn.focus(); } };

      setTimeout(() => {
        document.addEventListener('click', outside);
        document.addEventListener('keydown', key);
      }, 0);
      m.close = close;
      return m;
    }

    const RESULT_FORMATS = [
      ['CSV', 'CSV'], ['CSVWithNames', 'CSVWithNames'], ['TSV', 'TSV'], ['JSON', 'JSON'],
      ['NDJSON', 'JSONLines'], ['Parquet', 'Parquet'], ['Markdown', 'Markdown'],
    ];
    const RESULT_DEFAULT_FORMAT = 'NDJSON';
    const RESULT_EXTENSIONS = { CSVWithNames: 'csv', NDJSON: 'jsonl', JSONEachRow: 'jsonl', Markdown: 'md' };

    function resultExtension(format) {
      const ext = RESULT_EXTENSIONS[format] || BINARY_FORMATS[format.toLowerCase()] || format.toLowerCase();
      return ext.replace(/[^a-z0-9_]/g, '') || 'out';
    }

    let downloadFrame = null;

    async function fromServer(promise) {
      try { return await promise; }
      catch (e) {
        if (e.name !== 'AbortError') e.connectionLost = true;
        throw e;
      }
    }

    async function reportDownloadFailure(action, query) {
      const ctl = new AbortController();
      const body = new FormData();
      body.append('query', query);
      let error;
      try {
        const r = await fromServer(fetch(action, { method: 'POST', body, signal: ctl.signal }));
        if (r.ok) { ctl.abort(); error = 'The server did not send the file. Try the download again.'; }
        else error = (await fromServer(r.text())).trim();
      } catch (e) {
        error = e;
      }
      alert('The download failed:\n\n' + error);
    }

    async function downloadResult(runner, format) {
      const sql = runner.sql;
      if (!sql) return;

      let framing = null;
      try { framing = await Play.detectFramingSetting(sql); } catch (e) {  }
      if (framing && (framing.user_framing || framing.user_sets_session_framing)) {
        alert('This query chooses its own framing_output_format, which overrides the download ' +
              'format, so the file would contain framing packets instead of ' + format + '. Remove ' +
              'the framing_output_format setting from the query to download the result as ' + format + '.');
        return;
      }

      let clause = null;
      try { clause = await Play.detectExplicitFormatClause(sql); } catch (e) {  }
      const query = clause ? sql.slice(0, clause.start) + sql.slice(clause.end) : sql;

      const ext = resultExtension(format);
      const params = new URLSearchParams({
        ...AS_USER,
        database: DB,
        enable_http_compression: '1',

        use_query_cache: '1', enable_reads_from_query_cache: '1', enable_writes_to_query_cache: '0',
        query_cache_nondeterministic_function_handling: 'save',
        framing_output_format: 'None',
        default_format: format,
        http_response_headers: "{'Content-Disposition':'attachment; filename=\"result." + ext + "\"'}",
      });
      const shape = Play.shapeUrlParams({
        sortColumns: runner.cell.sortColumns, filters: runner.cell.filters,
        pagination: { page: 0, size: 0 },
      });

      if (!downloadFrame) {
        downloadFrame = document.createElement('iframe');
        downloadFrame.name = 'ds-download';
        downloadFrame.hidden = true;
        document.body.appendChild(downloadFrame);
      }
      const action = CH + '/?' + params + shape;
      downloadFrame.onload = () => {

        let doc = null;
        try { doc = downloadFrame.contentDocument; } catch (e) {  }
        if (doc && doc.URL === 'about:blank') return;
        reportDownloadFailure(action, query);
      };

      const form = document.createElement('form');
      form.method = 'POST';
      form.action = action;
      form.enctype = 'multipart/form-data';
      form.target = downloadFrame.name;
      form.hidden = true;
      const input = document.createElement('input');
      input.type = 'hidden';
      input.name = 'query';
      input.value = query;
      form.appendChild(input);
      document.body.appendChild(form);
      form.submit();
      form.remove();
    }

    function showResultDownload(btn, runner) {
      const m = openMenu(btn,
        '<div class="lbl">Download result</div>' +
        '<div class="dlform">' +
          '<label>Format <select class="fmt">' +
            RESULT_FORMATS.map(f => '<option value="' + f[0] + '"' +
              (f[0] === RESULT_DEFAULT_FORMAT ? ' selected' : '') + '>' + f[1] + '</option>').join('') +
            '<option value="other">Other…</option></select></label>' +
          '<input class="other" type="text" hidden placeholder="Format name, e.g. Arrow, Avro">' +
          '<button type="button" class="go">Download</button>' +
        '</div>');
      const select = $('.fmt', m), other = $('.other', m);
      select.focus();
      select.addEventListener('change', () => {
        other.hidden = select.value !== 'other';
        if (!other.hidden) other.focus();
      });
      const go = () => {
        const format = select.value === 'other' ? other.value.trim() : select.value;
        if (!format) { other.focus(); return; }
        m.close();
        downloadResult(runner, format);
      };
      $('.go', m).addEventListener('click', go);
      other.addEventListener('keydown', e => { if (e.key === 'Enter') go(); });
    }

    function styleResultShadow(el) {
      try {
        const sheet = new CSSStyleSheet();
        sheet.replaceSync(RESULT_SHADOW_CSS);
        el.shadowRoot.adoptedStyleSheets = el.shadowRoot.adoptedStyleSheets.concat(sheet);
      } catch (e) {

        const style = document.createElement('style');
        style.textContent = RESULT_SHADOW_CSS;
        el.shadowRoot.appendChild(style);
      }
    }

    const ROWS_PER_PAGE = 25;

    function shapeKey(sql) {
      return String(sql === undefined || sql === null ? '' : sql).trim().replace(/;+\s*$/, '').trim();
    }

    class Runner {

      constructor(host) {
        host.classList.add('play');
        host.innerHTML = '<query-progress></query-progress><query-result tabindex="0"></query-result>';
        this.progress = $('query-progress', host);
        this.result = $('query-result', host);
        styleResultShadow(this.result);
        this.cell = Play.newCell(this.result, this.progress);
        this.cell.tab.cancel = () => this.cancel();

        this.pageSize = ROWS_PER_PAGE;

        this.shapedFor = null;
        this.sql = '';
        this.ctl = null;

        this.queryId = null;

        this.buttons = [];

        this.downloadButton = null;

        this.result.addEventListener('query-progress', e => {
          this.progress.updateProgress(e.detail);
          this.progress.updateText(this.result.rowCount, +e.detail.elapsed_ns || 0,
                                   this.result.hasMoreRows);
        });
      }

      useButtons(buttons) { this.buttons = [].concat(buttons || []).filter(Boolean); }
      setRunning(running) {
        if (running && this.downloadButton) this.downloadButton.hidden = true;
        for (const b of this.buttons) {
          b.textContent = running ? 'stop' : 'run';
          b.classList.toggle('stopping', running);
        }
      }

      cancel() {
        if (!this.ctl) return;
        this.ctl.abort();
        this.ctl = null;
        const id = this.queryId;
        this.queryId = null;
        this.ended(false);
        this.setRunning(false);
        if (id) {
          fetch(CH + '/?' + new URLSearchParams({ ...AS_USER, param_id: id }),
                { method: 'POST', body: 'KILL QUERY WHERE query_id = {id:String} ASYNC' })
            .catch(() => {});
        }
      }

      showError(el, error) {
        el.renderError(String(error));
      }

      ended(ok) {
        if (ok) this.progress.finish(); else this.progress.stop();
        this.progress.clearBar();
        if (this.downloadButton) this.downloadButton.hidden = !ok;
        const out = this.result.parentNode;
        if (out) out.style.minHeight = '';
      }

      rerun() { return this.run(this.sql); }

      bindShape(sql) {
        const key = shapeKey(sql);
        if (key === this.shapedFor) return;
        this.shapedFor = key;
        this.cell.sortColumns.length = 0;
        for (const name of Object.keys(this.cell.filters)) delete this.cell.filters[name];
        Play.resetPagination(this.cell.pagination);
      }

      async ownFormat() {
        try { const clause = await Play.detectExplicitFormatClause(this.sql); return clause ? clause.name : null; }
        catch (e) { return ''; }
      }

      url(plain, format, shapeable) {

        const params = new URLSearchParams({
          ...AS_USER,

          database: DB,

          query_id: this.queryId,
          add_http_cors_header: '1',
          framing_output_format: 'None',
          default_format: FORMAT,
          use_query_cache: '1',
          query_cache_ttl: '300',

          query_cache_nondeterministic_function_handling: 'save',
        });
        if (!plain) {
          if (!shapeable) return CH + '/?' + params;
          params.set('extremes', '1');
          return CH + '/?' + params + Play.shapeUrlParams(this.cell);
        }

        params.set('framing_output_format', 'EventStream');

        if (format && Play.formatIs(format, 'Chart'))
          params.set('chart_image_width', Play.chartImageWidth(this.result));
        return CH + '/?' + params;
      }

      async readFramed(response, el) {
        const reader = previewReader(response);
        const decoder = new TextDecoder();
        const chunks = [];
        let buffer = '';
        let failure = null;

        const event = (name, data) => {
          if (name === 'data') {
            chunks.push(Play.base64ToBytes(data));
          } else if (name === 'progress') {

            try { el.update({ progress: JSON.parse(data) }); }
            catch (e) {  }
          } else if (name === 'exception') {
            try { failure = JSON.parse(data).exception; } catch (e) { failure = data; }
          }

        };

        for (;;) {
          let done, value;

          try { ({ done, value } = await fromServer(reader.read())); }
          catch (e) { if (failure === null) throw e; break; }
          if (done) break;
          buffer += decoder.decode(value, { stream: true });

          let sep;
          while ((sep = buffer.indexOf('\n\n')) >= 0) {
            const block = buffer.slice(0, sep);
            buffer = buffer.slice(sep + 2);
            let name = 'message', data = '';
            for (const line of block.split('\n')) {
              const colon = line.indexOf(':');
              if (colon < 0) continue;
              const field = line.slice(0, colon), rest = line.slice(colon + 1).replace(/^ /, '');
              if (field === 'event') name = rest;
              else if (field === 'data') data += rest;
            }
            if (name !== 'message' || data) event(name, data);
          }
        }

        if (failure !== null) {
          this.showError(el, failure);
          this.ended(false);
          return null;
        }
        const total = chunks.reduce((n, c) => n + c.length, 0);
        const out = new Uint8Array(total);
        let at = 0;
        for (const c of chunks) { out.set(c, at); at += c.length; }
        return out;
      }

      async run(sql) {
        if (sql !== undefined) this.sql = sql;

        this.cancel();
        const el = this.result;
        const ctl = new AbortController();
        this.ctl = ctl;
        this.queryId = newQueryId();
        this.setRunning(true);

        const out = this.result.parentNode;
        const held = out ? out.getBoundingClientRect().height : 0;
        if (held > 0) out.style.minHeight = held + 'px';

        const own = await this.ownFormat();
        const shapeable = own === null && await Play.queryIsShapeable(this.sql);
        if (ctl.signal.aborted) return;
        const plain = own !== null;

        if (this.cell.pagination.size >= 1) { this.pageSize = this.cell.pagination.size; }

        this.bindShape(this.sql);

        if (shapeable && !(this.cell.pagination.size >= 1)) {
          this.cell.pagination.page = 1;
          this.cell.pagination.size = this.pageSize;
        }

        el.queryText = this.sql;
        el.clear();
        this.progress.clear();
        this.progress.start();

        try {
          const response = await fromServer(fetch(this.url(plain, own, shapeable),
                                                  { method: 'POST', body: this.sql, signal: ctl.signal }));

          if (!response.ok) {
            if (/event-stream/i.test(response.headers.get('Content-Type') || '')) {
              const bytes = await this.readFramed(response, el);
              if (bytes === null) return;                     // rendered and ended there
              this.showError(el, new TextDecoder().decode(bytes).trim() || 'HTTP ' + response.status);
            } else {
              this.showError(el, await fromServer(response.text()));
            }
            this.ended(false);
            return;
          }

          const format = response.headers.get('X-ClickHouse-Format') || FORMAT;
          if (plain || !Play.formatIs(format, FORMAT)) {
            const bytes = await this.readFramed(response, el);
            if (bytes === null) return;                       // cancelled, or the query failed

            const mime = Play.imageMimeOfResponse(format, response.headers.get('X-ClickHouse-Format-Content-Type'))
                         || Play.imageMimeFromBytes(bytes.subarray(0, 16));
            const ext = mime ? null : binaryExtension(format, bytes);
            if (mime) {

              el.renderImage(bytes, mime);
            } else if (ext) {
              const name = 'result.' + ext;
              downloadBody(bytes, name);

              el.updateRaw(format + ', ' + bytes.length.toLocaleString() + ' bytes \u2014 downloaded as ' + name);
            } else {
              el.updateRaw(new TextDecoder().decode(bytes));
            }
            this.progress.updateText(0, el.elapsedNs, false);
            this.ended(true);
            return;
          }

          let exception = null;
          let full = false;

          let trailer = null;
          const tag = response.headers.get('X-ClickHouse-Exception-Tag');
          const reader = previewReader(response);
          const decoder = new TextDecoder();
          let buffer = '';
          const fragment = document.createDocumentFragment();
          let pending = 0;

          const flush = () => {
            if (!pending) return;

            const streamed = fragment.querySelectorAll('tr');
            el.flushFragment(fragment);
            el._pinStreamedRows(streamed);
            pending = 0;
          };

          for (;;) {
            let done, value;

            try { ({ done, value } = await fromServer(reader.read())); }
            catch (e) { if (trailer === null) throw e; done = true; }
            if (done) break;
            buffer += decoder.decode(value, { stream: true });

            let nl;
            while ((nl = buffer.indexOf('\n')) >= 0) {
              const line = buffer.slice(0, nl);
              buffer = buffer.slice(nl + 1);
              if (!line.trim()) continue;
              if (trailer !== null || line.trim() === '__exception__') {
                (trailer = trailer || []).push(line.trim());
                continue;
              }
              let packet;
              try { packet = JSON.parse(line); } catch (e) { continue; }
              if (packet.exception) { exception = packet.exception; break; }

              if (el.update(packet, fragment) === false) { full = true; break; }
              ++pending;
            }

            flush();
            if (exception !== null || full) break;
          }
          flush();
          if (trailer !== null)
            exception = trailer.filter(l => l !== '__exception__' && !(tag && l.endsWith(tag))).join('\n')
                        || 'The query failed, and the reason did not arrive.';

          if (full) { try { await reader.cancel(); } catch (e) {} }

          if (exception !== null) {
            el.finalizeFailedTable(true);
            this.showError(el, exception);
            this.ended(false);
            return;
          }

          if (this.cell.pagination.page === 1 && el.rowCount < this.cell.pagination.size) {
            Play.resetPagination(this.cell.pagination);
          }

          if (el.isExplainGraph) {
            await renderExplainGraph(el, ctl.signal);
            if (ctl.signal.aborted) return;
          } else {
            el.renderTotals();
            el.applyColumnColors();
            el.renderPagination();
            el.transposeIfNeeded();
            el.expandSingleValueIfNeeded();
          }

          this.progress.updateText(el.rowCount, el.elapsedNs, el.hasMoreRows);
          this.ended(true);
        } catch (e) {
          if (ctl.signal.aborted) return;
          this.showError(el, e);
          this.ended(false);
        } finally {

          if (this.ctl === ctl) { this.ctl = null; this.queryId = null; this.setRunning(false); }
        }
      }
    }

    function newQueryId() {
      const c = typeof crypto !== 'undefined' ? crypto : null;
      if (c && c.randomUUID) return c.randomUUID();
      if (c && c.getRandomValues) {
        return Array.from(c.getRandomValues(new Uint8Array(16)),
                          b => b.toString(16).padStart(2, '0')).join('');
      }
      return 'site-' + Date.now().toString(16) + '-' + Math.random().toString(16).slice(2);
    }

    Play.host.run = (cell) => { if (cell && cell.runner) cell.runner.rerun(); };

    function runnerFor(host) {
      if (!host._runner) {
        host._runner = new Runner(host);
        host._runner.cell.runner = host._runner;
        host._runner.downloadButton = host._downloadButton || null;
      }
      return host._runner;
    }

    async function runInto(sql, host, buttons) {
      const runner = runnerFor(host);

      runner.useButtons(buttons);
      return runner.run(sql);
    }

    function makeEditor(host, sql) {
      host.classList.add('play', 'play-editor');
      host.innerHTML = '<div class="play-backdrop q-syntax"></div>' +
                       '<textarea class="play-input monospace" spellcheck="false" autocorrect="off" ' +
                       'autocapitalize="off" autocomplete="off" data-gramm="false"></textarea>';
      const backdrop = $('.play-backdrop', host);
      const input = $('.play-input', host);
      input.value = sql;

      let generation = 0;
      async function render() {
        const mine = ++generation;
        const text = input.value;
        const html = await Play.highlight(text, input.selectionStart,
                                          input.getRootNode().activeElement === input);
        if (mine !== generation) return;           // a newer keystroke won
        if (!text) {
          backdrop.style.display = 'none';
          input.classList.remove('has-backdrop');
          return;
        }
        backdrop.innerHTML = html;
        backdrop.style.display = 'block';
        input.classList.add('has-backdrop');

        const scrollbar = input.offsetWidth - input.clientWidth - 2;
        backdrop.style.paddingRight = scrollbar > 0 ? 'calc(16px + ' + scrollbar + 'px)' : '';

        backdrop.scrollTop = input.scrollTop;
        backdrop.scrollLeft = input.scrollLeft;
      }

      ['input', 'click', 'keyup', 'select', 'focus', 'blur'].forEach(ev =>
        input.addEventListener(ev, render));
      input.addEventListener('scroll', () => {
        backdrop.scrollTop = input.scrollTop;
        backdrop.scrollLeft = input.scrollLeft;
      });

      const MAX_LINES = 24;
      const MIN_LINES = 2;
      input.rows = Math.min(MAX_LINES, Math.max(3, sql.split('\n').length));

      let manual = false;

      function fit() {
        if (manual) return;
        const cs = getComputedStyle(input);

        const fontSize = parseFloat(cs.fontSize) || 14;
        let lh = parseFloat(cs.lineHeight);
        if (!(lh > 4)) lh = fontSize * (lh > 0 ? lh : 1.2);

        const border = (parseFloat(cs.borderTopWidth) || 0) + (parseFloat(cs.borderBottomWidth) || 0);
        const pad = (parseFloat(cs.paddingTop) || 0) + (parseFloat(cs.paddingBottom) || 0);
        input.style.height = '0px';
        const needed = input.scrollHeight;
        if (!needed) return;

        const max = Math.round(lh * MAX_LINES + pad + border);
        let h = Math.min(needed + border, max);
        input.style.height = h + 'px';

        if (h < max) {
          const short = input.scrollHeight - input.clientHeight;
          if (short > 0) h = Math.min(h + short, max);
          input.style.height = Math.min(h + 1, max) + 'px';
        }
      }
      input.addEventListener('input', fit);
      fit();

      observeWidth(host, fit);

      const grip = document.createElement('div');
      grip.className = 'editor-grip';
      grip.title = 'Drag to resize \u2022 double-click to fit the query';
      host.appendChild(grip);

      function lineHeightPx() {
        const cs = getComputedStyle(input);
        const fontSize = parseFloat(cs.fontSize) || 14;
        let lh = parseFloat(cs.lineHeight);
        if (!(lh > 4)) lh = fontSize * (lh > 0 ? lh : 1.2);
        return lh;
      }

      grip.addEventListener('pointerdown', e => {
        e.preventDefault();                        // or the drag selects text in the page
        const startY = e.clientY;
        const startH = input.getBoundingClientRect().height;
        const min = Math.round(lineHeightPx() * MIN_LINES);
        grip.setPointerCapture(e.pointerId);
        host.classList.add('resizing');
        const move = ev => {
          manual = true;
          input.style.height = Math.max(min, Math.round(startH + ev.clientY - startY)) + 'px';

          backdrop.scrollTop = input.scrollTop;
        };
        const up = () => {
          host.classList.remove('resizing');
          grip.removeEventListener('pointermove', move);
          grip.removeEventListener('pointerup', up);
          grip.removeEventListener('pointercancel', up);
        };
        grip.addEventListener('pointermove', move);
        grip.addEventListener('pointerup', up);
        grip.addEventListener('pointercancel', up);
      });
      grip.addEventListener('dblclick', () => { manual = false; fit(); render(); });

      render();
      return input;
    }

    function toBase64(str) {
      const bytes = new TextEncoder().encode(str);
      let bin = '';
      for (let i = 0; i < bytes.length; ++i) bin += String.fromCharCode(bytes[i]);
      return btoa(bin);
    }

    const PLAY_URL = 'https://play.clickhouse.com/play';

    function playUrl(sql) {
      return PLAY_URL + '?' + new URLSearchParams({ user: 'play', database: DB }) + '#' + toBase64(sql);
    }

    const EXTERNAL_ICON =
      '<svg viewBox="0 0 16 16" width="14" height="14" aria-hidden="true"><path fill="none" ' +
      'stroke="currentColor" stroke-width="1.5" d="M6.5 3H2.75v10.25H13V9.5M9.5 2.75h3.75V6.5M13 3L7 9"/></svg>';

    function queryBox(host, sql, button, opts) {
      opts = opts || {};
      const editor = document.createElement('div');
      editor.className = 'editor';
      const out = document.createElement('div');
      out.className = 'out';
      host.appendChild(editor);
      host.appendChild(out);

      const input = makeEditor(editor, opts.text === undefined ? sql : opts.text);

      const inEditor = document.createElement('button');
      inEditor.type = 'button';
      inEditor.className = 'ico run editor-run';
      inEditor.textContent = 'run';
      editor.appendChild(inEditor);

      const buttons = [button, inEditor].filter(Boolean);

      if (button && button.parentNode) {
        const dl = document.createElement('button');
        dl.type = 'button';
        dl.className = 'ico dl-result';
        dl.textContent = 'download';
        dl.title = 'Download the result';
        dl.hidden = true;
        button.parentNode.insertBefore(dl, button);

        out._downloadButton = dl;
        dl.addEventListener('click', () => showResultDownload(dl, runnerFor(out)));

        const play = document.createElement('a');
        play.className = 'ico open-play';
        play.target = '_blank';
        play.rel = 'noopener';
        play.title = 'Open in ClickHouse Play';
        play.setAttribute('aria-label', play.title);
        play.innerHTML = EXTERNAL_ICON;
        const link = () => { play.href = playUrl(input.value); };
        link();
        input.addEventListener('input', link);
        button.parentNode.insertBefore(play, button);
      }

      const run = () => {
        return runExample(input, out, buttons, runInto, Play);
      };

      buttons.forEach(b => b.addEventListener('click', () => {
        const r = runnerFor(out);
        if (r.ctl) r.cancel(); else run();
      }));
      input.addEventListener('keydown', e => {
        if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) { e.preventDefault(); run(); }
      });
      return { input, out, run };
    }
    return queryBox;
  }
  // END trillionrows.com query box

  const styles = new CSSStyleSheet();
  styles.replaceSync(BOX_CSS + `
    :host { display: block; direction: ltr; font: 15px/1.55 var(--mono); color: var(--fg); background: var(--bg); }
    .card > .head, .icons { flex-wrap: wrap; }
    .t { overflow-wrap: anywhere; }
    .editor .play-input, .editor .play-backdrop { padding-bottom: 32px; }
    .editor .play-input { outline: none; }
    .menu { max-width: calc(100vw - 16px); }
    .out query-result { --result-max-height: 65vh; --result-overflow: auto; }
  `);
  customElements.define('ch-sql-example', SqlExample);
})();
