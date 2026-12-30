#!/usr/bin/env python3
"""Refresh the runnable query box from the pinned trillionrows.com source."""

import base64
import hashlib
from pathlib import Path
import re
import textwrap
from urllib.request import urlopen

REVISION = 'f0986a33ccbe86f6ee25d411fb692af9a5f9286d'
STATIC = f'https://raw.githubusercontent.com/ClickHouse/datasets/{REVISION}/site/static'
TARGET = Path(__file__).resolve().parents[1] / 'customizations/clickhouse-sql-examples.js'


def download(name):
    with urlopen(f'{STATIC}/{name}', timeout=30) as response:
        return response.read().decode()


def section(text, start, end):
    pos = text.index(start)
    return text[pos:text.index(end, pos)]


def compact(text):
    # Omit long explanatory comments but leave the extracted code readable.
    text = re.sub(r'/\*.*?\*/', '', text, flags=re.S)
    text = '\n'.join(line.rstrip() for line in text.splitlines())
    return re.sub(r'\n{3,}', '\n\n', text).strip()


def adapt(text, before, after):
    if before not in text:
        raise ValueError(f'Upstream query box changed, expected {before!r}')
    return text.replace(before, after)


def query_box():
    app = download('app.js')
    js = (section(app, 'const $ =', '/* A row count') +
          section(app, 'const FORMAT =', 'function fromBase64') +
          section(app, 'const PLAY_URL =', '/* How often a dataset'))
    js = compact(js)
    # The host supplies the server, user and database. Keep docs anchors and
    # errors local to the example instead of using the dataset page's dialogs.
    js = adapt(js, section(js, 'const LIMIT_ERRORS', 'async function fromServer'), '')
    js = adapt(js, section(js, 'function offerOnLimit', 'async function reportDownloadFailure'), '')
    js = adapt(js, 'if (!offerOnLimit(error, query)) alert', 'alert')
    js = adapt(js, '    offerOnLimit(error, this.sql);\n', '')
    js = adapt(js, '    if (opts.anchor) setAnchor(opts.anchor, input.value === sql ? null : input.value);\n', '')
    # Adapt the editor and the download menu to the shadow root and SPA lifetime.
    js = adapt(js, "input.style.height = 'auto'", "input.style.height = '0px'")
    js = adapt(js, 'document.activeElement', 'input.getRootNode().activeElement')
    js = adapt(js, section(js, 'let width = window.innerWidth;', 'const grip ='), 'observeWidth(host, fit);\n\n  ')
    js = adapt(js, "$$('.menu').forEach(m => m.remove());", "btn.getRootNode().querySelector('.menu')?.close();")
    js = adapt(js, 'document.body.appendChild(m);', 'btn.getRootNode().appendChild(m);')
    js = adapt(js, 'window.scrollY + ', '')
    js = adapt(js, 'window.scrollX + ', '')
    js = adapt(js, 'm.contains(ev.target)', 'ev.composedPath().includes(m)')
    # Apply the same gate to edited queries. Server-side sorting, filtering and
    # paging re-use the last accepted SQL. An explicit format uses event framing
    # even when it happens to be the default format.
    js = adapt(js, 'return runInto(input.value, out, buttons);', 'return runExample(input, out, buttons, runInto, Play);')
    js = adapt(js, 'response.body.getReader()', 'previewReader(response)')
    js = adapt(js, 'if (!Play.formatIs(format, FORMAT))', 'if (plain || !Play.formatIs(format, FORMAT))')
    # For `EXPLAIN`, paging and extremes would change the plan being explained.
    js = adapt(js, 'const own = await this.ownFormat();',
               'const own = await this.ownFormat();\n'
               '    const shapeable = own === null && await Play.queryIsShapeable(this.sql);\n'
               '    if (ctl.signal.aborted) return;')
    js = adapt(js, 'if (!plain && !(this.cell.pagination.size', 'if (shapeable && !(this.cell.pagination.size')
    js = adapt(js, 'url(plain, format)', 'url(plain, format, shapeable)')
    js = adapt(js, 'this.url(plain, own)', 'this.url(plain, own, shapeable)')
    js = adapt(js, "if (!plain) {\n      params.set('extremes', '1');",
               "if (!plain) {\n      if (!shapeable) return CH + '/?' + params;\n      params.set('extremes', '1');")
    # Play collects graph rows as DOT, leaving the table empty.
    table = section(js, '      el.renderTotals();', '\n\n      this.progress.updateText')
    js = adapt(js, table, '''      if (el.isExplainGraph) {
        await renderExplainGraph(el, ctl.signal);
        if (ctl.signal.aborted) return;
      } else {
''' + textwrap.indent(table, '  ') + '''
      }''')
    js = adapt(js, "if (e.name === 'AbortError') return;", 'if (ctl.signal.aborted) return;')
    return textwrap.indent(js, '    ')


def styles():
    site = download('style.css')
    css = (download('play.css') +
           section(site, ':root { --mono:', '/* The site\'s own chrome') +
           section(site, ':root {\n  --bg:', 'html, body {') +
           section(site, '.play, query-result, query-progress', 'a:hover') +
           section(site, '.card { border-top:', '.card > .head .issues') +
           section(site, '.editor .play-input {', '/* The query editor.') +
           section(site, '.editor, .card > .sql', '/* A code span inside') +
           section(site, '.editor .play-input, .editor .play-backdrop', '/* The editor a `view`') +
           section(site, '.card:has(.editor', '/* Fixed layout:') +
           section(site, '.icons { display:', '/* How to download a table') +
           site[site.index('@media (hover: none) and (pointer: coarse)'):])
    css = compact(css).replace(':root', ':host').replace('html[data-theme="dark"]', ':host([dark])')
    return css.replace('.menu {\n  position: absolute', '.menu {\n  position: fixed')


def main():
    integrity = base64.b64encode(hashlib.sha384(download('play.js').encode()).digest()).decode()
    generated = f'''  // Generated by `docs/_site/scripts/update_sql_examples.py` from
  // https://github.com/ClickHouse/datasets/tree/{REVISION}/site/static
  // `app.js` and `style.css` (CC BY-NC-SA 4.0) adapted for Mintlify.
  // `play.js` and `play.css` are extracted from ClickHouse's `play.html` (Apache-2.0).
  const PLAY_SRC = 'https://cdn.jsdelivr.net/gh/ClickHouse/datasets@{REVISION}/site/static/play.js';
  const INTEGRITY = 'sha384-{integrity}';
  const BOX_CSS = `
{styles()}
`;

  function createQueryBox(Play) {{
{query_box()}
    return queryBox;
  }}
'''
    source = TARGET.read_text()
    start = source.index('\n', source.index('// BEGIN trillionrows.com query box')) + 1
    end = source.index('  // END trillionrows.com query box', start)
    TARGET.write_text(source[:start] + generated + source[end:])


if __name__ == '__main__':
    main()
