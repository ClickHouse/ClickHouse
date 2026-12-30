"""Browser tests for the docs SQL examples. Run with Python Playwright and Chromium.

Load the real, integrity-pinned Play components. Intercept the database requests so
these tests don't need a running ClickHouse instance or execute arbitrary snippets.
"""

import base64
import html
import json
from pathlib import Path
import unittest
from urllib.parse import parse_qs, urlsplit

from playwright.sync_api import expect, sync_playwright

SITE = Path(__file__).resolve().parents[1]
GRAPH_SQL = 'EXPLAIN PIPELINE graph = 1 SELECT number FROM numbers(10);'
GRAPH_LINES = ['digraph', '{', '  n1 [label="NumbersRange"];', '  n2 [label="ExpressionTransform"];',
               '  n1 -> n2;', '}']


def fence(sql, language='sql', title=''):
    lines = ''.join(f'<span class="line">{html.escape(line)}</span>\n' for line in sql.splitlines())
    return (f'<div class="code-block" language="{language}">'
            f'<span data-component-part="code-block-header-filename">{title}</span>'
            f'<pre class="shiki"><code>{lines}</code></pre></div>')


class SqlExamples(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.pw = sync_playwright().start()
        cls.browser = cls.pw.chromium.launch()

    @classmethod
    def tearDownClass(cls):
        cls.browser.close()
        cls.pw.stop()

    def setUp(self):
        self.page = self.browser.new_page(viewport={'width': 780, 'height': 3000})
        self.addCleanup(self.page.close)
        self.requests = []
        self.catalog_requests = 0
        self.errors = []
        self.page.on('pageerror', lambda error: self.errors.append(str(error)))
        self.page.route('https://play.clickhouse.com/**', self.respond)

    def render(self, markup):
        self.page.set_content(markup)
        self.page.add_style_tag(path=SITE / 'styles.css')
        for name in ['highlight', 'lexer-wasm', 'examples']:
            self.page.add_script_tag(path=SITE / f'customizations/clickhouse-sql-{name}.js')
        self.boxes = self.page.locator('ch-sql-example[ready]')

    def respond(self, route):
        params = parse_qs(urlsplit(route.request.url).query)
        if route.request.method == 'GET':
            self.catalog_requests += 1
            route.fulfill(json={'tables': ['uk_price_paid', 'ontime'], 'settings': ['chart_type']})
            return
        sql = route.request.post_data
        self.requests.append((sql, params))
        if sql == 'SELECT slow()':
            return  # Leave in flight until the Stop button aborts it.
        if sql == 'SELECT bad()':
            route.fulfill(status=400, body='Unknown function <bad>')
            return
        if sql.endswith('FORMAT Chart'):
            svg = '<svg xmlns="http://www.w3.org/2000/svg" width="320" height="200"><text>Sales</text></svg>'
            payload = base64.b64encode(svg.encode()).decode()
            route.fulfill(
                headers={'X-ClickHouse-Format': 'Chart', 'X-ClickHouse-Format-Content-Type': 'image/svg+xml',
                         'Access-Control-Expose-Headers': 'X-ClickHouse-Format,X-ClickHouse-Format-Content-Type'},
                content_type='text/event-stream', body=f'event: data\ndata: {payload}\n\n',
            )
            return
        if sql == GRAPH_SQL:
            body = [{'meta': [{'name': 'explain', 'type': 'String'}]}]
            body.extend({'row': {'explain': line}} for line in GRAPH_LINES)
        else:
            body = [{'meta': [{'name': 'answer', 'type': 'UInt8'}]}, {'row': {'answer': '42'}}]
        route.fulfill(body=''.join(json.dumps(row) + '\n' for row in body))

    def test_eligibility(self):
        good = [
            "-- no tables\nSELECT 'FROM foo; DROP', 1; -- trailing comment",
            'WITH 1 AS n SELECT n',
            'WITH t AS (SELECT 1 AS n) SELECT * FROM t',
            'EXPLAIN SELECT 1',
            'DESCRIBE TABLE datasets.ontime',
            'SHOW CREATE TABLE uk_price_paid',
            'SELECT EXTRACT(YEAR FROM now())',
            'SELECT * FROM (SELECT * FROM numbers(10))',
            'SELECT * FROM `datasets`.`uk_price_paid` AS u JOIN ontime AS o ON 1',
            "SELECT * FROM values('a UInt8', 1)",
            "SELECT number FROM numbers(3) FORMAT Chart SETTINGS chart_type = 'bar'",
        ]
        bad = [
            'array(x1, x2)', 'SELECT ...', 'SELECT <column name>', 'SELECT 1; SELECT 2', 'SELECT 1; DROP TABLE t',
            'SELECT 1 INTO OUTFILE \'out\'', 'SELECT {p:UInt64}', 'SELECT 1 /* truncated',
            'WITH t AS (SELECT 1) INSERT INTO x SELECT * FROM t', 'WITH 1 AS x DELETE FROM ontime',
            'WITH t AS (SELECT * FROM private_table) SELECT * FROM t',
            'SELECT * FROM system.tables', 'SELECT * FROM datasets.unknown',
            'DESCRIBE TABLE other.ontime', 'EXPLAIN SELECT * FROM t', 'SHOW CREATE TABLE t',
            'SELECT * FROM other.ontime', 'SELECT * FROM ontime, private_table',
            'SELECT * FROM ontime INNER JOIN foo ON 1', 'SELECT * FROM ontime WHERE x IN foo',
            'SELECT (SELECT count() FROM foo)', 'SELECT 1 UNION ALL SELECT * FROM foo',
            "SELECT * FROM url('https://example.org')", "SELECT * FROM file('a.csv')",
            'SELECT * FROM numbers(1) SETTINGS max_threads=1',
        ]
        self.render(''.join(map(fence, good + bad)) + fence('SELECT 2', 'response') +
                    fence('SELECT 3', title='Syntax') +
                    '<div class="not-prose" style="contain: inline-size">' + fence('SELECT 4') + '</div>')
        expect(self.boxes).to_have_count(len(good))
        self.assertEqual(self.boxes.locator('textarea').evaluate_all('xs => xs.map(x => x.value)'), good)
        self.assertEqual(self.catalog_requests, 1)
        self.assertEqual(self.requests, [])
        self.assertEqual(self.errors, [])

    def test_chart(self):
        self.render(fence('SELECT number, number * 2 FROM numbers(10) FORMAT Chart'))
        self.boxes.locator('.icons .run').click()
        expect(self.boxes.locator('query-result svg text')).to_have_text('Sales')
        _, params = self.requests[0]
        self.assertEqual(params['framing_output_format'], ['EventStream'])
        self.assertGreaterEqual(int(params['chart_image_width'][0]), 300)
        self.assertNotIn('limit', params)
        self.assertEqual(self.errors, [])

    def test_explain_graph(self):
        self.render(fence('SELECT 42'))
        editor = self.boxes.locator('textarea')
        editor.fill(GRAPH_SQL)
        editor.press('Control+Enter')
        result = self.boxes.locator('query-result')
        graph = result.locator('#graph svg')
        expect(graph).to_be_visible(timeout=15000)
        expect(graph.locator('.node text')).to_have_text(['NumbersRange', 'ExpressionTransform'])
        expect(graph.locator('.edge')).to_have_count(1)
        expect(result.locator('#data-table')).to_be_hidden()
        _, params = self.requests[0]
        for setting in ['limit', 'page', 'extremes']:
            self.assertNotIn(setting, params)
        editor.fill('SELECT 42')
        editor.press('Control+Enter')
        expect(result.locator('#data-table')).to_contain_text('42')
        expect(graph).to_have_count(0)
        self.assertEqual(self.requests[1][1]['limit'], ['25'])
        self.assertEqual(self.errors, [])

    def test_unavailable_graph_renderer(self):
        self.page.route('**/viz-standalone.js', lambda route: route.abort(), times=1)
        self.render(fence(GRAPH_SQL))
        run = self.boxes.locator('.icons .run')
        run.click()
        result = self.boxes.locator('query-result')
        expect(result.locator('#data-unparsed')).to_have_text('\n'.join(GRAPH_LINES))
        expect(result.locator('#error')).to_be_visible()
        expect(result.locator('#data-table')).to_be_hidden()
        run.click()
        expect(result.locator('#graph svg')).to_be_visible(timeout=15000)
        expect(result.locator('#data-unparsed')).to_be_hidden()
        expect(result.locator('#error')).to_be_hidden()
        self.assertEqual(self.errors, [])

    def test_unavailable_components(self):
        self.page.route('https://cdn.jsdelivr.net/**', lambda route: route.abort())
        with self.page.expect_request('https://cdn.jsdelivr.net/**'):
            self.render(fence('SELECT 1'))
        expect(self.page.locator('ch-sql-example')).to_have_count(0)
        expect(self.page.locator('pre')).to_be_visible()
        expect(self.page.locator('pre')).to_have_text('SELECT 1')
        self.assertEqual(self.catalog_requests, 0)
        self.assertEqual(self.requests, [])
        self.assertEqual(self.errors, [])

    def test_editor_and_navigation(self):
        self.render(fence('SELECT 42', title='Query') + fence('SELECT 43'))
        expect(self.boxes).to_have_count(2)
        box = self.boxes.first
        editor = box.locator('textarea')
        run = box.locator('.icons .run')
        run.click()
        expect(box.locator('query-result #data-table')).to_contain_text('42')
        expect(self.boxes.last.locator('query-result')).to_have_count(0)
        sql, params = self.requests[0]
        self.assertEqual(sql, 'SELECT 42')
        self.assertEqual(params['user'], ['play'])
        self.assertEqual(params['database'], ['datasets'])
        self.assertEqual(params['limit'], ['25'])
        editor.fill('DROP TABLE t')
        editor.press('Control+Enter')
        self.page.wait_for_function('() => document.querySelector("ch-sql-example").shadowRoot.querySelector("textarea").validationMessage')
        self.assertEqual(len(self.requests), 1)
        edited = "SELECT '你好'"
        editor.fill(edited)
        link = urlsplit(box.locator('.open-play').get_attribute('href'))
        self.assertEqual(link.netloc + link.path, 'play.clickhouse.com/play')
        self.assertEqual(parse_qs(link.query), {'user': ['play'], 'database': ['datasets']})
        self.assertEqual(base64.b64decode(link.fragment).decode(), edited)
        editor.fill('SELECT bad()')
        editor.press('Meta+Enter')
        expect(box.locator('query-result #error')).to_have_text('Unknown function <bad>')
        editor.fill('SELECT slow()')
        box.locator('.editor-run').click()
        expect(run).to_have_text('stop')
        run.click()
        expect(run).to_have_text('run')
        self.page.evaluate('markup => document.body.innerHTML = markup', fence('SELECT 44', 'SQL'))
        expect(self.boxes).to_have_count(1)
        expect(self.boxes.locator('textarea')).to_have_value('SELECT 44')
        self.page.emulate_media(media='print')
        expect(self.page.locator('pre')).to_be_visible()
        expect(self.boxes).to_be_hidden()
        self.assertEqual(self.errors, [])


if __name__ == '__main__':
    unittest.main()
