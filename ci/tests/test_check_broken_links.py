import io
import runpy
import unittest
import urllib.error
from contextlib import redirect_stdout
from unittest import mock

from ci.jobs.scripts.check_style import check_broken_links


class TestBrokenLinks(unittest.TestCase):
    def test_diff_stdin_skips_f_string_url(self):
        diff = '+++ b/ci/x.py\n+    url = f"https://api.github.com/repos/{repo}/pulls/{pr}"\n'
        output = io.StringIO()

        def not_found(request, **_kwargs):
            raise urllib.error.HTTPError(request.full_url, 404, "Not Found", None, None)

        with (
            mock.patch("sys.stdin", io.StringIO(diff)),
            mock.patch("urllib.request.urlopen", side_effect=not_found) as urlopen,
            mock.patch("time.sleep"),
            redirect_stdout(output),
        ):
            runpy.run_path(check_broken_links.__file__, run_name="__main__")

        urlopen.assert_not_called()
        self.assertEqual(output.getvalue(), "Checking 0 added links\n")

    def test_format_templates_and_concrete_links_on_same_line(self):
        line = (
            '"https://api.github.com/repos/{}/{}".format(owner, repo), '
            '"https://api.github.com/orgs/{}{}".format(prefix, owner), '
            '"https://api.github.com/users/{0[name]!s:>{width}}".format(repo, width=8), '
            '"https://api.github.com/repos?{query}".format(query=query), '
            '"https://api.github.com/repos/", '
            '"https://api.github.com/repos/ClickHouse/ClickHouse"'
        )

        self.assertEqual(
            check_broken_links.collect_urls([("ci/x.py", line)]),
            {
                "https://api.github.com/repos/": "ci/x.py",
                "https://api.github.com/repos/ClickHouse/ClickHouse": "ci/x.py",
            },
        )

    def test_release_changelogs_are_not_checked(self):
        entry = (
            "* Fix a bug. [#1](https://github.com/ClickHouse/ClickHouse/pull/1) "
            "([author](https://github.com/author))."
        )

        self.assertEqual(
            check_broken_links.collect_urls(
                [
                    ("docs/changelogs/v26.12.2.9-stable.md", entry),
                    ("docs/whats-new/changelog/index.md", entry),
                ]
            ),
            {
                "https://github.com/ClickHouse/ClickHouse/pull/1": "docs/whats-new/changelog/index.md",
                "https://github.com/author": "docs/whats-new/changelog/index.md",
            },
        )

    def test_unified_diff_quoted_path_and_plus_plus_content(self):
        # A git-quoted non-ASCII path (`+++ "b/..."`) and an added line whose content
        # begins with `++ ` (so the diff line is `+++ `) must not hide later added links.
        diff = (
            'diff --git "a/docs/caf\\303\\251.mdx" "b/docs/caf\\303\\251.mdx"\n'
            "--- /dev/null\n"
            '+++ "b/docs/caf\\303\\251.mdx"\n'
            "@@ -0,0 +1,2 @@\n"
            "+++ a bullet whose content starts with two pluses\n"
            "+see https://clickhouse.com/docs/missing\n"
        )
        self.assertEqual(
            list(check_broken_links.added_lines_from_unified_diff(diff)),
            [
                ("docs/café.mdx", "++ a bullet whose content starts with two pluses"),
                ("docs/café.mdx", "see https://clickhouse.com/docs/missing"),
            ],
        )

    def test_braces_around_concrete_links(self):
        lines = [
            ("ci/x.py", "{https://api.github.com/repos/ClickHouse/ClickHouse}"),
            ("docs/x.md", "[API](https://api.github.com/){#anchor}"),
            ("ci/x.py", 'url = "https://api.github.com/rate_limit"; options = {}'),
            ("ci/x.py", "See https://api.github.com/zen{"),
        ]

        self.assertEqual(
            check_broken_links.collect_urls(lines),
            {
                "https://api.github.com/repos/ClickHouse/ClickHouse": "ci/x.py",
                "https://api.github.com/": "docs/x.md",
                "https://api.github.com/rate_limit": "ci/x.py",
                "https://api.github.com/zen": "ci/x.py",
            },
        )
