#!/usr/bin/env python3
"""Regression tests for localized component link validation."""

import importlib.util
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).with_name("locale_components_check.py")
SPEC = importlib.util.spec_from_file_location("locale_components_check", MODULE_PATH)
locale_components_check = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(locale_components_check)


class LocaleComponentsCheckTest(unittest.TestCase):
    def test_ignores_links_in_fenced_code(self):
        source = "```sql\nSELECT '<a href=\"/a\">A</a>'\n```\n"
        match = locale_components_check.HREF.search(source)
        self.assertIsNotNone(match)
        self.assertTrue(locale_components_check.is_in_fenced_code(source, match))


if __name__ == "__main__":
    unittest.main()
