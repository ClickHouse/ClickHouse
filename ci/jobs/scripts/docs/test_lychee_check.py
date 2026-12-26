#!/usr/bin/env python3
"""Regression tests for the offline Mintlify link-check mirror."""

import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


MODULE_PATH = Path(__file__).with_name("lychee_check.py")
SPEC = importlib.util.spec_from_file_location("lychee_check", MODULE_PATH)
lychee_check = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(lychee_check)


class LycheeCheckTest(unittest.TestCase):
    def test_materializes_localized_frontmatter_slug(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            docs_root = root / "docs"
            page = docs_root / "ar" / "concepts" / "example.mdx"
            page.parent.mkdir(parents=True)
            page.write_text(
                "---\nslug: /operations/example\n---\n# Example\n",
                encoding="utf-8",
            )
            destination = root / "mirror"

            with patch.object(
                lychee_check,
                "dump_inputs",
                return_value={"ar/concepts/example.mdx"},
            ):
                lychee_check.build_tree(str(docs_root), str(destination))

            self.assertTrue(
                (destination / "ar" / "operations" / "example.mdx").is_file()
            )


if __name__ == "__main__":
    unittest.main()
