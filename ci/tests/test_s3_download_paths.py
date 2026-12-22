"""
Tests for the pattern download of `S3.copy_file_from_s3` (ci/praktika/s3.py).

The local paths are built from the object keys, so a key with `..` must be rejected
instead of being written outside of the destination directory.
"""

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from ci.praktika import s3 as s3_module  # noqa: E402
from ci.praktika.s3 import S3  # noqa: E402

PREFIX = "fuzzer/corpus"


class _Client:
    def __init__(self, keys):
        self.keys = keys

    def get_paginator(self, _name):
        return self

    def paginate(self, **_kwargs):
        return [{"Contents": [{"Key": key} for key in self.keys]}]

    def download_file(self, _bucket, key, dest):
        Path(dest).write_text(key, encoding="utf-8")


@pytest.fixture(name="download")
def _download(monkeypatch, tmp_path):
    dest = tmp_path / "work" / "corpus"
    dest.mkdir(parents=True)

    def download(keys, **kwargs):
        monkeypatch.setattr(s3_module, "_is_local_run", lambda: False)
        monkeypatch.setattr(S3, "_ensure_boto3", lambda **_: _Client(keys))
        kwargs = {"recursive": True, "include_pattern": "*.zip", **kwargs}
        return S3.copy_file_from_s3(
            s3_path=f"bucket/{PREFIX}",
            local_path=str(dest),
            _skip_download_counter=True,
            **kwargs,
        )

    def files():
        return sorted(
            str(p.relative_to(tmp_path)) for p in tmp_path.rglob("*") if p.is_file()
        )

    download.files = files
    return download


def test_keys_keep_their_layout_under_the_destination(download):
    # Dots that are not a whole path component are ordinary file names.
    assert download(
        [f"{PREFIX}/a_fuzzer.zip", f"{PREFIX}/nested/b..c.zip", f"{PREFIX}/skipped.txt"]
    )
    assert download.files() == [
        "work/corpus/a_fuzzer.zip",
        "work/corpus/nested/b..c.zip",
    ]


@pytest.mark.parametrize(
    "key",
    [
        f"{PREFIX}/../a_seed_corpus.zip",
        f"{PREFIX}/nested/../../a_seed_corpus.zip",
        f"{PREFIX}/../../a.zip",
        f"{PREFIX}/nested/../a.zip",
    ],
)
def test_key_with_dot_dot_is_rejected(download, key):
    with pytest.raises(ValueError, match="has `..` in its path"):
        download([key])
    assert download.files() == []


def test_key_with_dot_dot_fails_a_non_strict_download(download):
    assert download([f"{PREFIX}/../a.zip"], no_strict=True) is False
    assert download.files() == []


def test_flat_download_uses_only_the_file_name(download):
    assert download([f"{PREFIX}/../a.zip"], recursive=False)
    assert download.files() == ["work/corpus/a.zip"]
