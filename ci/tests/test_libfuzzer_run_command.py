"""
Tests for `get_run_command` (ci/jobs/libfuzzer_test_check.py).

The command is run by a shell, and `FUZZER_TARGETS` is made of the names of the downloaded
files, so a name must reach the container as it is instead of being interpreted by the shell.
"""

import os
import subprocess
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../.."))

from ci.jobs.libfuzzer_test_check import (  # noqa: E402
    get_run_command,
    list_fuzzers,
    select_shard,
)


@pytest.mark.parametrize(
    "name",
    [
        "lexer_fuzzer",
        "a$(touch injected)_fuzzer",
        "a`touch injected`_fuzzer",
        "a;touch injected;_fuzzer",
        "a'b \"c_fuzzer",
    ],
)
def test_target_names_are_not_interpreted_by_the_shell(tmp_path, name):
    fuzzers = tmp_path / "fuzzers"
    fuzzers.mkdir()
    (fuzzers / name).touch()
    targets = select_shard(list_fuzzers(fuzzers), "1/1")

    # `docker` prints its arguments, one per line.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    docker = bin_dir / "docker"
    docker.write_text("#!/bin/bash\nprintf '%s\\n' \"$@\"\n", encoding="utf-8")
    docker.chmod(0o755)

    command = get_run_command(
        fuzzers,
        tmp_path,
        tmp_path,
        ["TIMEOUT=1", f"FUZZER_TARGETS={','.join(sorted(targets))}"],
        "image",
    )
    args = subprocess.run(
        command,
        shell=True,
        executable="/bin/bash",
        cwd=tmp_path,
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"},
        stdout=subprocess.PIPE,
        text=True,
        check=True,
    ).stdout.splitlines()

    assert args[args.index("TIMEOUT=1") - 1] == "-e"
    assert args[args.index(f"FUZZER_TARGETS={name}") - 1] == "-e"
    assert args[-3:] == ["image", "python3", "/usr/share/clickhouse-test/fuzz/runner.py"]
    assert not (tmp_path / "injected").exists()
