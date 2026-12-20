#!/usr/bin/env bash
#
# One build of the reproducibility check (see ci/jobs/reproducible_build.py), the same in both environments:
#
#     build.sh <source directory> <build directory> <output directory> <cmake options>...
#
# Configures a new build directory with the options, builds the binaries like the release build of CI
# (ci/jobs/build_clickhouse.py), with PGO and BOLT when their profiles exist (`PGO_PROFILE`, `BOLT_PROFILE`, with the
# command `BOLT_COMMAND` run in the build directory), and writes the fingerprint of the build
# (ci/jobs/scripts/reproducible_build/fingerprint.py) to the output directory.

set -euo pipefail

source_dir=$(realpath "$1")
build_dir="$2"
output_dir="$3"
shift 3
cmake_options=("$@")

rm -rf "$build_dir"
mkdir -p "$build_dir" "$output_dir"
build_dir=$(realpath "$build_dir")

use_bolt=0
if [ -n "${BOLT_PROFILE:-}" ] && [ -s "$BOLT_PROFILE" ]
then
    use_bolt=1
    cmake_options+=("-DENABLE_CLICKHOUSE_BOLT=ON")
fi
if [ -n "${PGO_PROFILE:-}" ] && [ -f "$PGO_PROFILE" ]
then
    cmake_options+=("-DCLICKHOUSE_PGO_PROFILE_PATH=$PGO_PROFILE")
fi

{
    echo "date: $(date --iso-8601=seconds)"
    echo "time zone: ${TZ:-unset}"
    echo "host: $(uname -n)"
    echo "user: $(id)"
    echo "umask: $(umask)"
    echo "locale: LANG=${LANG:-unset} LC_ALL=${LC_ALL:-unset}"
    echo "distribution: $(. /etc/os-release && echo "$PRETTY_NAME")"
    echo "source directory: $source_dir"
    echo "build directory: $build_dir"
    echo "cmake: $(cmake --version | head -1)"
    echo "ninja: $(ninja --version)"
    echo "perl: $(perl -e 'print $^V')"
    echo "python: $(python3 --version)"
    echo "PGO: $([ -n "${PGO_PROFILE:-}" ] && [ -f "$PGO_PROFILE" ] && echo yes || echo no), BOLT: $([ "$use_bolt" = 1 ] && echo yes || echo no)"
    echo "cmake options: ${cmake_options[*]}"
} | tee "$output_dir/environment.txt"

cd "$build_dir"
cmake -G Ninja "$source_dir" "${cmake_options[@]}" > "$build_dir/cmake.log" 2>&1 || { tail -50 "$build_dir/cmake.log"; exit 1; }
ninja clickhouse clickhouse-stripped self-extracting > "$build_dir/build.log" 2>&1 || { grep -A20 -m5 'FAILED' "$build_dir/build.log" | head -100; exit 1; }

if [ "$use_bolt" = 1 ]
then
    # As in ci/jobs/build_clickhouse.py: BOLT rewrites the binary, then the self-extracting bundle is rebuilt.
    bash -c "$BOLT_COMMAND" > "$build_dir/bolt.log" 2>&1 || { tail -50 "$build_dir/bolt.log"; exit 1; }
    mv programs/clickhouse.bolt programs/clickhouse
    ninja clickhouse-self-extracting >> "$build_dir/build.log" 2>&1
fi

python3 "$source_dir/ci/jobs/scripts/reproducible_build/fingerprint.py" "$build_dir" "$output_dir"
