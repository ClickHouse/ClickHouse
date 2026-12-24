#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: uses clickhouse-disks; its built-in `local` disk is config-independent.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Private dir so the built-in `local` disk (rooted at cwd) sees a stable relative
# path; the `file:` line is cwd-dependent and filtered out below for determinism.
workdir="${CLICKHOUSE_TMP}/04400_read_bitmap.$$"
rm -rf "$workdir"
mkdir -p "$workdir"
trap 'rm -rf "$workdir"' EXIT

run_read_bitmap() {
    # Strip the volatile `file:` header line and keep only stable output.
    ( cd "$workdir" && clickhouse-disks --disk local --query "$1" 2>&1 ) | grep -v "^file:"
}

# Writes the `delete_bitmaps.packed` given as base64 in `$2` to the file `$1`.
write_pack() {
    base64 -d > "$workdir/$1" <<< "$2"
}

# One member, the valid bitmap {3, 7, 42, 12345, 1000000} from the real DeleteBitmap::serialize
# writer (kept in lockstep with gtest DeleteBitmapInspectTest).
write_pack valid.packed "AAEAAAAAAAAACzVfYWxsXzFfMV8wJQAAAAAAAAAyAAAAAAAAAFJCTTEBAAAAIgAAADowAAACAAAAAAADAA8AAAAYAAAAIAAAAAMABwAqADkwQEK9W0Po"

echo "--- valid (header + stats) ---"
run_read_bitmap "read-bitmap valid.packed"

echo "--- valid (--values dumps set bits) ---"
run_read_bitmap "read-bitmap --values valid.packed"

echo "--- pack (every member, by name) ---"
# A pack with two members: {3, 7} for all_1_1_0 and {5} for all_2_2_0.
write_pack delete_bitmaps.packed "AAIAAAAAAAAACzBfYWxsXzFfMV8wQQAAAAAAAAAkAAAAAAAAAAswX2FsbF8yXzJfMGUAAAAAAAAAIgAAAAAAAABSQk0xAQAAABQAAAA6MAAAAQAAAAAAAQAQAAAAAwAHAENTi2pSQk0xAQAAABIAAAA6MAAAAQAAAAAAAAAQAAAABQDQRnOQ"
run_read_bitmap "read-bitmap --values delete_bitmaps.packed"

echo "--- bad magic ---"
# A member without the RBM1 magic. --query mode prints the error and returns 0, so assert on output.
write_pack bad_magic.packed "AAEAAAAAAAAACzBfYWxsXzFfMV8wJQAAAAAAAAANAAAAAAAAAE5PVFJCTTFYWFhYWFg="
run_read_bitmap "read-bitmap bad_magic.packed" | grep -oE "magic:     BAD|not a delete bitmap \(bad magic\)"

echo "--- truncated header ---"
# A member shorter than the 16-byte minimum header.
write_pack trunc.packed "AAEAAAAAAAAACzBfYWxsXzFfMV8wJQAAAAAAAAADAAAAAAAAAFJCTQ=="
run_read_bitmap "read-bitmap trunc.packed" | grep -oE "not a delete bitmap \(truncated: 3 bytes, need at least a 16-byte header\)"

echo "--- unsupported version ---"
# A member with the RBM1 magic and version 99: rejected before the body buffer is allocated.
write_pack bad_version.packed "AAEAAAAAAAAACzBfYWxsXzFfMV8wJQAAAAAAAAAMAAAAAAAAAFJCTTFjAAAACAAAAA=="
run_read_bitmap "read-bitmap bad_version.packed" | grep -oE "version:   99 \(UNSUPPORTED\)|unsupported delete-bitmap version 99"

echo "--- missing file ---"
# Reported up front, before any read.
run_read_bitmap "read-bitmap no_such_file.packed" | grep -oE "does not exist"
