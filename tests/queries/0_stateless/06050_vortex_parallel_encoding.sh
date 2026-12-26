#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `output_format_vortex_parallel_encoding` compresses a Vortex file in up to `max_threads` threads.
# The file is the same, byte for byte, as the one the thread that writes compresses alone.

USER_FILES_PATH=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'user_files_path'")
WORKING_DIR="${USER_FILES_PATH%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${WORKING_DIR}"

# Enough rows for many chunks of every column, so that there is compression work to share.
QUERY="SELECT number AS n, (intHash32(number) % 2000000 - 1000000) / 3.7 AS f, concat('user-', toString(intHash32(number) % 50000), '@example.com') AS s FROM numbers(300000)"

echo "expected: $($CLICKHOUSE_LOCAL -q "SELECT count(), sum(cityHash64(n, f, s)) FROM ($QUERY)")"
for compression in default compact; do
    for parallel in 0 1; do
        $CLICKHOUSE_LOCAL --max_threads 8 --output_format_vortex_compression "$compression" --output_format_vortex_parallel_encoding "$parallel" \
            -q "$QUERY FORMAT Vortex" > "$WORKING_DIR/$compression.$parallel.vortex"
    done
    cmp -s "$WORKING_DIR/$compression.0.vortex" "$WORKING_DIR/$compression.1.vortex" && echo "$compression: identical" || echo "$compression: different"
    echo "$compression: $($CLICKHOUSE_LOCAL -q "SELECT count(), sum(cityHash64(n, f, s)) FROM file('$WORKING_DIR/$compression.1.vortex', Vortex)")"
done

rm -rf "${WORKING_DIR}"
