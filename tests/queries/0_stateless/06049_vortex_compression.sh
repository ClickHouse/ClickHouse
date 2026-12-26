#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `output_format_vortex_compression = 'compact'` writes Vortex files with the compact preset of the
# compressor, which also uses Zstd for strings and Pco for numbers. Both presets read back the same data.

USER_FILES_PATH=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'user_files_path'")
WORKING_DIR="${USER_FILES_PATH%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${WORKING_DIR}"

QUERY="SELECT
    number AS n,
    (intHash32(number) % 2000000 - 1000000) / 3.7 AS f,
    concat('user-', toString(intHash32(number) % 50000), '@example.com') AS s,
    if(number % 7 = 0, NULL, intHash32(number) % 1000) AS nullable,
    arrayMap(x -> intHash32(number + x) % 100, range(number % 4)) AS arr,
    fromUnixTimestamp64Milli(1700000000000 + number * 137, 'UTC') AS t
FROM numbers(20000)"
CHECKSUM="count(), sum(cityHash64(n, f, s, nullable, arr, t))"

echo "expected: $($CLICKHOUSE_LOCAL -q "SELECT $CHECKSUM FROM ($QUERY)")"
for compression in default compact; do
    $CLICKHOUSE_LOCAL --output_format_vortex_compression "$compression" -q "$QUERY FORMAT Vortex" > "$WORKING_DIR/$compression.vortex"
    echo "$compression: $($CLICKHOUSE_LOCAL -q "SELECT $CHECKSUM FROM file('$WORKING_DIR/$compression.vortex', Vortex)")"
done

default_size=$(stat -c %s "$WORKING_DIR/default.vortex")
compact_size=$(stat -c %s "$WORKING_DIR/compact.vortex")
echo "compact is smaller: $(( compact_size < default_size ))"

# A filter pushed into the scan of the columns compressed with Pco and Zstd.
CONDITION="f > 250000 AND s LIKE 'user-1%'"
echo "expected: $($CLICKHOUSE_LOCAL -q "SELECT count() FROM ($QUERY) WHERE $CONDITION")"
echo "compact: $($CLICKHOUSE_LOCAL -q "SELECT count() FROM file('$WORKING_DIR/compact.vortex', Vortex) WHERE $CONDITION")"

rm -rf "${WORKING_DIR}"
