#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: delta-kernel pulls in extra dependencies.
# Tag no-msan: delta-kernel-rs (Rust) is not built under MSan, so DeltaLakeLocal is absent.

# A partitioned DeltaLake INSERT names every Hive directory `column=escape(value)`. The escape
# set is the one of Apache Hive `FileUtils` that delta-kernel-rs mirrors in
# `partition::hive::needs_escaping` (named in the comment above the ClickHouse implementation):
# the ASCII controls 0x00-0x1F and 0x7F plus the fourteen characters  " # % ' * / : = ? \ { [ ]
# ^  become uppercase %XX, while everything else - '-', space, '~', non-ASCII - stays literal so
# the directory names remain readable. Writing such a directory is what lets Hive and Spark read
# the table back; see docs/reference/engines/table-engines/integrations/deltalake.mdx.
#
# 04628_delta_lake_partition_special_values covers '/', '%', '=', space and UTF-8. This test
# covers the rest of the set in one value, and the boundaries of the two range checks: 0x1F and
# 0x7F are escaped, their neighbours space (0x20) and '~' (0x7E) are not.
#
# The empty partitioned table is bootstrapped by hand (a v0 _delta_log with only protocol +
# metaData), because ClickHouse cannot create a partitioned Delta table itself.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ROOT="${USER_FILES_PATH}/${CLICKHOUSE_DATABASE}_delta_hive_escape"
trap 'rm -rf "${ROOT}" 2>/dev/null' EXIT
rm -rf "${ROOT}"

# (number Int32 NOT NULL, part Nullable(String)) partitioned by part
SCHEMA='{\"type\":\"struct\",\"fields\":[{\"name\":\"number\",\"type\":\"integer\",\"nullable\":false,\"metadata\":{}},{\"name\":\"part\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}}]}'
mkdir -p "${ROOT}/_delta_log"
cat > "${ROOT}/_delta_log/00000000000000000000.json" <<EOF
{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
{"metaData":{"id":"${CLICKHOUSE_DATABASE}-hive-escape","format":{"provider":"parquet","options":{}},"schemaString":"${SCHEMA}","partitionColumns":["part"],"configuration":{},"createdTime":1700000000000}}
EOF

# The values are built with char() so that neither this file nor the reference carries a raw
# control byte: row 1 is the whole escape set, row 2 the two range boundaries, row 3 a value
# with nothing to escape.
echo "-- the partition values round-trip byte for byte (hex, so the controls stay printable)"
${CLICKHOUSE_LOCAL} --allow_delta_lake_writes=1 --query "
    INSERT INTO FUNCTION deltaLakeLocal('${ROOT}') VALUES
        (1, char(0x01, 0x7F, 34, 35, 37, 39, 42, 47, 58, 61, 63, 92, 123, 91, 93, 94)),
        (2, char(97, 0x1F, 98, 32, 99, 0x7E, 100, 0x7F, 101)),
        (3, 'plain');
    SELECT number, hex(part) FROM deltaLakeLocal('${ROOT}') ORDER BY number;
"

echo "-- every row is read back, so each escaped directory resolves to the committed data file"
${CLICKHOUSE_LOCAL} --query "SELECT count() FROM deltaLakeLocal('${ROOT}')"

echo "-- the Hive partition directories written on disk"
# shellcheck disable=SC2012
ls -1 "${ROOT}" | grep -v '^_delta_log$' | LC_ALL=C sort
