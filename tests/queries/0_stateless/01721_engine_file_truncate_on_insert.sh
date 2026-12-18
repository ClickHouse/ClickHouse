#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel
# Tag no-replicated-database: user_files

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `ATTACH ... FROM` runs in clickhouse-local, which resolves the relative paths against its working directory.
dir="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"
cd "$dir" || exit 1

$CLICKHOUSE_LOCAL <<'EOF'
DROP TABLE IF EXISTS test;

INSERT INTO TABLE FUNCTION file('01721_file/test/data.TSV', 'TSV', 'id UInt32') VALUES (1);
ATTACH TABLE test FROM '01721_file/test' (id UInt8) ENGINE=File(TSV);

INSERT INTO test VALUES (2), (3);
INSERT INTO test VALUES (4);
SELECT * FROM test;

SET engine_file_truncate_on_insert=0;

INSERT INTO test VALUES (5), (6);
SELECT * FROM test;

SET engine_file_truncate_on_insert=1;

INSERT INTO test VALUES (0), (1), (2);
SELECT * FROM test;

SET engine_file_truncate_on_insert=0;
DROP TABLE test;
EOF

cd "$CUR_DIR" && rm -rf "$dir"
