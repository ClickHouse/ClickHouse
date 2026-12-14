#!/usr/bin/env bash
# A default expression that fails every time it is computed is rejected when a table is defined
# (`06134_default_expression_type_check` covers that), but a table that an older server stored with such a default
# must keep working: it loads, its data is readable, unrelated `ALTER` queries work, a backup of it restores, and a
# refreshable materialized view over it refreshes. What writes the default anew is still rejected: a copy of the
# table, a full-definition `ATTACH`, and a `MODIFY COLUMN` that restates its type.
#
# Such a definition can no longer be written through SQL, so the stored metadata of tables created with a valid
# default is edited into the form an older server wrote.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORKING_DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
CREATE DATABASE db;
CREATE TABLE db.src (v Array(Float32), b Float32 DEFAULT v[1]) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO db.src (v) VALUES ([1.5]);
CREATE TABLE db.no_default (v Array(Float32), b Float32 DEFAULT v[1]) ENGINE = MergeTree ORDER BY tuple();
CREATE TABLE db.tgt (id UInt64, v Array(Float32), b Float32 DEFAULT v[1]) ENGINE = MergeTree ORDER BY id;
CREATE MATERIALIZED VIEW db.mv REFRESH EVERY 1 YEAR TO db.tgt AS SELECT 1 AS id, [2.5]::Array(Float32) AS v, 2.5::Float32 AS b;
SYSTEM WAIT VIEW db.mv;
CREATE TABLE db.tf AS file('${WORKING_DIR}/tf.csv', 'CSV', 'v Array(Float32), b Float32 DEFAULT v[1]');
INSERT INTO db.tf VALUES ([3.5], 3.5);
"

# `DEFAULT v[1]` -> `DEFAULT v`: a `Float32` column with a default of type `Array(Float32)`.
for table in src no_default tgt tf; do
    metadata_file=$(grep -rl 'DEFAULT v\[1\]' "${WORKING_DIR}" --include="${table}.sql")
    sed -i 's/DEFAULT v\[1\]/DEFAULT v/' "${metadata_file}"
    # Without this the load below would run against an unmodified definition, i.e. assert nothing.
    grep -c -E 'DEFAULT v([^[]|$)' "${metadata_file}"
done

$CLICKHOUSE_LOCAL --path "${WORKING_DIR}" -q "
-- The tables load, and their data is readable.
SELECT 'src', v, b FROM db.src;
SELECT 'tf', v, b FROM db.tf;

-- The default itself fails when it is computed, as it did on the older server.
INSERT INTO db.src (v, b) VALUES ([2], 2);
INSERT INTO db.src (v) VALUES ([3]); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Short ATTACH and unrelated ALTERs keep working.
DETACH TABLE db.src;
ATTACH TABLE db.src;
ALTER TABLE db.src ADD COLUMN z UInt8 DEFAULT 1;
SELECT 'after attach and alter', count() FROM db.src;

-- A backup of the table restores.
BACKUP TABLE db.src TO Memory('backup_06135') FORMAT Null;
RESTORE TABLE db.src AS db.restored FROM Memory('backup_06135') FORMAT Null;
SELECT 'restored', count() FROM db.restored;

-- The refresh re-creates the target from its stored definition.
SYSTEM REFRESH VIEW db.mv;
SYSTEM WAIT VIEW db.mv;
SELECT 'refreshed', id, b FROM db.tgt;
-- The view refreshes at every start of clickhouse-local, so no later run may exit while a refresh is in progress.
DROP TABLE db.mv;

-- What writes the default anew is rejected: a copy of the table,
CREATE TABLE db.copy AS db.src; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
CREATE TABLE db.clone CLONE AS db.src; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT 'copies', count() FROM system.tables WHERE database = 'db' AND name IN ('copy', 'clone');
-- a full-definition \`ATTACH\`,
ATTACH TABLE db.full (v Array(Float32), b Float32 DEFAULT v) ENGINE = MergeTree ORDER BY tuple(); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
-- and a \`MODIFY COLUMN\` that restates the type of the column.
ALTER TABLE db.src MODIFY COLUMN b Float32 CODEC(ZSTD); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The setting lets such a definition through.
SET allow_default_expressions_that_always_fail = 1;
CREATE TABLE db.copy AS db.src;
SELECT 'copy with the setting', count() FROM system.tables WHERE database = 'db' AND name = 'copy';
SET allow_default_expressions_that_always_fail = 0;

-- Writing a new default repairs the table.
ALTER TABLE db.src MODIFY COLUMN b Float32 DEFAULT v[1];
INSERT INTO db.src (v) VALUES ([4.5]);
SELECT 'repaired', b FROM db.src ORDER BY b;
-- So does removing the default.
ALTER TABLE db.no_default MODIFY COLUMN b REMOVE DEFAULT;
INSERT INTO db.no_default (v) VALUES ([5.5]);
SELECT 'default removed', b FROM db.no_default;
"

# The error names the column, also when the failure is inside its default rather than in the conversion to its type.
$CLICKHOUSE_LOCAL -q "CREATE TABLE t (v Array(Float32), b Float64 DEFAULT toFloat32(v) + 1) ENGINE = MergeTree ORDER BY tuple()" 2>&1 \
    | grep -o 'the default expression of column [^ ]*'
# A default that reads another default contains it: the error names the inner one, `b`, although `d` comes first.
$CLICKHOUSE_LOCAL -q "CREATE TABLE t (v Array(Float32), d Float64 DEFAULT b + 1, b Float32 DEFAULT toFloat32(v)) ENGINE = MergeTree ORDER BY tuple()" 2>&1 \
    | grep -o 'the default expression of column [^ ]*'
# The same in `ALTER`, which makes its own made-up names.
$CLICKHOUSE_LOCAL -q "CREATE TABLE t (v Array(Float32), a Float32) ENGINE = MergeTree ORDER BY tuple(); ALTER TABLE t ADD COLUMN b Float64 DEFAULT toFloat32(v) + 1" 2>&1 \
    | grep -o 'the default expression of column [^ ]*'
$CLICKHOUSE_LOCAL -q "CREATE TABLE t (v Array(Float32), a Float32) ENGINE = MergeTree ORDER BY tuple(); ALTER TABLE t MODIFY COLUMN a Float64 DEFAULT toFloat32(v) + 1" 2>&1 \
    | grep -o 'the default expression of column [^ ]*'
# A default written as a call of `_CAST` is not the conversion of the column before it to its type.
$CLICKHOUSE_LOCAL -q "CREATE TABLE t (v Array(Float32), a Float32 DEFAULT _CAST(toFloat32(v), 'Float32'), c DEFAULT toFloat32(v)) ENGINE = MergeTree ORDER BY tuple()" 2>&1 \
    | grep -o 'the default expression of column [^ ]*'

rm -rf "${WORKING_DIR}"
