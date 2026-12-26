#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A subcolumn named like an `EPHEMERAL` column is read from its column everywhere: through the defaults of a part
# that lacks the column, through `merge`, and through the access check. Defaults still see the `EPHEMERAL` column
# when an `ALTER` checks their dependencies, and when a part lacks a column whose default reads an `EPHEMERAL` column.

user="user_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS eph_defaults;
CREATE TABLE eph_defaults (id UInt8, b UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO eph_defaults VALUES (1, 3);
ALTER TABLE eph_defaults ADD COLUMN a Array(UInt64) DEFAULT range(b);
ALTER TABLE eph_defaults ADD COLUMN \`a.size0\` UInt64 EPHEMERAL 7;
SELECT length(a) FROM eph_defaults SETTINGS optimize_functions_to_subcolumns = 1;
SELECT length(a) FROM eph_defaults SETTINGS optimize_functions_to_subcolumns = 0;
SELECT \`a.size0\` FROM eph_defaults;
DROP TABLE eph_defaults;

DROP TABLE IF EXISTS eph_merge;
CREATE TABLE eph_merge (a Array(UInt64), \`a.size0\` UInt64 EPHEMERAL) ENGINE = Memory;
INSERT INTO eph_merge (a) VALUES ([1, 2, 3]);
SELECT length(a) FROM merge(currentDatabase(), '^eph_merge\$') SETTINGS optimize_functions_to_subcolumns = 1;
SELECT length(a) FROM merge(currentDatabase(), '^eph_merge\$') SETTINGS optimize_functions_to_subcolumns = 0;
SELECT \`a.size0\` FROM merge(currentDatabase(), '^eph_merge\$');

DROP TABLE IF EXISTS eph_alter;
CREATE TABLE eph_alter (id UInt64, a UInt64, e UInt64 EPHEMERAL 0, v UInt64 DEFAULT e, m UInt64 MATERIALIZED e + 1) ENGINE = MergeTree ORDER BY id;
INSERT INTO eph_alter (id, a, e) VALUES (1, 2, 3);
ALTER TABLE eph_alter DROP COLUMN a;
SELECT id, v, m FROM eph_alter;
ALTER TABLE eph_alter DROP COLUMN e; -- { serverError ILLEGAL_COLUMN }
DROP TABLE eph_alter;

DROP TABLE IF EXISTS eph_dependency;
CREATE TABLE eph_dependency (id UInt8, b UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO eph_dependency VALUES (1, 7);
ALTER TABLE eph_dependency ADD COLUMN e UInt64 EPHEMERAL b + 1;
ALTER TABLE eph_dependency ADD COLUMN v UInt64 DEFAULT e;
SELECT id, v FROM eph_dependency;
SELECT id, b, v FROM eph_dependency;
DROP TABLE eph_dependency;

DROP TABLE IF EXISTS eph_union;
DROP TABLE IF EXISTS eph_child;
CREATE TABLE eph_child (id UInt64, a UInt8) ENGINE = Memory;
INSERT INTO eph_child VALUES (1, 7);
CREATE TABLE eph_union (id UInt64, a Variant(String, UInt8), \`a.UInt8\` UInt8 EPHEMERAL) ENGINE = Merge(currentDatabase(), '^eph_child\$');
SELECT variantElement(a, 'UInt8') FROM eph_union SETTINGS optimize_functions_to_subcolumns = 0;
SELECT variantElement(a, 'UInt8') FROM eph_union SETTINGS optimize_functions_to_subcolumns = 1;
SELECT \`a.UInt8\` FROM eph_union;
DROP TABLE eph_union;
DROP TABLE eph_child;

DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.eph_merge TO ${user};
GRANT SELECT(a) ON ${CLICKHOUSE_DATABASE}.eph_merge TO ${user};
"

$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT \`a.size0\` FROM ${CLICKHOUSE_DATABASE}.eph_merge"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT \`a.size0\` FROM ${CLICKHOUSE_DATABASE}.eph_merge SETTINGS allow_experimental_analyzer = 0"

$CLICKHOUSE_CLIENT -q "
DROP USER ${user};
DROP TABLE eph_merge;
"
