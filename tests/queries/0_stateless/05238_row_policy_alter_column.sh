#!/usr/bin/env bash

# A column that a row policy of the table reads cannot be dropped or renamed.
# A shell test, because this release keeps a query parameter in the filter of a row policy as it is,
# so the name of the database is put into the text of the filter.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "
CREATE TABLE t (id UInt32, tenant UInt32, note String, owner UInt8, extra UInt8) ENGINE = MergeTree ORDER BY id;
INSERT INTO t VALUES (1, 1, 'a', 0, 0), (2, 2, 'b', 0, 0), (3, 1, 'c', 0, 0);
CREATE ROW POLICY p ON t USING tenant = 1 AND length(t.note) > 0 AND ${CLICKHOUSE_DATABASE}.t.owner = 0 TO ALL;

ALTER TABLE t DROP COLUMN tenant; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t RENAME COLUMN note TO comment; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN owner; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE t DROP COLUMN extra;
SELECT 'other columns are free', arraySort(groupArray(id)) FROM t;

-- a new type and clear column keep the column
ALTER TABLE t MODIFY COLUMN tenant UInt64;
ALTER TABLE t CLEAR COLUMN owner;
SELECT 'modify and clear', arraySort(groupArray(id)) FROM t;

-- to rename, move the policy to the new name first
ALTER ROW POLICY p ON t USING tenant_id = 1 TO ALL;
ALTER TABLE t RENAME COLUMN tenant TO tenant_id;
SELECT 'rename after the policy', arraySort(groupArray(id)) FROM t;

-- if exists on a missing column stays a no-op
CREATE TABLE ts (id UInt32) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY ps ON ts USING gone = 1 TO ALL;
ALTER TABLE ts DROP COLUMN IF EXISTS gone;
ALTER TABLE ts RENAME COLUMN IF EXISTS gone TO still_gone;

-- a subcolumn and a nested child read their column
CREATE TABLE tn (id UInt32, j JSON, tp Tuple(a UInt8, b UInt8), n Nested(x UInt8, y UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pn ON tn USING j.user.name = 'x' AND tp.a = 1 AND n.x[1] = 1 TO ALL;
ALTER TABLE tn DROP COLUMN j; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tn RENAME COLUMN tp TO tp2; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tn DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tn RENAME COLUMN n.x TO n.z; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tn DROP COLUMN n.y;
ALTER TABLE tn DROP COLUMN tp, ADD COLUMN tp Tuple(a UInt8, b UInt8);

-- a read of a whole nested group survives the drop of one child
CREATE TABLE tg (id UInt32, n Nested(x UInt8, y UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pg ON tg USING notEmpty(n) TO ALL;
ALTER TABLE tg DROP COLUMN n.x;
ALTER TABLE tg RENAME COLUMN n.y TO n.z;
ALTER TABLE tg DROP COLUMN n; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a column of its own named a.b is not a subcolumn of a
CREATE TABLE td (id UInt32, a UInt32, \`a.b\` UInt32) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pd ON td USING \`a.b\` = 1 TO ALL;
ALTER TABLE td DROP COLUMN a;
ALTER TABLE td DROP COLUMN \`a.b\`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a lambda parameter is not a column
CREATE TABLE tl (id UInt32, x UInt8, arr Array(UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pl ON tl USING arrayExists(x -> x = 1, arr) TO ALL;
ALTER TABLE tl DROP COLUMN x;
ALTER TABLE tl DROP COLUMN arr; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- a name that the same alter gives to another column stays
CREATE TABLE tr (id UInt32, x UInt32, y UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO tr VALUES (1, 1, 1);
CREATE ROW POLICY pr ON tr USING x = 1 TO ALL;
ALTER TABLE tr DROP COLUMN x, ADD COLUMN x UInt32 DEFAULT 1;
ALTER TABLE tr DROP COLUMN x, RENAME COLUMN y TO x;
SELECT 'created again', arraySort(groupArray(id)) FROM tr;

-- a nested column created again brings back its elements
CREATE TABLE tc (id UInt32, n Nested(x UInt8)) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pc ON tc USING length(n.x) > 0 TO ALL;
ALTER TABLE tc DROP COLUMN n.x, ADD COLUMN n Nested(y UInt8); -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tc DROP COLUMN n.x, ADD COLUMN n Nested(x UInt8);
SELECT 'nested created again', count() FROM tc;
DROP ROW POLICY pc ON tc;

-- with prefer_column_name_to_alias a reader binds x to the column, so the drop would widen the filter
CREATE TABLE ta (id UInt32, x UInt32) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pa ON ta USING (1 AS x) = x TO ALL;
ALTER TABLE ta DROP COLUMN x; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- without the column named tf.x the filter would read the column x, another column
CREATE TABLE tf (id UInt32, x UInt32, \`tf.x\` UInt32) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pf ON tf USING tf.x = 1 TO ALL;
ALTER TABLE tf DROP COLUMN \`tf.x\`; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }

-- the names inside a subquery belong to the tables that it reads
CREATE TABLE allowed (tenant UInt32) ENGINE = MergeTree ORDER BY tenant;
INSERT INTO allowed VALUES (1);
CREATE TABLE tq (id UInt32, k UInt32, tenant UInt32) ENGINE = MergeTree ORDER BY id;
INSERT INTO tq VALUES (1, 1, 0), (2, 2, 0);
CREATE ROW POLICY pq ON tq USING k IN (SELECT tenant FROM ${CLICKHOUSE_DATABASE}.allowed) TO ALL;
ALTER TABLE tq DROP COLUMN k; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
ALTER TABLE tq RENAME COLUMN tenant TO tenant_id;
SELECT 'subquery', arraySort(groupArray(id)) FROM tq;

-- a policy on the whole database counts
CREATE TABLE tw (id UInt32, w UInt8) ENGINE = MergeTree ORDER BY id;
CREATE ROW POLICY pdb ON * USING w = 1 TO ALL;
ALTER TABLE tw DROP COLUMN w; -- { serverError ALTER_OF_COLUMN_IS_FORBIDDEN }
DROP ROW POLICY pdb ON *;

DROP ROW POLICY p ON t, ps ON ts, pn ON tn, pg ON tg, pd ON td, pl ON tl, pr ON tr, pa ON ta, pf ON tf, pq ON tq;
"
