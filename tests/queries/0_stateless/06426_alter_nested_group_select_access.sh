#!/usr/bin/env bash

# The columns `n.a` and `n.b` form a flattened `Nested`, and an expression reads all of them by the name `n`. So `ALTER`,
# `UPDATE` and `DELETE` require `SELECT` on each of them, like `SELECT n` does. The columns may change before the expression
# is analyzed, so a name requires `SELECT` on every column above and below it, whatever it means now. And a column that
# the same `ALTER` adds is exempt from the check only when nothing that exists can be read under its name. A name with the
# table in front, and a name on the right side of `IN`, require `SELECT` on every column that they can mean. A lambda with a
# name, and a function that is passed by name and can be a SQL function, require `SELECT` on the whole table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not the database of the test: a `Replicated` one refuses `ON CLUSTER`, and an `ALTER` that both adds a column and updates.
db="${CLICKHOUSE_DATABASE}_atomic"
same="${CLICKHOUSE_DATABASE}_same"
# The first user cannot read one column of a `Nested`, the second one has grants on single columns only.
user="user06426_${CLICKHOUSE_DATABASE}_$RANDOM"
user_columns="${user}_columns"
leak="leak_${CLICKHOUSE_DATABASE}"
open="open_${CLICKHOUSE_DATABASE}"
# `ALTER` without `RENAME COLUMN`: `GRANT` refuses to combine that one with `SELECT` on a part of the columns.
alter="ALTER UPDATE, ALTER DELETE, ALTER ADD COLUMN, ALTER MODIFY COLUMN, ALTER DROP COLUMN, ALTER TTL"

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $db SYNC;
DROP DATABASE IF EXISTS $same SYNC;
DROP USER IF EXISTS $user, $user_columns;
CREATE DATABASE $db ENGINE = Atomic;
CREATE DATABASE $same ENGINE = Atomic;
CREATE USER $user;
CREATE USER $user_columns;

CREATE TABLE $db.t (id UInt64, public String, n Nested(secret String, open String)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.t VALUES (1, 'public_1', ['hidden_1'], ['open_1']);
CREATE TABLE $db.gap (id UInt64, \`n.open\` Array(String), public String, \`n.secret\` Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.gap VALUES (1, ['open_1'], 'public_1', ['hidden_1']);
CREATE TABLE $db.dots (id UInt64, public String, \`a.b.secret\` Array(String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.dots VALUES (1, 'public_1', ['hidden_1']);
CREATE TABLE $same.$same (id UInt64, public String, n Nested(secret String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $same.$same VALUES (1, 'public_1', ['hidden_1']);
CREATE TABLE $same.operand (id UInt64, public String, \`$same\` Tuple(x String), \`$same.x\` String ALIAS 'masked') ENGINE = MergeTree ORDER BY id;
INSERT INTO $same.operand (id, public, \`$same\`) VALUES (1, 'public_1', tuple('hidden_1'));
GRANT SELECT, $alter ON $db.t TO $user;
GRANT SELECT, $alter ON $db.gap TO $user;
GRANT SELECT, $alter ON $db.dots TO $user;
GRANT SELECT, $alter ON $same.$same TO $user;
REVOKE SELECT(\`n.secret\`) ON $db.t FROM $user;
REVOKE SELECT(\`n.secret\`) ON $db.gap FROM $user;
REVOKE SELECT(\`a.b.secret\`) ON $db.dots FROM $user;
REVOKE SELECT(\`n.secret\`) ON $same.$same FROM $user;
GRANT SELECT(id, public, n), $alter ON $db.t TO $user_columns;
GRANT SELECT(id, public, \`$same.x\`), $alter ON $same.operand TO $user_columns;
EOF

echo "-- denied: the name of a Nested with a column the user cannot read"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
SELECT n FROM $db.t; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = 'x' WHERE toString(n) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t DELETE WHERE toString(n) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
UPDATE $db.t SET public = toString(n) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.t WHERE toString(n) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN leak1 String ALIAS toString(n); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN leak2 String DEFAULT toString(n); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(t.n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString($db.t.n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(arrayMap(n -> t.n, [1])) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(tuple(n.*)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(tuple(n.COLUMNS('secret'))) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.gap UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.dots UPDATE public = toString(a) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

# In `toString(n) AS n` the inner `n` is the `Nested`, not the alias. An alias inside a lambda does not count outside of it.
echo "-- denied: the name of the Nested is also an alias of the expression"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t UPDATE public = (toString(n) AS n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = concat(arrayMap(x -> (toString(x) AS n), [1])[1], toString(n)) WHERE 1; -- { serverError ACCESS_DENIED }
UPDATE $db.t SET public = (toString(n) AS n) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.t WHERE (toString(n) AS n) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN leak3 String ALIAS (toString(n) AS n); -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: a grant on the name of the Nested only"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
SELECT n FROM $db.t; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

# There `IN (n)` is `IN (db.n)`, which is read as the column `n` of the table `db`.
echo "-- denied: the right side of IN on a table named like its database"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $same.$same UPDATE public = toString(tuple('hidden_1') IN (n)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

# There `IN (x)` is `IN (db.x)`, which is read as the column `db.x`, or as the subcolumn `x` of the column `db`.
echo "-- denied: the right side of IN on a table with a column named like its database"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $same.operand DROP COLUMN \`$same.x\`, UPDATE public = toString('hidden_1' IN (x)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

echo "-- data and columns unchanged"
${CLICKHOUSE_CLIENT} <<EOF
SELECT id, public FROM $db.t;
SELECT id, public FROM $db.gap;
SELECT id, public FROM $db.dots;
SELECT id, public FROM $same.$same;
SELECT id, public, \`$same.x\` FROM $same.operand;
SELECT table, groupArray(name) FROM (SELECT table, name FROM system.columns WHERE database = '$db' ORDER BY table, position) GROUP BY table ORDER BY table;
EOF

echo "-- allowed: a readable column of the Nested, a lambda parameter with its name, the Nested after GRANT"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t UPDATE public = toString(n.open) WHERE 1;
SELECT public FROM $db.t;
ALTER TABLE $db.t UPDATE public = toString(arrayMap(n -> n + 1, [1])) WHERE 1;
SELECT public FROM $db.t;
EOF
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`n.secret\`) ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t UPDATE public = toString(n) WHERE 1;
SELECT public FROM $db.t;
EOF

# `add`: the table has only the column `n.secret` of `n`, and with `share_nested_offsets = 0` a column `n` can be added.
# `both`: `n` and `n.secret` are independent columns. `scalar`, `mixed`: `n.secret` is no array, so `n` does not read it now.
# `shadow`: the column `n.s` hides the subcolumn `s` of the column `n`. `deep`: `j.a.b` has two columns above it.
# `sub`: the user has a grant on a subcolumn only. `$db`, `a.b`: `x.x.col` is `x.col` or `col`, and `a.b.col` is `col`.
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.add (id UInt64, public String, n Nested(secret String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO $db.add VALUES (1, 'public_1', ['hidden_1']);
CREATE TABLE $db.sizes (id UInt64, public String, n Nested(secret String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1;
INSERT INTO $db.sizes VALUES (1, 'public_1', ['hidden_1', 'hidden_2']);
CREATE TABLE $db.both (id UInt64, public String, n String, \`n.secret\` Array(String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO $db.both VALUES (1, 'public_1', 'plain_1', ['hidden_1']);
CREATE TABLE $db.scalar (id UInt64, public String, \`n.secret\` String, \`n.k\` Array(UInt8)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
INSERT INTO $db.scalar VALUES (1, 'public_1', '[''hidden_1'']', [7]);
CREATE TABLE $db.mixed (id UInt64, public String, \`n.secret\` String, \`n.k\` Array(UInt8)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1;
INSERT INTO $db.mixed VALUES (1, 'public_1', 'hidden_1', [7]);
CREATE TABLE $db.shadow (id UInt64, public String, n Tuple(s String), \`n.s\` String ALIAS 'masked') ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.shadow (id, public, n) VALUES (1, 'public_1', tuple('hidden_1'));
CREATE TABLE $db.deep (id UInt64, public String, secret String, j Tuple(a Tuple(b String)), \`j.a\` Tuple(b String) ALIAS tuple(secret)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.deep (id, public, secret, j) VALUES (1, 'public_1', 'hidden_1', tuple(tuple('open_1')));
CREATE TABLE $db.sub (id UInt64, public String, tup Tuple(s String, h String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.sub VALUES (1, 'public_1', tuple('open_1', 'hidden_1'));
CREATE TABLE $db.part (id UInt64, public String, secret String) ENGINE = MergeTree PARTITION BY secret ORDER BY id;
INSERT INTO $db.part VALUES (1, 'public_1', 'hidden_1');
CREATE TABLE $db.shard (id UInt64, public String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.shard VALUES (1, 'public_1', 'hidden_1');
CREATE TABLE $db.$db (id UInt64, public String, \`$db.secret\` Array(String), secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.$db VALUES (1, 'public_1', ['hidden_1'], 'open_1');
CREATE TABLE $db.\`a.b\` (id UInt64, public String, secret String) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.\`a.b\` VALUES (1, 'public_1', 'hidden_1');
CREATE TABLE $db.plain (id UInt64, public String, secret String, n Nested(secret String)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.plain VALUES (1, 'public_1', 'hidden_1', ['hidden_1']);
CREATE TABLE $db.fn (id UInt64, public String, secret String, tup Tuple(a String)) ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.fn VALUES (1, 'public_1', 'hidden_1', tuple('open_1'));
CREATE OR REPLACE FUNCTION $leak AS x -> toString(secret);
CREATE OR REPLACE FUNCTION $open AS x -> concat(x, toString(id), tup.a);
CREATE TABLE $db.dist (id UInt64, public String) ENGINE = Distributed('test_shard_localhost', '$db', shard);
CREATE TABLE $db.merge_gone (id UInt64) ENGINE = Merge('$same', '.*');
CREATE TABLE $db.alias_gone ENGINE = Alias('$same', '$same');
GRANT CLUSTER ON *.* TO $user, $user_columns;
GRANT SELECT(id, public), $alter ON $db.add TO $user_columns;
GRANT SELECT(id, public), $alter ON $db.sizes TO $user_columns;
GRANT SELECT(id, public, n), $alter, ALTER RENAME COLUMN(n) ON $db.both TO $user_columns;
GRANT SELECT(id, public, \`n.s\`), $alter, ALTER RENAME COLUMN(\`n.s\`) ON $db.shadow TO $user_columns;
GRANT SELECT(id, public, j), $alter ON $db.deep TO $user_columns;
GRANT SELECT(id, public, \`tup.s\`), $alter ON $db.sub TO $user_columns;
GRANT SELECT(id, public), $alter ON $db.part TO $user_columns;
GRANT $alter, ALTER RENAME COLUMN ON $db.part TO $user;
GRANT SELECT(id, public), $alter ON $db.dist TO $user_columns;
GRANT ALTER ADD COLUMN ON $db.merge_gone TO $user_columns;
GRANT SELECT, $alter ON $db.scalar TO $user;
REVOKE SELECT(\`n.secret\`) ON $db.scalar FROM $user;
GRANT SELECT, $alter ON $db.mixed TO $user;
REVOKE SELECT(\`n.secret\`) ON $db.mixed FROM $user;
GRANT SELECT, $alter ON $db.$db TO $user;
REVOKE SELECT(\`$db.secret\`) ON $db.$db FROM $user;
GRANT SELECT, $alter ON $db.\`a.b\` TO $user;
REVOKE SELECT(secret) ON $db.\`a.b\` FROM $user;
GRANT SELECT, $alter ON $db.plain TO $user;
REVOKE SELECT(secret, \`n.secret\`) ON $db.plain FROM $user;
GRANT SELECT(id, public), $alter ON $db.plain TO $user_columns;
GRANT SELECT, $alter ON $db.fn TO $user;
REVOKE SELECT(secret) ON $db.fn FROM $user;
GRANT SELECT(id, public, tup), $alter ON $db.fn TO $user_columns;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
GRANT TABLE ENGINE ON Memory TO $user;
EOF

# The columns of a `Nested` share the array sizes, so the new `n.extra` has the sizes of the existing `n.secret`.
echo "-- denied: an existing column under the name of a column that the statement adds"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.add ADD COLUMN n Nested(extra String), UPDATE public = toString(n.secret) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.add ADD COLUMN n Nested(extra String) DEFAULT [tuple('x')], UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.add ADD COLUMN n String, UPDATE public = toString(n.secret) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.add ADD COLUMN n Tuple(secret Array(String)) ALIAS tuple(['x']), UPDATE public = toString(n.secret) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.sizes ADD COLUMN \`n.extra\` Array(String), UPDATE public = toString(length(n.extra)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

# A column can have the name of a virtual column, and without it the name reads the virtual one: here the value of `secret`.
echo "-- denied: a virtual column under the name of a column that the statement adds"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 --allow_reserved_column_names 1 <<EOF
ALTER TABLE $db.part ADD COLUMN _partition_value String, DROP COLUMN _partition_value, UPDATE public = toString(_partition_value) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.part ADD COLUMN _partition_value String, DROP COLUMN _partition_value, UPDATE public = _partition_value.1 WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.part ADD COLUMN _partition_value String, DROP COLUMN _partition_value, DELETE WHERE toString(_partition_value) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
EOF
# This user can rename all columns, so it has no `SELECT` on the table.
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 --allow_reserved_column_names 1 <<EOF
ALTER TABLE $db.part ADD COLUMN _partition_value String, RENAME COLUMN _partition_value TO z, UPDATE public = toString(_partition_value) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: a name that means other columns after another command of the statement"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.both DROP COLUMN n, UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.both RENAME COLUMN n TO z, UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.both DROP COLUMN n, MODIFY COLUMN public String ALIAS toString(n); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.both DROP COLUMN n, ADD COLUMN n Nested(extra String) DEFAULT [tuple('x')], UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.shadow DROP COLUMN \`n.s\`, UPDATE public = n.s WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.shadow RENAME COLUMN \`n.s\` TO \`n.z\`, UPDATE public = n.s WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.shadow DROP COLUMN \`n.s\`, MODIFY COLUMN public String ALIAS n.s; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.deep DROP COLUMN j, UPDATE public = j.a.b WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.scalar MODIFY COLUMN \`n.secret\` Array(String), UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

# Another statement may change the columns before the mutation runs, so the same names are refused without such a command.
echo "-- denied: a name with a column above or below it that the user cannot read"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.both UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.shadow UPDATE public = n.s WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.deep UPDATE public = j.a.b WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.sub UPDATE public = tup.h WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.mixed UPDATE public = toString(n) WHERE 1; -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: a name with the table in front that can mean a column the user cannot read"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.$db UPDATE public = toString($db.$db.secret) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.$db DELETE WHERE toString($db.$db.secret) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
UPDATE $db.\`a.b\` SET public = a.b.secret WHERE 1 SETTINGS enable_lightweight_update = 1, enable_table_namespaces = 1; -- { serverError ACCESS_DENIED }
UPDATE $db.\`a.b\` SET public = $db.a.b.secret WHERE 1 SETTINGS enable_lightweight_update = 1, enable_table_namespaces = 1; -- { serverError ACCESS_DENIED }
EOF

# The name of a temporary table is not qualified with the database, and a column with that name wins.
echo "-- denied: the right side of IN with the name of a column and of a temporary table"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
CREATE TEMPORARY TABLE n (x String);
CREATE TEMPORARY TABLE secret (x String);
ALTER TABLE $db.plain UPDATE public = toString(tuple('hidden_1') IN (n)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain UPDATE public = toString('hidden_1' IN (secret)) WHERE 1; -- { serverError ACCESS_DENIED }
UPDATE $db.plain SET public = toString(tuple('hidden_1') IN (n)) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.plain WHERE tuple('hidden_1') IN (n); -- { serverError ACCESS_DENIED }
EOF

# A lambda with a name can replace a function of that name, also in other expressions, and then a lambda parameter reads the
# column of its name. Without the name `arrayMap` for a lambda, the last statement is the usual `arrayMap`.
echo "-- denied: a lambda with a name, without SELECT on the whole table"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.plain UPDATE public = concat(arrayMap((secret -> toString(secret)) AS f, ['a'])[1], f(x -> x)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain UPDATE public = concat(arrayMap((n -> toString(n)) AS f, ['a'])[1], f(x -> x)) WHERE 1; -- { serverError ACCESS_DENIED }
UPDATE $db.plain SET public = concat(arrayMap((n -> toString(n)) AS f, ['a'])[1], f(x -> x)) WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.plain WHERE concat(arrayMap((n -> toString(n)) AS f, ['a'])[1], f(x -> x)) LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD COLUMN leak4 String ALIAS concat(arrayMap((n -> toString(n)) AS f, ['a'])[1], f(x -> x)); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain UPDATE public = concat(arrayMap((y -> 'x') AS k, [1])[1], k((g -> g(x -> x)) AS apply), apply(secret -> toString(secret))) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain UPDATE public = 'x' WHERE 0, DELETE WHERE 0 AND arrayMap((y -> 'x') AS k, [1])[1] = k((g -> g(x -> x)) AS apply), UPDATE public = apply(secret -> toString(secret)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain UPDATE public = concat(arrayMap((y -> toString(y)) AS joinGet, ['a'])[1], joinGet(secret)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD COLUMN m1 String DEFAULT concat(toString(arrayFilter((y -> 1) AS k, [1])), toString(k(((f, a) -> f(x -> x)) AS arrayMap))); -- { serverError ACCESS_DENIED }
EOF

# The body of a SQL function that is passed by name is not in the statement. The column `$leak` can be dropped before the
# expression is analyzed, and a SQL function with an unknown name can be created before that.
echo "-- denied: a SQL function by name, without SELECT on the whole table"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn UPDATE public = arrayMap($leak, [1])[1] WHERE 1; -- { serverError ACCESS_DENIED }
UPDATE $db.fn SET public = arrayMap($leak, [1])[1] WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
DELETE FROM $db.fn WHERE arrayMap($leak, [1])[1] LIKE '%hidden%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ADD COLUMN leak5 String ALIAS arrayMap($leak, [1])[1]; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn UPDATE public = arrayMap($leak | upper, [1])[1] WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn UPDATE public = toString(tuple(tup.* APPLY($leak))) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn UPDATE public = unknown_$leak(1) WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn ADD COLUMN $leak String, DROP COLUMN $leak, UPDATE public = arrayMap($leak, [1])[1] WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.fn ON CLUSTER test_shard_localhost UPDATE public = arrayMap($leak, [1])[1] WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ON CLUSTER test_shard_localhost ADD COLUMN leak11 String ALIAS toString('hidden_1' IN (dummy.secret)); -- { serverError ACCESS_DENIED }
EOF

# A stored expression is analyzed over a table with one of these names. A column that the statement adds does not change that.
echo "-- denied: the name of a placeholder table in front of a column"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn ADD COLUMN leak6 String ALIAS dummy.secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ADD COLUMN leak7 String DEFAULT dummy.secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ADD COLUMN leak8 String DEFAULT dummy.dummy.secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ADD COLUMN leak10 String ALIAS toString('hidden_1' IN (dummy.secret)); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn MODIFY TTL toDateTime(id) + INTERVAL 1 DAY GROUP BY id SET public = max(_analyze_expression_table.secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn MODIFY TTL toDateTime(id) + INTERVAL 1 DAY GROUP BY id SET public = max(_analyze_expression_db._analyze_expression_table.secret); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn ADD COLUMN dummy Tuple(secret String), ADD COLUMN leak9 String ALIAS dummy.secret, DROP COLUMN dummy; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.fn ADD COLUMN dummy Tuple(secret String), ADD COLUMN leak12 String ALIAS toString('hidden_1' IN (dummy.secret)), DROP COLUMN dummy; -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: the hosts of ON CLUSTER and the shards of a Distributed table may have the added column"
${CLICKHOUSE_CLIENT} --user "$user_columns" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.add ON CLUSTER test_shard_localhost ADD COLUMN n Nested(extra String), UPDATE public = toString(n.secret) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.add ON CLUSTER test_shard_localhost ADD COLUMN x String, UPDATE public = x WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ON CLUSTER test_shard_localhost UPDATE public = concat(arrayMap((secret -> toString(secret)) AS f, ['a'])[1], f(x -> x)) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.dist ADD COLUMN secret String, MODIFY COLUMN public String ALIAS secret; -- { serverError ACCESS_DENIED }
EOF

echo "-- data and columns unchanged"
${CLICKHOUSE_CLIENT} <<EOF
SELECT id, public FROM $db.add;
SELECT id, public FROM $db.sizes;
SELECT id, public FROM $db.both;
SELECT id, public FROM $db.scalar;
SELECT id, public FROM $db.mixed;
SELECT id, public FROM $db.shadow;
SELECT id, public FROM $db.deep;
SELECT id, public FROM $db.sub;
SELECT id, public FROM $db.part;
SELECT id, public FROM $db.$db;
SELECT id, public FROM $db.\`a.b\`;
SELECT id, public FROM $db.plain;
SELECT id, public FROM $db.fn;
SELECT table, groupArray(name) FROM (SELECT table, name FROM system.columns WHERE database = '$db' AND table IN ('add', 'sizes', 'both', 'scalar', 'mixed', 'shadow', 'deep', 'sub', 'part', 'dist', 'plain', 'fn') ORDER BY table, position) GROUP BY table ORDER BY table;
EOF

echo "-- allowed: columns with new names"
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.add ADD COLUMN x String DEFAULT 'new', UPDATE public = x WHERE 1;
SELECT public FROM $db.add;
ALTER TABLE $db.add ADD COLUMN \`m.a\` Array(String) DEFAULT ['new_m'], UPDATE public = m.a[1] WHERE 1;
SELECT public FROM $db.add;
ALTER TABLE $db.add ADD COLUMN nn String DEFAULT 'new_nn', UPDATE public = nn WHERE 1;
SELECT public FROM $db.add;
EOF

echo "-- allowed: a temporary table with a new name on the right side of IN"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
CREATE TEMPORARY TABLE ids (x UInt64);
INSERT INTO ids VALUES (1);
UPDATE $db.plain SET public = 'in_ids' WHERE id IN ids SETTINGS enable_lightweight_update = 1;
SELECT public FROM $db.plain;
EOF

echo "-- allowed: a built-in function by name, a lambda without a name, a SQL function that reads other columns"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn UPDATE public = arrayMap(toString, [id])[1] WHERE 1;
SELECT public FROM $db.fn;
ALTER TABLE $db.fn UPDATE public = arrayMap(x -> concat(x, 'x'), [tup.a])[1] WHERE 1;
SELECT public FROM $db.fn;
ALTER TABLE $db.fn UPDATE public = $open('f') WHERE 1;
SELECT public FROM $db.fn;
EOF

echo "-- allowed: a lambda with a name and a SQL function by name, with SELECT on the whole table"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.fn TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.fn UPDATE public = toString(arrayMap((x -> x + 1) AS f, [1])) WHERE 1;
SELECT public FROM $db.fn;
ALTER TABLE $db.fn UPDATE public = arrayMap($leak, [1])[1] WHERE 1;
SELECT public FROM $db.fn;
EOF

echo "-- allowed: a subcolumn with a grant of its own, and the names above after GRANT on the other column"
${CLICKHOUSE_CLIENT} <<EOF
GRANT SELECT(\`n.secret\`) ON $db.both TO $user_columns;
GRANT SELECT(n) ON $db.shadow TO $user_columns;
GRANT SELECT(\`j.a\`, secret) ON $db.deep TO $user_columns;
GRANT SELECT(\`n.secret\`) ON $db.mixed TO $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user_columns" --mutations_sync 2 <<EOF
ALTER TABLE $db.sub UPDATE public = tup.s WHERE 1;
SELECT public FROM $db.sub;
ALTER TABLE $db.both UPDATE public = toString(n) WHERE 1;
SELECT public FROM $db.both;
ALTER TABLE $db.shadow UPDATE public = n.s WHERE 1;
SELECT public FROM $db.shadow;
ALTER TABLE $db.deep UPDATE public = j.a.b WHERE 1;
SELECT public FROM $db.deep;
EOF
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.mixed UPDATE public = toString(n) WHERE 1;
SELECT public FROM $db.mixed;
EOF

# The check must not look at the sources of the table: they may be gone, and the user may not know about them.
echo "-- a table with a missing source: denied without a grant, allowed with it"
${CLICKHOUSE_CLIENT} --query "DROP DATABASE $same SYNC"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.merge_gone ADD COLUMN y String; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.alias_gone ADD COLUMN y String; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_columns" --query "ALTER TABLE $db.merge_gone ADD COLUMN x String"
${CLICKHOUSE_CLIENT} --query "SELECT groupArray(name) FROM (SELECT name FROM system.columns WHERE database = '$db' AND table = 'merge_gone' ORDER BY position)"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user, $user_columns;
DROP DATABASE IF EXISTS $db SYNC;
DROP FUNCTION $leak;
DROP FUNCTION $open;
EOF
