#!/usr/bin/env bash

# `ALTER UPDATE`, `UPDATE ... SET` and `ALTER MODIFY TTL` evaluate expressions over the table and write the result
# into columns, or delete rows by it, so they require `SELECT` on every column those expressions read. Otherwise
# `UPDATE public = secret` copies a column the user cannot read into one they can.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user05830_${CLICKHOUSE_DATABASE}_$RANDOM"
db=${CLICKHOUSE_DATABASE}

# A TTL must depend on a column of the table, so the TTLs use `pd`, a date column the user can read.
${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
CREATE USER $user;
CREATE TABLE $db.records (id UInt64, d Date, pd Date, public String, secret String, t Tuple(a String, b String))
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO $db.records VALUES (1, '2100-01-01', '2100-01-01', 'public_1', 'secret_1', ('a_1', 'b_1')), (2, '2100-01-01', '2100-01-01', 'public_2', 'secret_2', ('a_2', 'b_2'));
GRANT SELECT(id, pd, public), ALTER UPDATE, ALTER TTL ON $db.records TO $user;
EOF

# An alias with the name of a column does not hide the column: with `prefer_column_name_to_alias` the column is read.
echo "-- denied: expressions reading columns without SELECT"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records UPDATE public = secret WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records UPDATE public = 'x' WHERE secret = 'secret_1'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records UPDATE public = t.a WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records UPDATE public = arrayMap(t -> records.t.a, [1])[1] WHERE 1; -- { serverError ACCESS_DENIED }
UPDATE $db.records SET public = secret WHERE 1 SETTINGS enable_lightweight_update = 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records UPDATE public = (toString(id) AS secret) WHERE secret = 'secret_1'; -- { serverError ACCESS_DENIED }
UPDATE $db.records SET public = 'x' WHERE (toString(id) AS secret) != '' AND secret = 'secret_1' SETTINGS enable_lightweight_update = 1, prefer_column_name_to_alias = 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY TTL d + INTERVAL 1 DAY; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.records MODIFY TTL pd + INTERVAL 1 DAY GROUP BY id SET public = any(secret); -- { serverError ACCESS_DENIED }
EOF

echo "-- data and metadata unchanged"
${CLICKHOUSE_CLIENT} --query "SELECT id, public FROM $db.records ORDER BY id"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.mutations WHERE database = '$db' AND table = 'records'"
${CLICKHOUSE_CLIENT} --query "SELECT position(create_table_query, 'TTL') > 0 FROM system.tables WHERE database = '$db' AND name = 'records'"

# An alias of the expression that is not a column, `u`, needs no grant.
echo "-- allowed: expressions reading granted columns"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records UPDATE public = concat(upper(public) AS u, u) WHERE id = 1;
UPDATE $db.records SET public = concat(public, '_', toString(id)) WHERE id = 2 SETTINGS enable_lightweight_update = 1;
ALTER TABLE $db.records MODIFY TTL pd + INTERVAL 1 DAY GROUP BY id SET public = any(public);
SELECT id, public FROM $db.records ORDER BY id;
EOF

echo "-- allowed: a grant on the subcolumn, which is checked by its own name"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`t.a\`) ON $db.records TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records UPDATE public = t.a WHERE id = 1;
SELECT id, public FROM $db.records ORDER BY id;
EOF

echo "-- allowed after GRANT SELECT(secret, d)"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret, d) ON $db.records TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.records UPDATE public = secret WHERE id = 1;
UPDATE $db.records SET public = secret WHERE id = 2 SETTINGS enable_lightweight_update = 1;
ALTER TABLE $db.records MODIFY TTL d + INTERVAL 1 DAY WHERE secret = 'secret_1';
SELECT id, public FROM $db.records ORDER BY id;
EOF

# `t.a` is the subcolumn `a` of the column `t`, not the column `a` qualified with the table `t`.
echo "-- denied: a subcolumn of a column named like the table"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.t (id UInt64, public String, t Tuple(a String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t VALUES (1, 'public_1', tuple('a_1'));
GRANT SELECT(id, public, a), ALTER UPDATE ON $db.t TO $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t UPDATE public = t.a WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(\`t.a\`) ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t UPDATE public = t.a WHERE 1;
SELECT id, public FROM $db.t;
EOF

# `hidden.s` is no subcolumn of the table as it is, but the earlier command makes it one, so the column `hidden` is read.
echo "-- denied: a field that an earlier command of the statement adds to a revoked column"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.schema (id UInt64, public String, hidden Tuple(p String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.schema VALUES (1, 'public_1', tuple('hidden_1'));
GRANT SELECT, ALTER MODIFY COLUMN, ALTER UPDATE ON $db.schema TO $user;
REVOKE SELECT(hidden) ON $db.schema FROM $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.schema MODIFY COLUMN hidden Tuple(s String), UPDATE public = hidden.s WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "SELECT id, public, hidden.p FROM $db.schema"

# Without the analyzer, `x.s` in `x -> x.s` is the subcolumn `s` of the column `x` when there is one, not a field of
# the parameter of the lambda, and a mutation may run without the analyzer. The right side of `IN` is qualified with the
# database whatever the lambda binds: `'hidden' IN s` is `$db.s`, the subcolumn `s` of the column named like the database.
echo "-- denied: a field of a lambda parameter named like a column the user cannot read"
${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE $db.l (id UInt64, public String, arr Array(Tuple(s String)), x Tuple(s String), \`$db\` Tuple(s String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.l VALUES (1, 'public_1', [tuple('arr_1')], tuple('x_1'), tuple('hidden'));
GRANT SELECT(arr), ALTER UPDATE ON $db.l TO $user;
EOF
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.l UPDATE public = arrayStringConcat(arrayMap(x -> x.s, arr)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "SELECT id, public FROM $db.l"
echo "-- denied: a lambda parameter or an alias on the right side of IN, qualified with the database"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.l UPDATE public = toString(arrayMap(s -> 'hidden' IN s, [1])) WHERE 1; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.l UPDATE public = toString(tuple((toUInt8(1) AS s), 'hidden' IN s)) WHERE 1; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "SELECT id, public FROM $db.l"

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user;
DROP TABLE IF EXISTS $db.records;
DROP TABLE IF EXISTS $db.t;
DROP TABLE IF EXISTS $db.schema;
DROP TABLE IF EXISTS $db.l;
EOF
