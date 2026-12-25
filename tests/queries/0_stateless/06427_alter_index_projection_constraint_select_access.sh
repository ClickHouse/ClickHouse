#!/usr/bin/env bash

# The server computes the expression of an index, a projection and a `CHECK` constraint over all columns, without the user.
# So adding one requires `SELECT` on the columns that it reads. Otherwise `intDiv(1, toUInt8(secret = 'guess'))` tells whether
# the guess is right. A `*` or `COLUMNS(...)` in a projection or a constraint requires `SELECT` on the whole table, because it
# also reads the columns that are added later.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not the database of the test: a `Replicated` one refuses `ON CLUSTER`.
db="${CLICKHOUSE_DATABASE}_atomic"
# The first user has grants on single columns, the second one on the table without one column.
user="user06427_${CLICKHOUSE_DATABASE}_$RANDOM"
user_revoked="${user}_revoked"

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $db SYNC;
DROP USER IF EXISTS $user, $user_revoked;
CREATE DATABASE $db ENGINE = Atomic;
CREATE USER $user;
CREATE USER $user_revoked;
CREATE TABLE $db.t (id UInt64, public String, secret String, tup Tuple(s String, p String), al String ALIAS secret,
    CONSTRAINT existing CHECK id < 100) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t (id, public, secret, tup) VALUES (1, 'public_1', 'hidden_1', ('s_1', 'p_1'));
CREATE TABLE $db.field (id UInt64, public String, secret String, one Tuple(secret String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.field VALUES (1, 'public_1', 'hidden_1', tuple('field_1'));
CREATE TABLE $db.nested (id UInt64, nt Nested(public String, secret String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.nested VALUES (1, ['public_1'], ['hidden_1']);
GRANT CLUSTER ON *.* TO $user, $user_revoked;
GRANT SELECT(id, public), ALTER ON $db.t TO $user;
GRANT SELECT, ALTER ON $db.t TO $user_revoked;
REVOKE SELECT(secret) ON $db.t FROM $user_revoked;
GRANT SELECT, ALTER ON $db.field TO $user_revoked;
REVOKE SELECT(secret) ON $db.field FROM $user_revoked;
GRANT SELECT, ALTER ON $db.nested TO $user_revoked;
REVOKE SELECT(nt) ON $db.nested FROM $user_revoked;
EOF

echo "-- denied: expressions reading columns without SELECT"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD INDEX d1 intDiv(1, toUInt8(secret = 'hidden_1')) TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD INDEX d2 tup.s TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD INDEX d3 al TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN c String, ADD INDEX d4 concat(c, secret) TYPE minmax; -- { serverError ACCESS_DENIED }
CREATE INDEX d5 ON $db.t (secret) TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION d6 (SELECT id, intDiv(1, toUInt8(secret = 'hidden_1')) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION d7 (SELECT id WHERE secret = 'hidden_1' ORDER BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION d8 (WITH secret AS s SELECT id, upper(s) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION d9 (SELECT id, count() GROUP BY id, secret); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION d10 INDEX secret TYPE basic; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD CONSTRAINT d11 CHECK id != 2 OR secret != 'hidden_2'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t MODIFY CONSTRAINT existing CHECK secret != 'hidden_2'; -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: a matcher in a projection or a constraint"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD PROJECTION m1 (SELECT * ORDER BY public); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION m2 (SELECT toString(tuple(COLUMNS('^sec'))) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD CONSTRAINT m3 CHECK toString(tuple(*)) NOT LIKE '%hidden_2%'; -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.nested ADD PROJECTION m4 (SELECT toString(tuple(*)) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
EOF

# The table of a projection query is named `system.one`, the one of an index expression `_analyze_expression_table`.
echo "-- denied: a column with the internal name of the table"
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD PROJECTION n1 (SELECT upper(one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n2 (SELECT upper(system.one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n3 (SELECT 'hidden_1' IN one.secret AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n4 (SELECT toString(tuple(one.*)) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n5 (SELECT toString(tuple(one.COLUMNS('^sec'))) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD INDEX n6 upper(_analyze_expression_table.secret) TYPE minmax; -- { serverError ACCESS_DENIED }
EOF

# A SQL function `sumIf` that is created later replaces the aggregate function in the stored query.
echo "-- denied: a name that can become a SQL function"
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD PROJECTION f1 (SELECT public, sumIf(id, id > 0) GROUP BY public); -- { serverError ACCESS_DENIED }
EOF

echo "-- denied: ON CLUSTER"
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD INDEX o1 secret TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD PROJECTION o2 (SELECT * ORDER BY public); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD PROJECTION o3 (SELECT upper(one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
EOF

echo "-- allowed: granted columns, count(*), ASSUME, a column of the same statement"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD INDEX a1 upper(public) TYPE minmax;
CREATE INDEX a2 ON $db.t (id + 1) TYPE minmax;
ALTER TABLE $db.t ADD PROJECTION a3 (WITH upper(public) AS u SELECT id, u AS x WHERE x != '' ORDER BY x);
ALTER TABLE $db.t ADD PROJECTION a4 (SELECT id, count(*) GROUP BY id);
ALTER TABLE $db.t ADD PROJECTION a10 (SELECT id, arrayMap(v -> (v + 1 AS y) * y, [id]) AS a, arrayMap(v -> (v + 2 AS y) * y, [id]) AS b ORDER BY id);
ALTER TABLE $db.t ADD CONSTRAINT a5 CHECK length(public) > 0;
ALTER TABLE $db.t MODIFY CONSTRAINT existing CHECK id < 1000;
ALTER TABLE $db.t ADD CONSTRAINT a6 ASSUME secret != '';
ALTER TABLE $db.t ADD COLUMN c String, ADD INDEX a7 c TYPE minmax;
EOF
${CLICKHOUSE_CLIENT} --user "$user" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD INDEX a8 public TYPE minmax;
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD PROJECTION a9 (SELECT public, count(*) GROUP BY public);
EOF

echo "-- allowed: UPDATE that reads a field through a matcher, or a column named one"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(tup) ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t UPDATE public = toString(tuple(tup.*)) WHERE 1;
SELECT public FROM $db.t;
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" --mutations_sync 2 <<EOF
ALTER TABLE $db.field UPDATE public = one.secret WHERE 1;
SELECT public FROM $db.field;
EOF

echo "-- allowed after GRANT: the columns by name, then the matcher with the whole table"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD INDEX g1 secret TYPE minmax, ADD INDEX g2 tup.s TYPE minmax;
ALTER TABLE $db.t ADD PROJECTION g3 (SELECT * ORDER BY public); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "ALTER TABLE $db.t ADD PROJECTION g3 (SELECT * ORDER BY public)"

${CLICKHOUSE_CLIENT} <<EOF
SELECT 'index', name FROM system.data_skipping_indices WHERE database = '$db' AND creation = 'Explicit' ORDER BY name;
SELECT 'projection', name FROM system.projections WHERE database = '$db' ORDER BY name;
SELECT 'constraint', name, expression FROM system.constraints WHERE database = '$db' ORDER BY name;
EOF

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE $db SYNC;
DROP USER $user, $user_revoked;
EOF
