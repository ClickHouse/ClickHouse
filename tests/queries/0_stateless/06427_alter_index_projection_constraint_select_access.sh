#!/usr/bin/env bash

# The server computes the expression of an index, a projection and a `CHECK` constraint over all columns, without the user.
# So adding one requires `SELECT` on the columns that it reads. Otherwise `intDiv(1, toUInt8(secret = 'guess'))` tells whether
# the guess is right. An `ASSUME` constraint is not computed, but `ASSUME public = secret` lets a query over `public` read `secret`.
# A `*`, `COLUMNS(...)` or the name of a `Nested` in a projection, a constraint or a column requires `SELECT` on the whole table,
# because it also reads the columns that are added later. So does a subquery or a table after `IN` in a projection or a constraint,
# which can read the same table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Not the database of the test: a `Replicated` one refuses `ON CLUSTER`.
db="${CLICKHOUSE_DATABASE}_atomic"
# The first user has grants on single columns, the second one on the table without one column.
user="user06427_${CLICKHOUSE_DATABASE}_$RANDOM"
user_revoked="${user}_revoked"
# `ALTER` without `RENAME COLUMN`: `GRANT` refuses to combine that one with `SELECT` on a part of the columns.
alter="ALTER UPDATE, ALTER DELETE, ALTER ADD COLUMN, ALTER DROP COLUMN, ALTER INDEX, ALTER PROJECTION, ALTER CONSTRAINT"

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE IF EXISTS $db SYNC;
DROP USER IF EXISTS $user, $user_revoked;
CREATE DATABASE $db ENGINE = Atomic;
CREATE USER $user;
CREATE USER $user_revoked;
CREATE TABLE $db.t (id UInt64, public String, secret String, tup Tuple(s String, p String), al String ALIAS secret,
    CONSTRAINT existing CHECK id < 100) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.t (id, public, secret, tup) VALUES (1, 'public_1', 'hidden_1', ('s_1', 'p_1'));
CREATE TABLE $db.field (id UInt64, public String, secret String, one Tuple(secret String), dummy Tuple(p String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.field VALUES (1, 'public_1', 'hidden_1', tuple('field_1'), tuple('p_1'));
CREATE TABLE $db.plain (id UInt64, public String, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.plain VALUES (1, 'public_1', 'hidden_1');
CREATE TABLE $db.nested (id UInt64, nt Nested(public String, secret String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.nested VALUES (1, ['public_1'], ['hidden_1']);
CREATE TABLE $db.dotted (id UInt64, public Array(String)) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0;
CREATE TABLE $db.ids (id UInt64) ENGINE = Set;
GRANT CLUSTER ON *.* TO $user, $user_revoked;
GRANT SELECT(id, public), $alter ON $db.t TO $user;
GRANT SELECT(id, public), $alter ON $db.plain TO $user;
GRANT SELECT, $alter ON $db.t TO $user_revoked;
REVOKE SELECT(secret) ON $db.t FROM $user_revoked;
GRANT SELECT, $alter ON $db.field TO $user_revoked;
REVOKE SELECT(secret) ON $db.field FROM $user_revoked;
GRANT SELECT(id, nt, \`nt.public\`, \`nt.secret\`), $alter ON $db.nested TO $user;
GRANT SELECT, $alter ON $db.nested TO $user_revoked;
REVOKE SELECT(nt) ON $db.nested FROM $user_revoked;
GRANT SELECT, $alter, ALTER RENAME COLUMN(public) ON $db.dotted TO $user_revoked;
REVOKE SELECT(id) ON $db.dotted FROM $user_revoked;
GRANT SELECT ON $db.ids TO $user, $user_revoked;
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
ALTER TABLE $db.t ADD CONSTRAINT d12 ASSUME public = secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t MODIFY CONSTRAINT existing ASSUME public = secret; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t MODIFY CONSTRAINT existing CHECK secret != 'hidden_2'; -- { serverError ACCESS_DENIED }
EOF

# The first user can read every column that `nested` has now.
echo "-- denied: a matcher or the name of a Nested in a projection, a constraint or a column, which also read the columns that are added later"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD PROJECTION m1 (SELECT * ORDER BY public); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION m2 (SELECT toString(tuple(COLUMNS('^sec'))) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD CONSTRAINT m3 CHECK toString(tuple(*)) NOT LIKE '%hidden_2%'; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD PROJECTION m5 (SELECT toString(nt) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD PROJECTION m6 (SELECT id, toString(nt) AS nt WHERE intDiv(1, toUInt8(nt LIKE '%hidden_1%')) = 1 ORDER BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN m11 String DEFAULT toString(nt); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN m12 String ALIAS toString(nt); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.nested ADD PROJECTION m4 (SELECT toString(tuple(*)) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN new1 Nested(x String), ADD PROJECTION m7 (SELECT toString(new1) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN IF NOT EXISTS new2 Nested(x String), ADD PROJECTION m8 (SELECT toString(new2) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN IF NOT EXISTS \`new3.x\` Array(String), ADD PROJECTION m9 (SELECT toString(new3) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN \`new4.x\` Array(String), ADD PROJECTION m10 (SELECT toString(new4) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
-- The default of a column also sees what a later command of the statement adds.
ALTER TABLE $db.nested ADD COLUMN m13 String DEFAULT toString(new5), ADD COLUMN new5 Nested(x String); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.nested ADD COLUMN m14 String ALIAS toString(new6), ADD COLUMN IF NOT EXISTS \`new6.x\` Array(String); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.dotted ADD COLUMN m15 String DEFAULT toString(new7), RENAME COLUMN public TO \`new7.x\`; -- { serverError ACCESS_DENIED }
EOF

# An `INSERT` or a `SELECT` with `prefer_column_name_to_alias` takes `later` for a column that is added later.
echo "-- denied: an alias in the default of a column"
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD COLUMN m16 String DEFAULT concat((public AS later), later); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN m17 String ALIAS concat((public AS later), later); -- { serverError ACCESS_DENIED }
EOF

# The server computes these without the user, when it builds the projection or checks an inserted row.
echo "-- denied: a subquery or a table after IN"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD PROJECTION s1 (SELECT id, max(intDiv(1, toUInt8(1 IN (SELECT 1 FROM $db.t WHERE secret = 'hidden_1')))) GROUP BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD CONSTRAINT s2 CHECK 1 IN (SELECT 1 FROM $db.t WHERE secret = 'hidden_1'); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD PROJECTION s3 (SELECT id WHERE 1 IN (SELECT 1 FROM $db.plain WHERE secret = 'hidden_1') ORDER BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD PROJECTION s4 (SELECT id, max(exists(SELECT 1 FROM merge('$db', '^plain\$') WHERE secret = 'hidden_1')) GROUP BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD PROJECTION s5 (SELECT id, max((id, public, 'hidden_1') IN $db.plain) GROUP BY id); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.plain ADD PROJECTION s6 (SELECT id, max(arrayExists(plain -> (id, public, 'hidden_1') IN plain, [1])) GROUP BY id); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD PROJECTION s7 (SELECT id, max(intDiv(1, toUInt8(1 IN (SELECT 1 FROM $db.t WHERE secret = 'hidden_1')))) GROUP BY id); -- { serverError ACCESS_DENIED }
EOF

# The table of a projection query is named `system.one`, the one of an index expression `_analyze_expression_table`, the one of
# a default `dummy.dummy`.
echo "-- denied: a column with the internal name of the table"
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD PROJECTION n1 (SELECT upper(one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n2 (SELECT upper(system.one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n3 (SELECT 'hidden_1' IN one.secret AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n4 (SELECT toString(tuple(one.*)) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION n5 (SELECT toString(tuple(one.COLUMNS('^sec'))) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD INDEX n6 upper(_analyze_expression_table.secret) TYPE minmax; -- { serverError ACCESS_DENIED }
EOF

# A column `one`, `dummy` or `$db` that is added later takes over the names below, also when the table has or had such a column.
# `unknown` is no column at all: another `ALTER` can add it as a `Nested` between the check of the access and the lock of the table.
echo "-- denied: a name that is not a column of the table"
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.t ADD INDEX u1 upper(_analyze_expression_table.public) TYPE minmax; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD PROJECTION u2 (SELECT upper(one.public) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN u3 String DEFAULT dummy.public; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN u4 UInt8 ALIAS 'x' IN dummy.public; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN u5 UInt8 DEFAULT id IN $db.ids; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN IF NOT EXISTS later Tuple(x String), ADD COLUMN u6 String ALIAS later.x; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN u7 String ALIAS toString(unknown); -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN dummy Tuple(public String), ADD COLUMN u8 String DEFAULT dummy.public, DROP COLUMN dummy; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN $db Tuple(ids UInt64), ADD COLUMN u9 UInt8 ALIAS id IN $db.ids, DROP COLUMN $db; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.t ADD COLUMN _analyze_expression_table Tuple(public String), ADD INDEX u10 upper(_analyze_expression_table.public) TYPE minmax, DROP COLUMN _analyze_expression_table; -- { serverError ACCESS_DENIED }
ALTER TABLE $db.field ADD COLUMN u11 String MATERIALIZED dummy.p; -- { serverError ACCESS_DENIED }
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
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD PROJECTION o4 (SELECT id, max(1 IN (SELECT 1 FROM $db.t WHERE secret = 'hidden_1')) GROUP BY id); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" --distributed_ddl_output_mode none <<EOF
ALTER TABLE $db.t ON CLUSTER test_shard_localhost ADD PROJECTION o3 (SELECT upper(one.secret) AS x ORDER BY x); -- { serverError ACCESS_DENIED }
EOF

# A projection is analyzed again after a column was added. With `prefer_column_name_to_alias` in the default profile of the
# server, an alias in it then reads the new column. A grant on the table covers that column until somebody revokes it, so an
# alias requires `SELECT` on the whole table. The setting of the session does not count.
echo "-- an alias of a projection: denied only if the server prefers a column that is added later"
dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
# Runs the queries of the standard input as a user with the given rights, on a server with the given value of the setting.
run_local()
{
    local value=$1 rights=$2
    mkdir -p "$dir/$value"
    cat > "$dir/users.xml" <<EOF
<clickhouse>
    <profiles><default><prefer_column_name_to_alias>$value</prefer_column_name_to_alias></default></profiles>
    <users><default><password></password><networks><ip>::/0</ip></networks>$rights</default></users>
    <quotas><default/></quotas>
</clickhouse>
EOF
    echo "<clickhouse><users_config>users.xml</users_config></clickhouse>" > "$dir/config.xml"
    ${CLICKHOUSE_LOCAL} --config-file "$dir/config.xml" --path "$dir/$value"
}
for value in 1 0; do
    hint=""
    [ $value = 1 ] && hint="-- { serverError ACCESS_DENIED }"
    run_local $value "" <<EOF
CREATE TABLE t (id UInt64, public String, secret String, nt Nested(public String, secret String)) ENGINE = MergeTree ORDER BY id;
EOF
    run_local $value "<grants><query>GRANT SELECT(id, public, \`nt.public\`), ALTER ADD PROJECTION ON default.t</query></grants>" <<EOF
ALTER TABLE t ADD PROJECTION l1 (WITH public AS later SELECT id, upper(later) ORDER BY id); $hint
ALTER TABLE t ADD PROJECTION l2 INDEX (public AS later) = upper(later) TYPE basic; $hint
ALTER TABLE t ADD PROJECTION l3 (SELECT id, length(nt.public) ORDER BY id);
EOF
    run_local $value "<grants><query>GRANT SELECT, ALTER ADD PROJECTION ON default.t</query><query>REVOKE SELECT(secret) ON default.t</query></grants>" <<EOF
ALTER TABLE t ADD PROJECTION l4 (WITH public AS later SELECT id, upper(later) ORDER BY id); $hint
EOF
    run_local $value "" <<EOF
SELECT 'prefer_column_name_to_alias = $value', arraySort(groupArray(name)) FROM system.projections WHERE table = 't';
EOF
done
rm -r "$dir"

echo "-- allowed: granted columns, count(*), ASSUME over granted columns, a column of the same statement, IN with a list"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD INDEX a1 upper(public) TYPE minmax;
CREATE INDEX a2 ON $db.t (id + 1) TYPE minmax;
ALTER TABLE $db.t ADD PROJECTION a3 (WITH upper(public) AS u SELECT id, u AS x WHERE x != '' ORDER BY x);
ALTER TABLE $db.t ADD PROJECTION a4 (SELECT id, count(*) GROUP BY id);
ALTER TABLE $db.t ADD PROJECTION a10 (SELECT id, arrayMap(v -> (v + 1 AS y) * y, [id]) AS a, arrayMap(v -> (v + 2 AS y) * y, [id]) AS b ORDER BY id);
ALTER TABLE $db.t ADD PROJECTION a11 (SELECT id, id IN (1, 2) AS x ORDER BY id);
ALTER TABLE $db.t ADD CONSTRAINT a5 CHECK length(public) > 0;
ALTER TABLE $db.t MODIFY CONSTRAINT existing CHECK id < 1000;
ALTER TABLE $db.t ADD CONSTRAINT a6 ASSUME public != '';
ALTER TABLE $db.t ADD COLUMN c String, ADD INDEX a7 c TYPE minmax;
ALTER TABLE $db.nested ADD PROJECTION a12 (SELECT id, length(nt.public) AS x ORDER BY x);
ALTER TABLE $db.nested ADD COLUMN \`new.x\` Array(String), ADD COLUMN y String, ADD PROJECTION a13 (SELECT id, length(new.x) AS x, upper(y) AS u ORDER BY x);
ALTER TABLE $db.nested ADD COLUMN a14 String DEFAULT toString(nt.public);
EOF
${CLICKHOUSE_CLIENT} --user "$user_revoked" <<EOF
ALTER TABLE $db.nested ADD COLUMN a15 String DEFAULT toString(new8.x), ADD COLUMN new8 Nested(x String);
ALTER TABLE $db.t ADD COLUMN a16 String DEFAULT tup.p;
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

echo "-- UPDATE and DELETE: an alias needs no grant unless a column has its name, a subquery needs one on what it reads"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.plain UPDATE public = concat((public AS w), '_', w) WHERE arrayExists(v -> (v + 1 AS y) > 1 AND y < 9, [id]) AND arrayExists(v -> (v + 1 AS y) > 1 AND y < 9, [id]);
ALTER TABLE $db.plain DELETE WHERE id NOT IN (SELECT id FROM $db.plain);
ALTER TABLE $db.plain UPDATE public = 'denied' WHERE (id AS secret) > 0 AND secret < 9; -- { serverError ACCESS_DENIED }
SELECT public FROM $db.plain;
ALTER TABLE $db.nested DELETE WHERE toString(nt) = '';
EOF

echo "-- allowed after GRANT: the columns by name, then the matcher and the subquery with the whole table"
${CLICKHOUSE_CLIENT} --query "GRANT SELECT(secret) ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" <<EOF
ALTER TABLE $db.t ADD INDEX g1 secret TYPE minmax, ADD INDEX g2 tup.s TYPE minmax;
ALTER TABLE $db.t ADD PROJECTION g3 (SELECT * ORDER BY public); -- { serverError ACCESS_DENIED }
EOF
${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON $db.t TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --mutations_sync 2 <<EOF
ALTER TABLE $db.t ADD PROJECTION g3 (SELECT * ORDER BY public);
ALTER TABLE $db.t ADD PROJECTION g4 (SELECT id, max(id IN (SELECT id FROM $db.t)) GROUP BY id);
ALTER TABLE $db.t MATERIALIZE PROJECTION g4;
ALTER TABLE $db.t ADD COLUMN g5 String DEFAULT concat((public AS later), later);
EOF

${CLICKHOUSE_CLIENT} <<EOF
SELECT 'index', name FROM system.data_skipping_indices WHERE database = '$db' AND creation = 'Explicit' ORDER BY name;
SELECT 'projection', name FROM system.projections WHERE database = '$db' ORDER BY name;
SELECT 'constraint', name, expression FROM system.constraints WHERE database = '$db' ORDER BY name;
EOF

${CLICKHOUSE_CLIENT} <<EOF
DROP DATABASE $db SYNC;
DROP USER $user, $user_revoked;
EOF
