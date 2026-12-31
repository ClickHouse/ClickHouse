#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-fasttest
# zookeeper: `ON CLUSTER`.
# no-replicated-database: `ON CLUSTER` is not supported in a `Replicated` database.
# no-fasttest: creates a `Replicated` database.

# Functions of the expressions stored in a table definition are checked against the user who declares them.
# `demangle` requires the `INTROSPECTION` privilege.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TABLE, CREATE VIEW, DROP TABLE, DROP VIEW, ALTER, SELECT, INSERT ON $db.* TO $user;
    GRANT CLUSTER, REMOTE ON *.* TO $user;
    GRANT TABLE ENGINE ON * TO $user;
    GRANT CREATE DATABASE ON ${db}_pg.* TO $user;
    CREATE TABLE $db.src (s String) ENGINE = MergeTree ORDER BY demangle(s);
    CREATE TABLE $db.dst (s String, d DateTime) ENGINE = MergeTree ORDER BY s;
    CREATE TABLE $db.lw (s String) ENGINE = MergeTree ORDER BY tuple() SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
    CREATE MATERIALIZED VIEW $db.mv_dst ENGINE = MergeTree ORDER BY s AS SELECT s FROM $db.dst;
    CREATE TABLE $db.dict_src (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE DICTIONARY $db.dict (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src' DB '$db')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE $db.j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    REVOKE SELECT ON $db.j FROM $user;
    CREATE FUNCTION ${db}_demangle AS (x) -> demangle(x);
    CREATE FUNCTION ${db}_self AS (x) -> (SELECT * APPLY(${db}_self) FROM (SELECT x AS v));
"

function run()
{
    echo "$1"
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$user" --allow_introspection_functions 1 --enable_database_materialized_postgresql 1 --allow_experimental_lightweight_update 1 -q "$2" 2>&1)
    then
        echo 'OK'
    elif grep -q -E 'necessary to have the grant (demangle|dictGet|SELECT)(\([^)]*\))? ON' <<< "$output"
    then
        echo 'ACCESS_DENIED'
    else
        grep -o -m1 -E 'Code: [0-9]+' <<< "$output" || echo "$output"
    fi
}

run "ORDER BY" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY demangle(s)"
run "PARTITION BY" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY s PARTITION BY demangle(s)"
run "TTL" "CREATE TABLE $db.t (s String, d DateTime) ENGINE = MergeTree ORDER BY s TTL d + toIntervalDay(length(demangle(s)))"
run "CONSTRAINT" "CREATE TABLE $db.t (s String, CONSTRAINT c CHECK demangle(s) != '') ENGINE = MergeTree ORDER BY s"
run "Text index preprocessor" "CREATE TABLE $db.t (s String, INDEX i s TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = demangle(s))) ENGINE = MergeTree ORDER BY s"
run "Distributed sharding key" "CREATE TABLE $db.t (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, cityHash64(demangle(s)))"
run "Materialized view inner table" "CREATE MATERIALIZED VIEW $db.mv ENGINE = MergeTree ORDER BY demangle(s) AS SELECT s FROM $db.dst"
run "AS src" "CREATE TABLE $db.t AS $db.src"
# A macro not in `public_macros` requires `SELECT` on `system.macros`. Constant folding must not expose the macro value in an error.
run "Constant folding" "CREATE TABLE $db.t (x UInt8) ENGINE = MergeTree ORDER BY toUInt64(getMacro('test'))"
run "Constant folding ON CLUSTER" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (x UInt8) ENGINE = MergeTree ORDER BY toUInt64(getMacro('test'))"
run "ON CLUSTER" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (s String) ENGINE = MergeTree ORDER BY demangle(s)"
run "ALTER ON CLUSTER ADD INDEX" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i demangle(s) TYPE minmax"
run "ALTER ON CLUSTER MODIFY TTL" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost MODIFY TTL d + toIntervalDay(length(demangle(s)))"
run "ALTER ON CLUSTER ADD COLUMN" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN x String DEFAULT demangle(s)"
# The privileges that depend on the arguments are checked too: `dictGet` on the dictionary it names.
run "ALTER ON CLUSTER ADD COLUMN with dictGet" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN y UInt64 DEFAULT dictGet('$db.dict', 'value', toUInt64(length(s)))"
run "ALTER ON CLUSTER ADD PROJECTION INDEX" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD PROJECTION p INDEX demangle(s) TYPE basic()"
# The function of `APPLY(f)` is not a node of the tree.
run "ALTER ON CLUSTER ADD PROJECTION with APPLY" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD PROJECTION p (SELECT * APPLY(demangle) ORDER BY s)"
run "ALTER ON CLUSTER ADD PROJECTION INDEX with APPLY" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD PROJECTION p INDEX * APPLY(demangle) TYPE basic()"
run "ALTER ON CLUSTER ADD PROJECTION with APPLY of a SQL UDF" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD PROJECTION p (SELECT * APPLY(${db}_demangle) ORDER BY s)"
run "ALTER ON CLUSTER ADD PROJECTION INDEX with APPLY of a SQL UDF" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD PROJECTION p INDEX * APPLY(${db}_demangle) TYPE basic()"
# A SQL UDF whose body applies itself is rejected, not checked without end.
run "ALTER ADD PROJECTION with APPLY of a recursive SQL UDF" "ALTER TABLE $db.dst ADD PROJECTION p (SELECT * APPLY(${db}_self) ORDER BY s)"
# A chain of SQL UDFs whose bodies apply the previous one twice: each body is checked once, not 2^25 times.
chain="CREATE FUNCTION ${db}_chain0 AS (x) -> x;"
for i in $(seq 1 25); do
    chain+="CREATE FUNCTION ${db}_chain$i AS (x) -> (SELECT * APPLY(${db}_chain$((i - 1))) APPLY(${db}_chain$((i - 1))) FROM (SELECT x AS v));"
done
$CLICKHOUSE_CLIENT -q "$chain"
run "APPLY of a chain of SQL UDFs" "ALTER TABLE $db.missing ADD PROJECTION p (SELECT * APPLY(${db}_chain25) ORDER BY s)"
# An argument that is not a literal is not known to the check: `assignCentroid` must not take it for the name of a dictionary.
run "ADD COLUMN with assignCentroid of a constant array" "ALTER TABLE $db.dst ADD COLUMN c UInt32 DEFAULT assignCentroid([1., 2.], CAST([[0.0, 0.0]], 'Array(Array(Float32))'))"
# The hosts of `ON CLUSTER` run mutations without the user.
run "ALTER ON CLUSTER UPDATE" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost UPDATE s = demangle(s) WHERE 1"
run "ALTER ON CLUSTER DELETE" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost DELETE WHERE demangle(s) != ''"
run "ALTER ON CLUSTER DROP PARTITION" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost DROP PARTITION tuple(demangle('a'))"
run "ON CLUSTER lightweight DELETE" "DELETE FROM $db.dst ON CLUSTER test_shard_localhost WHERE demangle(s) != ''"
run "ON CLUSTER lightweight DELETE through a SQL UDF" "DELETE FROM $db.dst ON CLUSTER test_shard_localhost WHERE ${db}_demangle(s) != ''"
run "ON CLUSTER lightweight UPDATE" "UPDATE $db.lw ON CLUSTER test_shard_localhost SET s = demangle(s) WHERE 1"
# A function passed by name to a higher-order function or composed with `|` is called by the hosts too.
run "ALTER ON CLUSTER UPDATE with a function passed by name" "ALTER TABLE $db.lw ON CLUSTER test_shard_localhost UPDATE s = arrayStringConcat(arrayMap(demangle, [s])) WHERE 1"
run "ALTER ON CLUSTER ADD COLUMN with a composed function" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN z1 String DEFAULT arrayStringConcat(arrayMap(demangle | lower, [s]))"
run "ON CLUSTER with a SQL UDF passed by name" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (s String) ENGINE = MergeTree ORDER BY arrayStringConcat(arrayMap(${db}_demangle, [s]))"
# The arguments of a function passed by name are known only at execution: a macro name is not known to be public.
run "ALTER ON CLUSTER UPDATE with getMacro passed by name" "ALTER TABLE $db.lw ON CLUSTER test_shard_localhost UPDATE s = arrayStringConcat(arrayMap((x -> 'test') | getMacro, [1])) WHERE 1"
run "ALTER ON CLUSTER UPDATE with APPLY of getMacro" "ALTER TABLE $db.lw ON CLUSTER test_shard_localhost UPDATE s = (SELECT * APPLY(x -> 'test') APPLY(getMacro) FROM (SELECT 1)) WHERE 1"
run "Unprivileged function passed by name" "ALTER TABLE $db.dst ADD COLUMN z2 String DEFAULT arrayStringConcat(arrayMap(lower, [s]))"
# `GROUP BY` keys and `SET` assignments of a TTL are not in `children` of the AST.
run "ON CLUSTER TTL GROUP BY SET" "CREATE TABLE $db.t_ttl ON CLUSTER test_shard_localhost (s String, d DateTime, x String) ENGINE = MergeTree ORDER BY s TTL d GROUP BY s SET x = any(demangle(x))"
run "ALTER ON CLUSTER MODIFY TTL GROUP BY SET" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost MODIFY TTL d GROUP BY s SET d = max(d + length(demangle(s)))"
run "ALTER ON CLUSTER MODIFY QUERY" "ALTER TABLE $db.mv_dst ON CLUSTER test_shard_localhost MODIFY QUERY SELECT demangle(s) AS s FROM $db.dst"
# The query of `MODIFY QUERY` is analyzed with the user's context, as for `CREATE MATERIALIZED VIEW`: aliases of `WITH`
# are resolved, and the tables it reads are checked.
run "ALTER ON CLUSTER MODIFY QUERY dictGet through WITH" "ALTER TABLE $db.mv_dst ON CLUSTER test_shard_localhost MODIFY QUERY WITH '$db.dict' AS n SELECT toString(dictGet(n, 'value', toUInt64(1))) AS s FROM $db.dst"
run "ALTER ON CLUSTER MODIFY QUERY source table" "ALTER TABLE $db.mv_dst ON CLUSTER test_shard_localhost MODIFY QUERY SELECT toString(v) AS s FROM $db.j"
run "Local MODIFY QUERY" "ALTER TABLE $db.mv_dst MODIFY QUERY SELECT demangle(s) AS s FROM $db.dst"
# Checked also when `IF NOT EXISTS` makes the command a no-op.
run "ADD COLUMN IF NOT EXISTS on an existing column" "ALTER TABLE $db.dst ADD COLUMN IF NOT EXISTS s String DEFAULT demangle(s)"
run "Unprivileged functions" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY cityHash64(s) PARTITION BY length(s)"
# The tables of a `MaterializedPostgreSQL` database are created from its table overrides with the global context.
run "Table override" "CREATE DATABASE ${db}_pg ENGINE = MaterializedPostgreSQL('localhost:1', 'db', 'u', 'p') TABLE OVERRIDE t (PARTITION BY demangle(s))"
run "ON CLUSTER table override" "CREATE DATABASE ${db}_pg ON CLUSTER test_shard_localhost ENGINE = MaterializedPostgreSQL('localhost:1', 'db', 'u', 'p') TABLE OVERRIDE t (PARTITION BY demangle(s))"
run "Table override through a SQL UDF" "CREATE DATABASE ${db}_pg ENGINE = MaterializedPostgreSQL('localhost:1', 'db', 'u', 'p') TABLE OVERRIDE t (PARTITION BY ${db}_demangle(s))"
run "Unprivileged ALTER ON CLUSTER" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i length(s) TYPE minmax"

# A `Replicated` database executes the query from its queue without the user.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_repl ENGINE = Replicated('/test/${CLICKHOUSE_DATABASE}/repl', 's1', 'r1')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ${db}_repl.dst (s String) ENGINE = ReplicatedMergeTree ORDER BY s"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TABLE, ALTER, SELECT ON ${db}_repl.* TO $user"
run "Replicated database CREATE" "CREATE TABLE ${db}_repl.t (s String) ENGINE = ReplicatedMergeTree ORDER BY demangle(s)"
run "Replicated database ALTER ADD COLUMN" "ALTER TABLE ${db}_repl.dst ADD COLUMN x String DEFAULT demangle(s)"
run "Replicated database unprivileged functions" "ALTER TABLE ${db}_repl.dst ADD COLUMN y String DEFAULT lower(s)"

$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_repl SYNC"

# The unqualified names of the query of `MODIFY QUERY` are stored resolved in the database of the view, so they are
# checked against the tables of that database, not of the session.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE $db.rsrc (s String) ENGINE = MergeTree ORDER BY s;
    CREATE DATABASE ${db}_rv;
    CREATE TABLE ${db}_rv.rsrc (s String) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW ${db}_rv.rmv REFRESH EVERY 1 HOUR ENGINE = MergeTree ORDER BY s AS SELECT s FROM $db.rsrc;
    CREATE MATERIALIZED VIEW ${db}_rv.mv ENGINE = MergeTree ORDER BY s AS SELECT s FROM $db.rsrc;
    GRANT ALTER ON ${db}_rv.* TO $user;
    GRANT SET DEFINER ON default TO $user;
"
run "ON CLUSTER MODIFY QUERY of a refreshable view" "ALTER TABLE ${db}_rv.rmv ON CLUSTER test_shard_localhost MODIFY QUERY SELECT s FROM rsrc"
run "Local MODIFY QUERY of a refreshable view" "ALTER TABLE ${db}_rv.rmv MODIFY QUERY SELECT s FROM rsrc"
run "ON CLUSTER MODIFY QUERY of a view" "ALTER TABLE ${db}_rv.mv ON CLUSTER test_shard_localhost MODIFY QUERY SELECT s FROM rsrc"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_rv SYNC"

$CLICKHOUSE_CLIENT -q "GRANT INTROSPECTION ON *.* TO $user"
run "With the privilege" "CREATE TABLE $db.t2 (s String) ENGINE = MergeTree ORDER BY demangle(s)"
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON $db.dict TO $user"
run "MODIFY QUERY dictGet through WITH with the privilege" "ALTER TABLE $db.mv_dst ON CLUSTER test_shard_localhost MODIFY QUERY WITH '$db.dict' AS n SELECT toString(dictGet(n, 'value', toUInt64(1))) AS s FROM $db.dst"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS $db.mv_dst SYNC;
    DROP DICTIONARY IF EXISTS $db.dict;
    DROP TABLE IF EXISTS $db.dict_src, $db.dst, $db.src, $db.lw, $db.j, $db.rsrc, $db.t, $db.t2, $db.t_ttl SYNC;
"
$CLICKHOUSE_CLIENT -q "DROP USER $user"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${db}_demangle"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${db}_self"
for i in $(seq 0 25); do $CLICKHOUSE_CLIENT -q "DROP FUNCTION ${db}_chain$i"; done
