#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The replicas of a `Replicated` database fill the table of a `CREATE ... AS SELECT` (or a `POPULATE`) with that database as
# the current database. A query sent from another current database must read there the objects it names in the current
# database of the session, or be refused. `$db.src` holds 42, `$own.src` 1 and `$db.pub` 7; `$db.jsrc` maps 1 to 42 and
# `$own.jsrc` maps 1 to 1.

db="${CLICKHOUSE_DATABASE}_replicated"
own="${CLICKHOUSE_DATABASE}_own"
udf="f_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -m -q "
        DROP DATABASE IF EXISTS $db SYNC;
        DROP DATABASE IF EXISTS $own SYNC;
        DROP FUNCTION IF EXISTS $udf;"
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -m -q "
    CREATE DATABASE $db ENGINE = Replicated('/test/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/$db', 's1', 'r1');
    CREATE DATABASE $own ENGINE = Atomic;
    CREATE TABLE $db.src (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.src VALUES (42);
    CREATE TABLE $db.pub (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $db.pub VALUES (7);
    CREATE TABLE $db.k (k UInt8) ENGINE = MergeTree ORDER BY k;
    INSERT INTO $db.k VALUES (1);
    CREATE TABLE $db.jsrc (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO $db.jsrc VALUES (1, 42);
    CREATE TABLE $own.src (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO $own.src VALUES (1);
    CREATE TABLE $own.jsrc (k UInt8, x UInt8) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO $own.jsrc VALUES (1, 1);
    CREATE FUNCTION $udf AS () -> (SELECT max(x) FROM src);"

# Runs the query with the given current database, then prints the value of `x` in the created table (1, 42 or 7 tell which
# table was read), or the code of the error and whether the table exists.
check()
{
    local case_name=$1 current_database=$2 table=$3 query=$4 result code created
    result=$(${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$current_database} --distributed_ddl_output_mode=none -m -q "$query" 2>&1)
    code=$(grep -o -m1 "Code: [0-9]*" <<< "$result")
    created=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = '$table'")
    if [ -n "$code" ]; then
        [ "$created" = 0 ] && echo "$case_name: refused, $code" || echo "$case_name: $code, but $table exists"
    else
        echo "$case_name: $(${CLICKHOUSE_CLIENT} -q "SELECT arrayStringConcat(groupArray(toString(x)), ',') FROM $db.$table")"
    fi
}

# Runs a populated materialized view `TO` an existing table from `$own`, then prints the code of the error (or OK), whether
# the view exists, and the values of `x` in the `TO` table.
check_to()
{
    local case_name=$1 view=$2 target=$3 query=$4 result code created
    result=$(${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$own} --distributed_ddl_output_mode=none -q "$query" 2>&1)
    code=$(grep -o -m1 "Code: [0-9]*" <<< "$result")
    created=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = '$view'")
    echo "$case_name: ${code:-OK}, view: $created," \
        "$target: $(${CLICKHOUSE_CLIENT} -q "SELECT if(count() = 0, 'empty', arrayStringConcat(groupArray(toString(x)), ',')) FROM $db.$target")"
}

check "C1 table of the current database" "$own" t1 \
    "CREATE TABLE $db.t1 ENGINE = Memory AS SELECT x FROM src"
check "C2 table in a CTE" "$own" t2 \
    "CREATE TABLE $db.t2 ENGINE = Memory AS WITH s AS (SELECT x FROM src) SELECT x FROM s"
check "C3 explicit columns" "$own" t3 \
    "CREATE TABLE $db.t3 (x UInt8) ENGINE = Memory AS SELECT x FROM src"
check "C4 create or replace" "$own" t1 \
    "CREATE OR REPLACE TABLE $db.t1 ENGINE = Memory AS SELECT x + 100 AS x FROM src"
check "C5 table in a SQL function" "$own" t5 \
    "CREATE TABLE $db.t5 ENGINE = Memory AS SELECT $udf() AS x"
check "C6 SQL function in a populated view" "$own" mv6 \
    "CREATE MATERIALIZED VIEW $db.mv6 ENGINE = Memory POPULATE AS SELECT $udf() AS x"
check "C7 joinGet" "$own" t7 \
    "CREATE TABLE $db.t7 ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
check "C8 joinGet in a populated view" "$own" mv8 \
    "CREATE MATERIALIZED VIEW $db.mv8 ENGINE = Memory POPULATE AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
check "C9 computed name in joinGet" "$own" t9 \
    "CREATE TABLE $db.t9 ENGINE = Memory AS SELECT joinGet(concat('js', 'rc'), 'x', toUInt8(1)) AS x"
check "C10 table argument of loop" "$own" t10 \
    "CREATE TABLE $db.t10 ENGINE = Memory AS SELECT x FROM loop(src) LIMIT 1"
check "C11 joinGet in a subquery" "$own" t11 \
    "CREATE TABLE $db.t11 ENGINE = Memory AS SELECT x FROM (SELECT joinGet('jsrc', 'x', k) AS x FROM $db.k)"
check "C12 joinGet in a materialized column" "$own" t12 \
    "CREATE TABLE $db.t12 (k UInt8, x UInt8 MATERIALIZED joinGet('jsrc', 'x', k)) ENGINE = Memory AS SELECT k FROM $db.k"
check "C13 joinGet in a CHECK constraint" "$own" t13 \
    "CREATE TABLE $db.t13 (x UInt8, CONSTRAINT c CHECK joinGet('jsrc', 'x', x) = 42) ENGINE = Memory AS SELECT k AS x FROM $db.k"

# The `TO` tables are created from `$db`: their stored expressions keep the bare name.
${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$db} --distributed_ddl_output_mode=none -m -q "
    CREATE TABLE $db.tgt14 (k UInt8, x UInt8 MATERIALIZED joinGet('jsrc', 'x', k)) ENGINE = Memory;
    CREATE TABLE $db.tgt15 (x UInt8, CONSTRAINT c CHECK joinGet('jsrc', 'x', x) = 42) ENGINE = Memory;
    CREATE TABLE $db.tgt9 (k UInt8, x UInt8 DEFAULT k + 6) ENGINE = Memory;"
check_to "C14 Join table of a materialized column of the TO table" mv14 tgt14 \
    "CREATE MATERIALIZED VIEW $db.mv14 TO $db.tgt14 POPULATE AS SELECT k FROM $db.k"
check_to "C15 Join table of a CHECK constraint of the TO table" mv15 tgt15 \
    "CREATE MATERIALIZED VIEW $db.mv15 TO $db.tgt15 POPULATE AS SELECT k AS x FROM $db.k"

check "C16 if not exists over an existing table" "$own" t1 \
    "CREATE TABLE IF NOT EXISTS $db.t1 ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
check "C17 if not exists over an existing table, explicit columns" "$own" t1 \
    "CREATE TABLE IF NOT EXISTS $db.t1 (x UInt8) ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
check "C18 if not exists, new table" "$own" t18 \
    "CREATE TABLE IF NOT EXISTS $db.t18 ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode=none -m -q "
    CREATE TABLE $db.t19 (x UInt8) ENGINE = Memory;
    DETACH TABLE $db.t19 PERMANENTLY;"
result=$(${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$own} --distributed_ddl_output_mode=none -q \
    "CREATE TABLE IF NOT EXISTS $db.t19 (x UInt8) ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x" 2>&1)
echo "C19 if not exists over a detached table: $(grep -o -m1 "Code: [0-9]*" <<< "$result" || echo OK)," \
    "attached: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 't19'")"

check "K1 qualified joinGet" "$own" k1 \
    "CREATE TABLE $db.k1 ENGINE = Memory AS SELECT joinGet('$own.jsrc', 'x', toUInt8(1)) AS x"
check "K2 current database is the replicated one" "$db" k2 \
    "CREATE TABLE $db.k2 ENGINE = Memory AS SELECT x FROM pub"
check "K3 populated view" "$own" k3 \
    "CREATE MATERIALIZED VIEW $db.k3 ENGINE = Memory POPULATE AS SELECT x FROM src"
check "K4 qualified table" "$own" k4 \
    "CREATE TABLE $db.k4 ENGINE = Memory AS SELECT x FROM $db.pub"
check "K5 joinGet, current database is the replicated one" "$db" k5 \
    "CREATE TABLE $db.k5 ENGINE = Memory AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$own} --distributed_ddl_output_mode=none -q \
    "CREATE VIEW $db.k6 AS SELECT joinGet('jsrc', 'x', toUInt8(1)) AS x"
echo "K6 view: $(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.tables WHERE database = '$db' AND name = 'k6'")"
check "K7 qualified joinGet in a materialized column" "$own" k7 \
    "CREATE TABLE $db.k7 (k UInt8, x UInt8 MATERIALIZED joinGet('$own.jsrc', 'x', k)) ENGINE = Memory AS SELECT k FROM $db.k"
check "K8 qualified joinGet in a CHECK constraint" "$own" k8 \
    "CREATE TABLE $db.k8 (x UInt8, CONSTRAINT c CHECK joinGet('$own.jsrc', 'x', x) = 1) ENGINE = Memory AS SELECT k AS x FROM $db.k"
check_to "K9 TO table with a plain default" k9 tgt9 \
    "CREATE MATERIALIZED VIEW $db.k9 TO $db.tgt9 POPULATE AS SELECT k FROM $db.k"
