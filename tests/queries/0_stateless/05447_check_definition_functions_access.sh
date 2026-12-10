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
    GRANT TABLE ENGINE ON MergeTree, TABLE ENGINE ON ReplicatedMergeTree, TABLE ENGINE ON Distributed TO $user;
    CREATE TABLE $db.src (s String) ENGINE = MergeTree ORDER BY demangle(s);
    CREATE TABLE $db.dst (s String, d DateTime) ENGINE = MergeTree ORDER BY s;
    CREATE MATERIALIZED VIEW $db.mv_dst ENGINE = MergeTree ORDER BY s AS SELECT s FROM $db.dst;
    CREATE TABLE $db.dict_src (id UInt64, value UInt64) ENGINE = MergeTree ORDER BY id;
    CREATE DICTIONARY $db.dict (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'dict_src' DB '$db')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE $db.j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    REVOKE SELECT ON $db.j FROM $user;
"

function run()
{
    echo "$1"
    local output
    if output=$($CLICKHOUSE_CLIENT --user "$user" --allow_introspection_functions 1 --enable_xgboost 1 -q "$2" 2>&1)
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
# `getMacro` requires `SELECT` on `system.macros`. Constant folding must not expose the macro value in an error.
run "Constant folding" "CREATE TABLE $db.t (x UInt8) ENGINE = MergeTree ORDER BY toUInt64(getMacro('replica'))"
run "ON CLUSTER" "CREATE TABLE $db.t ON CLUSTER test_shard_localhost (s String) ENGINE = MergeTree ORDER BY demangle(s)"
run "ALTER ON CLUSTER ADD INDEX" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i demangle(s) TYPE minmax"
run "ALTER ON CLUSTER MODIFY TTL" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost MODIFY TTL d + toIntervalDay(length(demangle(s)))"
run "ALTER ON CLUSTER ADD COLUMN" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN x String DEFAULT demangle(s)"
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
# The grants of the dictionary functions and `joinGet` depend on the object named by the first argument.
run "Distributed sharding key dictGet" "CREATE TABLE $db.t_dict1 (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, dictGet('$db.dict', 'value', toUInt64(1)))"
run "ALTER ON CLUSTER ADD COLUMN dictGet" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN y UInt64 DEFAULT dictGet($db.dict, 'value', toUInt64(1))"
run "ALTER ON CLUSTER ADD COLUMN joinGet" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN z UInt64 DEFAULT joinGet('$db.j', 'v', toUInt64(1))"
run "ALTER ON CLUSTER ADD COLUMN naiveBayesClassifier" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN cls UInt32 DEFAULT naiveBayesClassifier('$db.nb', s)"
run "ALTER ON CLUSTER ADD COLUMN predictXGBoost" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN score Float64 DEFAULT predictXGBoost('$db.model', toFloat64(1))"
# The second argument of `assignCentroid` is a dictionary name or the centroids.
run "ALTER ON CLUSTER ADD COLUMN assignCentroid" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN cid UInt64 DEFAULT assignCentroid([1., 2.]::Array(Float32), '$db.centroids')"
run "assignCentroid with centroids" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN cid2 UInt64 DEFAULT assignCentroid([1., 2.]::Array(Float32), [[0., 0.], [1., 2.]]::Array(Array(Float32)))"
# These names are stored as written and resolved with the current database of whatever evaluates the expression.
run "Unqualified joinGet" "ALTER TABLE $db.dst ADD COLUMN uj UInt64 DEFAULT joinGet('j', 'v', toUInt64(1))"
run "Unqualified predictXGBoost" "ALTER TABLE $db.dst ADD COLUMN ux Float64 DEFAULT predictXGBoost('model', toFloat64(1))"
run "Unqualified assignCentroid" "ALTER TABLE $db.dst ADD COLUMN uc UInt64 DEFAULT assignCentroid([1., 2.]::Array(Float32), 'centroids')"
run "Dictionary name computed by an expression" "CREATE TABLE $db.t_dict2 (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, dictGet(concat('$db.', 'dict'), 'value', toUInt64(1)))"

run "Unprivileged functions" "CREATE TABLE $db.t (s String) ENGINE = MergeTree ORDER BY cityHash64(s) PARTITION BY length(s)"
run "Unprivileged ALTER ON CLUSTER" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD INDEX i length(s) TYPE minmax"

# A `Replicated` database executes the query from its queue without the user.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_repl ENGINE = Replicated('/test/${CLICKHOUSE_DATABASE}/repl', 's1', 'r1')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ${db}_repl.dst (s String) ENGINE = ReplicatedMergeTree ORDER BY s"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TABLE, ALTER ON ${db}_repl.* TO $user"
run "Replicated database CREATE" "CREATE TABLE ${db}_repl.t (s String) ENGINE = ReplicatedMergeTree ORDER BY demangle(s)"
run "Replicated database ALTER ADD COLUMN" "ALTER TABLE ${db}_repl.dst ADD COLUMN x String DEFAULT demangle(s)"
run "Replicated database unprivileged functions" "ALTER TABLE ${db}_repl.dst ADD COLUMN y String DEFAULT lower(s)"

# An unqualified dictionary name is qualified with the current database of the session before the handoff, so the
# stored definition refers to the dictionary that was checked, as for `ALTER` without `ON CLUSTER` and for `CREATE`.
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${db}_other;
    CREATE TABLE ${db}_other.dst (s String) ENGINE = MergeTree ORDER BY s;
    GRANT ALTER ON ${db}_other.* TO $user;
    GRANT dictGet ON $db.dict TO $user;
"
run "Replicated database unqualified dictionary" "ALTER TABLE ${db}_repl.dst ADD COLUMN z UInt64 DEFAULT dictGet('dict', 'value', toUInt64(1))"
run "ON CLUSTER unqualified dictionary" "ALTER TABLE ${db}_other.dst ON CLUSTER test_shard_localhost ADD COLUMN z UInt64 DEFAULT dictGet('dict', 'value', toUInt64(1))"
$CLICKHOUSE_CLIENT -q "SELECT database = '$db' || '_repl', default_expression FROM system.columns WHERE database IN ('${db}_repl', '${db}_other') AND name = 'z' ORDER BY ALL" | sed "s/$CLICKHOUSE_DATABASE/db/g"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_repl SYNC; DROP DATABASE ${db}_other SYNC;"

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

# The dictionary names of the storage clauses of `CREATE` are qualified with the current database of the session too.
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${db}_sk;
    GRANT CREATE TABLE ON ${db}_sk.* TO $user;
"
run "ON CLUSTER sharding key with an unqualified dictionary" "CREATE TABLE ${db}_sk.d ON CLUSTER test_shard_localhost (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, dictGet('dict', 'value', toUInt64(1)))"
$CLICKHOUSE_CLIENT -q "SELECT extract(engine_full, 'dictGet[(][^,]*') FROM system.tables WHERE database = '${db}_sk' AND name = 'd'" | sed "s/$CLICKHOUSE_DATABASE/db/g"
$CLICKHOUSE_CLIENT -q "DROP DATABASE ${db}_sk SYNC"

# A definition rebuilt from stored metadata is not checked. `SYSTEM DROP DATABASE REPLICA ... WITH TABLES` recreates
# the tables stored in Keeper. The replica `s1|r9` is a stub without a database.
path="/test/${CLICKHOUSE_DATABASE}/rdb"
$CLICKHOUSE_CLIENT -q "CREATE DATABASE ${db}_rdb ENGINE = Replicated('$path', 's1', 'r1')"
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode=none -q "CREATE TABLE ${db}_rdb.t (s String) ENGINE = ReplicatedMergeTree ORDER BY demangle(s)"
$CLICKHOUSE_CLIENT -q "
    INSERT INTO system.zookeeper (name, path, value) SETTINGS async_insert = 0 VALUES ('log_ptr', '$path/replicas/s1|r9', '0');
    DROP DATABASE ${db}_rdb SYNC;
    GRANT SYSTEM DROP REPLICA, CREATE TABLE ON *.* TO $user;
"
run "Stored definition replay" "SYSTEM DROP DATABASE REPLICA 's1|r9' FROM ZKPATH '$path' WITH TABLES"

$CLICKHOUSE_CLIENT -q "GRANT INTROSPECTION ON *.* TO $user"
run "With the privilege" "CREATE TABLE $db.t2 (s String) ENGINE = MergeTree ORDER BY demangle(s)"
$CLICKHOUSE_CLIENT -q "GRANT dictGet ON $db.dict TO $user"
run "With the dictGet privilege" "CREATE TABLE $db.t_dict3 (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, dictGet('$db.dict', 'value', toUInt64(1)))"
run "MODIFY QUERY dictGet through WITH with the privilege" "ALTER TABLE $db.mv_dst ON CLUSTER test_shard_localhost MODIFY QUERY WITH '$db.dict' AS n SELECT toString(dictGet(n, 'value', toUInt64(1))) AS s FROM $db.dst"
# `joinGet` requires `SELECT` on the whole `Join` table: its key columns can differ between the hosts.
$CLICKHOUSE_CLIENT -q "GRANT SELECT(k, v) ON $db.j TO $user"
run "joinGet with column grants" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN z UInt64 DEFAULT joinGet('$db.j', 'v', toUInt64(1))"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON $db.j TO $user"
run "joinGet with the privilege" "ALTER TABLE $db.dst ON CLUSTER test_shard_localhost ADD COLUMN z UInt64 DEFAULT joinGet('$db.j', 'v', toUInt64(1))"
# A computed name is stored as the name that was checked: `currentDatabase()` gives another database in the global
# context that evaluates the sharding key later.
run "Computed joinGet name" "CREATE TABLE $db.t_cd (s String) ENGINE = Distributed(test_shard_localhost, $db, dst, joinGet(currentDatabase() || '.j', 'v', toUInt64(1)))"
$CLICKHOUSE_CLIENT -q "SELECT extract(engine_full, 'joinGet[(][^,]*') FROM system.tables WHERE database = '$db' AND name = 't_cd'" | sed "s/$CLICKHOUSE_DATABASE/db/g"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
