#!/usr/bin/env bash
# Tags: shard, no-replicated-database
# no-replicated-database: in a `Replicated` database the `CREATE` runs from the DDL queue without the user,
# so the check asserted here does not apply there. See https://github.com/ClickHouse/ClickHouse/issues/111561
# The sharding key of a `Distributed` table is an expression of the user who creates the table. It is analyzed with
# the access rights of that user: a scalar subquery in it reads tables, and functions such as `joinGet` check the
# grants when they are built. The same holds for the sharding key of the table function `remote`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06183_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password --prefer_localhost_replica 1"
db="${CLICKHOUSE_DATABASE}"

# Prints the error code of a query, or OK.
function result()
{
    local out
    if out=$($user_client "$@" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';

    CREATE TABLE secret (id UInt32, value UInt32) ENGINE = MergeTree ORDER BY id;
    INSERT INTO secret VALUES (1, 42);
    CREATE TABLE secret_join (id UInt32, value UInt32) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO secret_join VALUES (1, 42);

    CREATE TABLE local (k UInt32) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE dist_of_admin (k UInt32)
        ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), local, joinGet('$db.secret_join', 'value', k));

    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.dist_subquery TO $user;
    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.dist_join_get TO $user;
    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.dist_join_get_unqualified TO $user;
    GRANT SELECT, INSERT ON $db.local TO $user;
    GRANT INSERT ON $db.dist_of_admin TO $user;
    GRANT TABLE ENGINE ON Distributed TO $user;
    GRANT REMOTE ON *.* TO $user;
    GRANT CREATE TEMPORARY TABLE ON *.* TO $user;
"

create_subquery="CREATE TABLE $db.dist_subquery (k UInt32)
    ENGINE = Distributed(test_cluster_two_shards_localhost, $db, local, k + assumeNotNull((SELECT max(value) FROM $db.secret)))"
create_join_get="CREATE TABLE $db.dist_join_get (k UInt32)
    ENGINE = Distributed(test_cluster_two_shards_localhost, $db, local, joinGet('$db.secret_join', 'value', k))"
# The table keeps an expression built in the default database of the server, so a name without a database is checked there,
# and not in the current database of the user, where the user has the grants on a table of the same name.
create_join_get_unqualified="CREATE TABLE $db.dist_join_get_unqualified (k UInt32)
    ENGINE = Distributed(test_cluster_two_shards_localhost, $db, local, joinGet('secret_join', 'value', k))"
insert_remote="INSERT INTO FUNCTION remote('127.0.0.{1,2}', $db, local, k + assumeNotNull((SELECT max(value) FROM $db.secret))) VALUES (100)"

echo "--- the user has no grants on the tables used in the sharding key"
result -q "$create_subquery"
result -q "$create_join_get"
result -q "$insert_remote"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('dist_subquery', 'dist_join_get', 'dist_join_get_unqualified')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM local"

echo "--- the definition of another user is not checked again on INSERT"
result --distributed_foreground_insert 1 -q "INSERT INTO $db.dist_of_admin VALUES (1)"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM local"

echo "--- the user has the grants"
$CLICKHOUSE_CLIENT --multiline -q "
    GRANT SELECT ON $db.secret TO $user;
    GRANT SELECT ON $db.secret_join TO $user;
"
result -q "$create_subquery"
result -q "$create_join_get"
result -q "$create_join_get_unqualified"
result --distributed_foreground_insert 1 -q "$insert_remote"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name IN ('dist_subquery', 'dist_join_get', 'dist_join_get_unqualified')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM local"

echo "--- a name without a database means the object that the table will use"
# The table keeps the key and analyzes it with the default database of the server as the current one, and without
# the temporary tables of the session. So the grants are checked on the object found that way, and not on an object
# with the same name among the temporary tables of the session, in its current database or in the default database
# of the user.
default_db=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'default_database'")
join="join_06183_${CLICKHOUSE_DATABASE}"
create_temporary="CREATE TEMPORARY TABLE $join (id UInt32, value UInt32) ENGINE = Join(ANY, LEFT, id)"
create_unqualified="CREATE TABLE $db.dist_unqualified (k UInt32)
    ENGINE = Distributed(test_cluster_two_shards_localhost, $db, local, joinGet('$join', 'value', k))"

$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE \`$default_db\`.$join (id UInt32, value UInt32) ENGINE = Join(ANY, LEFT, id);
    INSERT INTO \`$default_db\`.$join VALUES (1, 42);
    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.dist_unqualified TO $user;
    GRANT TABLE ENGINE ON Join TO $user;
"
echo "a temporary table with the same name:"
result -q "$create_temporary"
result -q "$create_temporary; $create_unqualified"
echo "a table with the same name in the current database:"
$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE IF EXISTS dist_unqualified;
    CREATE TABLE $join (id UInt32, value UInt32) ENGINE = Join(ANY, LEFT, id);
    GRANT SELECT ON $db.$join TO $user;
"
result -q "$create_unqualified"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'dist_unqualified'"
echo "a table with the same name in the default database of the user:"
$CLICKHOUSE_CLIENT -q "ALTER USER $user DEFAULT DATABASE $db"
result -q "$create_unqualified"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'dist_unqualified'"
echo "the grant on the table that is used:"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON \`$default_db\`.$join TO $user"
result -q "$create_unqualified"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'dist_unqualified'"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE dist_subquery;
    DROP TABLE dist_join_get;
    DROP TABLE dist_of_admin;
    DROP TABLE IF EXISTS dist_unqualified;
    DROP TABLE $join;
    DROP TABLE \`$default_db\`.$join;
    DROP USER $user;
"
