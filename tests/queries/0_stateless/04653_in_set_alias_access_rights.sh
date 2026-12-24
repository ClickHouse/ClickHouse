#!/usr/bin/env bash
# Tags: shard, no-replicated-database

# Consuming a set-backed table through an `Alias` on the right of IN replaces reading the alias and
# the `StorageAlias::read` it would delegate to, so it requires SELECT on both the alias and the
# target, exactly like an ordinary alias on the right of IN does, and refuses a row policy on either.
# The analyzer, the serialized-plan reconstruction and the mutation check all resolve the alias.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
policy="policy_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m --query "
    DROP USER IF EXISTS ${user};
    DROP TABLE IF EXISTS t_set;
    DROP TABLE IF EXISTS t_set_alias;
    DROP TABLE IF EXISTS t_src;
    DROP TABLE IF EXISTS t_arr_mt_alias;
    DROP TABLE IF EXISTS t_arr_mt;
    DROP TABLE IF EXISTS t_arr_set_alias;
    DROP TABLE IF EXISTS t_arr_set;

    CREATE TABLE t_set (a UInt8, b UInt8) ENGINE = Set;
    INSERT INTO t_set VALUES (1, 2);
    CREATE TABLE t_set_alias ENGINE = Alias('t_set');

    CREATE TABLE t_src (a UInt8, b UInt8) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO t_src VALUES (1, 2), (9, 9);

    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_src TO ${user};
    -- The serialized-plan case reads through a cluster, so it needs REMOTE as well. Granting it up
    -- front keeps every ACCESS_DENIED below attributable to the set-backed table alone.
    GRANT REMOTE ON *.* TO ${user};
"

run_all_paths()
{
    echo "  IN"
    ${CLICKHOUSE_CLIENT} --user="${user}" --query "SELECT (1, 2) IN t_set_alias" 2>&1 \
        | grep -oE "ACCESS_DENIED|^[01]$" | uniq
    # The plan is serialized to the shards, so the set is rebuilt from its table name there. Both
    # ends check, and the initiator checks first, so this asserts the outcome rather than which end
    # produced it: a single-node test cannot give the two ends different grants.
    echo "  serialized plan"
    ${CLICKHOUSE_CLIENT} --user="${user}" --query \
        "SELECT count() FROM cluster('test_cluster_two_shards', currentDatabase(), t_src)
         WHERE (a, b) IN t_set_alias
         SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0" 2>&1 \
        | grep -oE "ACCESS_DENIED|^[0-9]+$" | uniq
    # Here the initiator is the default user and the receiving side runs as the user, so only the
    # receiving side can refuse.
    echo "  serialized plan, checked by the receiving side"
    ${CLICKHOUSE_CLIENT} --query \
        "SELECT count() FROM remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', currentDatabase(), t_src, '${user}', '')
         WHERE (a, b) IN t_set_alias
         SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0" 2>&1 \
        | grep -oE "ACCESS_DENIED|^[0-9]+$" | uniq
}

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias TO ${user}"
echo "Alias granted, target not granted"
run_all_paths

${CLICKHOUSE_CLIENT} -m --query "
    REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias FROM ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_set TO ${user};
"
echo "Target granted, alias not granted"
run_all_paths

${CLICKHOUSE_CLIENT} --query "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias TO ${user}"
echo "Both granted"
run_all_paths

# The whole set is consumed, so a column-level grant covering every column of the target is enough,
# and one that misses a column is not. An ordinary alias on the right of IN behaves the same way.
${CLICKHOUSE_CLIENT} -m --query "
    REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t_set FROM ${user};
    GRANT SELECT(a) ON ${CLICKHOUSE_DATABASE}.t_set TO ${user};
"
echo "Target granted on some columns"
run_all_paths

${CLICKHOUSE_CLIENT} --query "GRANT SELECT(b) ON ${CLICKHOUSE_DATABASE}.t_set TO ${user}"
echo "Target granted on all columns"
run_all_paths

# The alias accepts a column-level grant covering every column as well.
${CLICKHOUSE_CLIENT} -m --query "
    REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias FROM ${user};
    GRANT SELECT(a, b) ON ${CLICKHOUSE_DATABASE}.t_set_alias TO ${user};
"
echo "Alias granted on all columns"
run_all_paths

${CLICKHOUSE_CLIENT} -m --query "
    REVOKE SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias FROM ${user};
    GRANT SELECT(a) ON ${CLICKHOUSE_DATABASE}.t_set_alias TO ${user};
"
echo "Alias granted on some columns"
run_all_paths

# The set cannot be filtered, so a row policy on the alias or on the target refuses it, like it
# refuses the direct `Set` table. The hosts of an `ON CLUSTER` mutation run it without the user, so
# the initiator checks it before the entry is enqueued.
run_mutation()
{
    echo "  mutation"
    ${CLICKHOUSE_CLIENT} --user="${user}" --query \
        "ALTER TABLE t_src DELETE WHERE (a, b) IN t_set_alias SETTINGS mutations_sync = 2" 2>&1 \
        | grep -oE "ACCESS_DENIED" | uniq
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM t_src"
}

run_mutation_on_cluster()
{
    echo "  mutation on cluster"
    ${CLICKHOUSE_CLIENT} --user="${user}" --query \
        "ALTER TABLE ${CLICKHOUSE_DATABASE}.t_src ON CLUSTER test_shard_localhost
         DELETE WHERE (a, b) IN ${CLICKHOUSE_DATABASE}.t_set_alias SETTINGS mutations_sync = 2" 2>&1 \
        | grep -oE "ACCESS_DENIED" | uniq
    ${CLICKHOUSE_CLIENT} --query "SELECT count() FROM t_src"
}

${CLICKHOUSE_CLIENT} -m --query "
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_set_alias TO ${user};
    GRANT ALTER DELETE ON ${CLICKHOUSE_DATABASE}.t_src TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
    CREATE ROW POLICY ${policy} ON ${CLICKHOUSE_DATABASE}.t_set_alias FOR SELECT USING a = 1 TO ${user};
"
echo "Row policy on the alias"
run_all_paths
run_mutation
run_mutation_on_cluster

${CLICKHOUSE_CLIENT} -m --query "
    DROP ROW POLICY ${policy} ON ${CLICKHOUSE_DATABASE}.t_set_alias;
    CREATE ROW POLICY ${policy} ON ${CLICKHOUSE_DATABASE}.t_set FOR SELECT USING a = 1 TO ${user};
"
echo "Row policy on the target"
run_all_paths
run_mutation
run_mutation_on_cluster

${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY ${policy} ON ${CLICKHOUSE_DATABASE}.t_set"
echo "No row policy"
run_mutation

# Whether the target of an alias is a `Set` table changes the query tree, so an alias whose target the
# user may not see is refused before the target is looked up, whatever its engine, as a read through it is.
${CLICKHOUSE_CLIENT} -m --query "
    CREATE TABLE t_arr_set (arr Array(UInt8)) ENGINE = Set;
    CREATE TABLE t_arr_set_alias ENGINE = Alias('t_arr_set');
    CREATE TABLE t_arr_mt (arr Array(UInt8)) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE t_arr_mt_alias ENGINE = Alias('t_arr_mt');
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_arr_set_alias TO ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_arr_mt_alias TO ${user};
"
echo "Alias to an array table granted, target not granted"
for alias in t_arr_set_alias t_arr_mt_alias; do
    echo "  EXPLAIN QUERY TREE through ${alias}"
    ${CLICKHOUSE_CLIENT} --user="${user}" --query "EXPLAIN QUERY TREE SELECT 2 IN ${alias}" 2>&1 \
        | grep -oE "ACCESS_DENIED" | uniq
done

${CLICKHOUSE_CLIENT} -m --query "
    DROP TABLE t_arr_mt_alias;
    DROP TABLE t_arr_mt;
    DROP TABLE t_arr_set_alias;
    DROP TABLE t_arr_set;
    DROP TABLE t_src;
    DROP TABLE t_set_alias;
    DROP TABLE t_set;
    DROP USER ${user};
"
