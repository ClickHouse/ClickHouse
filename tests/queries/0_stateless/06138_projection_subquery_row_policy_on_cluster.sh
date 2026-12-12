#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# no-replicated-database: ON CLUSTER is not allowed for a Replicated database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The hosts of an `ON CLUSTER` query analyze a projection without the submitting user, against their own metadata,
# so a user with a filtering row policy cannot define one there unless the hosts run as that user.

U="u_${CLICKHOUSE_DATABASE}"
P="p_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -m -q "
    DROP USER IF EXISTS $U;
    CREATE TABLE src (secret String, visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO src VALUES ('HIDDEN_ROW', 0), ('VISIBLE_ROW', 1);
    CREATE TABLE free (secret String, visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO free VALUES ('FREE_ROW', 0);
    CREATE TABLE src_ids (visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO src_ids VALUES (0), (1);
    CREATE TABLE free_ids (visible UInt8) ENGINE = MergeTree ORDER BY visible;
    INSERT INTO free_ids VALUES (0), (1);
    CREATE TABLE t_alter (y UInt64) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE t_ret (y UInt64, a UInt8 ALIAS toUInt8(y % 2), PROJECTION pr (SELECT y, a ORDER BY y)) ENGINE = MergeTree ORDER BY y;
    CREATE USER $U;
    GRANT SELECT, INSERT, ALTER, CREATE TABLE, SHOW ON ${DB}.* TO $U;
    GRANT TABLE ENGINE ON MergeTree TO $U;
    GRANT CLUSTER ON *.* TO $U;
    CREATE ROW POLICY $P ON ${DB}.src FOR SELECT USING visible = 1 TO $U;
    CREATE ROW POLICY $P ON ${DB}.src_ids FOR SELECT USING visible = 1 TO $U;
"

function on_cluster()
{
    $CLICKHOUSE_CLIENT --user "$U" --distributed_ddl_output_mode none -q "$1" 2>&1 | grep -o -m1 "${2:-distributed_ddl_use_initial_user_and_roles}"
}

echo '1. ALTER ADD PROJECTION over a table with a policy'
on_cluster "ALTER TABLE t_alter ON CLUSTER test_shard_localhost ADD PROJECTION p1 (SELECT y ORDER BY concat((SELECT secret FROM src ORDER BY visible LIMIT 1), toString(y)))"

echo '2. ALTER ADD PROJECTION over a table without a policy'
on_cluster "ALTER TABLE t_alter ON CLUSTER test_shard_localhost ADD PROJECTION p2 (SELECT y ORDER BY concat((SELECT secret FROM free ORDER BY visible LIMIT 1), toString(y)))"

echo '3. ALTER ADD PROJECTION that reads no table'
on_cluster "ALTER TABLE t_alter ON CLUSTER test_shard_localhost ADD PROJECTION p_plain (SELECT y ORDER BY y)"

echo '4. an ALIAS change that makes an existing projection read a table'
on_cluster "ALTER TABLE t_ret ON CLUSTER test_shard_localhost MODIFY COLUMN a UInt8 ALIAS toUInt8(y) IN src_ids"

echo '5. an ALIAS change of a table with a projection'
on_cluster "ALTER TABLE t_ret ON CLUSTER test_shard_localhost MODIFY COLUMN a UInt8 ALIAS toUInt8(y % 3)"

echo '6. an ALIAS that reads no table, of a table without projections, is accepted'
on_cluster "ALTER TABLE t_alter ON CLUSTER test_shard_localhost ADD COLUMN b UInt64 ALIAS y + 1"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 't_alter' AND name = 'b'"

echo '7. CREATE with a projection over a table with a policy'
on_cluster "CREATE TABLE ${DB}.t_oc ON CLUSTER test_shard_localhost (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM src ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y" ACCESS_DENIED

echo '8. CREATE with a projection over a table without a policy'
on_cluster "CREATE TABLE ${DB}.t_oc_free ON CLUSTER test_shard_localhost (y UInt64, PROJECTION p (SELECT y ORDER BY concat((SELECT secret FROM free ORDER BY visible LIMIT 1), toString(y)))) ENGINE = MergeTree ORDER BY y"

echo '9. CREATE with a projection over an ALIAS that reads a table'
on_cluster "CREATE TABLE ${DB}.t_oc_alias ON CLUSTER test_shard_localhost (y UInt64, a UInt8 ALIAS toUInt8(y) IN free_ids, PROJECTION p (SELECT y, a ORDER BY y)) ENGINE = MergeTree ORDER BY y"

echo '10. CREATE with a projection that reads no table is accepted'
on_cluster "CREATE TABLE ${DB}.t_oc_plain ON CLUSTER test_shard_localhost (y UInt64, PROJECTION p (SELECT y ORDER BY y)) ENGINE = MergeTree ORDER BY y"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 't_oc_plain'"

echo '11. CREATE with a projection whose subquery reads no table is accepted'
on_cluster "CREATE TABLE ${DB}.t_oc_const ON CLUSTER test_shard_localhost (y UInt64, PROJECTION p (SELECT y ORDER BY y + (SELECT 1))) ENGINE = MergeTree ORDER BY y"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.projections WHERE database = currentDatabase() AND table = 't_oc_const'"

$CLICKHOUSE_CLIENT -m -q "
    DROP ROW POLICY $P ON ${DB}.src, ${DB}.src_ids;
    DROP USER $U;
"
