#!/usr/bin/env bash

# A `SQL SECURITY DEFINER` view over a `Distributed` table, with `sql_security_view_isolation = 'transparent'` in the
# settings of its definer (which a `compatibility` before 26.10 selects), is not sealed, as before 26.10.
# The `Distributed` table must still be read as the definer: `optimize_trivial_view_pushdown_to_distributed` pushes the
# whole query that reads a trivial view to the shards as the user who runs it, and that user has no access to the table.
# The cluster `test_cluster_two_shards` has two shards on this server, so every row of the table is read twice.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user06159_${db}"
definer="definer06159_${db}"
definer_old="definer_old06159_${db}"

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS $user, $definer, $definer_old;
CREATE USER $user;
CREATE USER $definer;
CREATE USER $definer_old SETTINGS compatibility = '26.8';

CREATE TABLE $db.data (tenant String, id UInt32, owner String, payload String) ENGINE = MergeTree ORDER BY (tenant, id);
INSERT INTO $db.data SELECT
    concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10), if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
CREATE TABLE $db.dist AS $db.data ENGINE = Distributed(test_shard_localhost, $db, data);
CREATE TABLE $db.dist_two_shards AS $db.data ENGINE = Distributed(test_cluster_two_shards, $db, data);
GRANT SELECT ON $db.data, SELECT ON $db.dist, SELECT ON $db.dist_two_shards TO $definer, $definer_old;

CREATE VIEW $db.v DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.dist WHERE owner = 'alice';
CREATE VIEW $db.v_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.dist WHERE owner = 'alice';
CREATE VIEW $db.v_two_shards DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.dist_two_shards WHERE owner = 'alice';
CREATE VIEW $db.v_two_shards_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.dist_two_shards WHERE owner = 'alice';
GRANT SELECT ON $db.v, SELECT ON $db.v_old, SELECT ON $db.v_two_shards, SELECT ON $db.v_two_shards_old TO $user;
EOSQL

# Prints how the plan of the query reads the view.
read_kind()
{
    local plan
    plan=$(${CLICKHOUSE_CLIENT} --user "$user" --query "EXPLAIN $1" 2>&1)
    if grep -q 'Exception' <<< "$plan"
    then
        echo "$plan"
    elif grep -q 'ReadFromSealedView' <<< "$plan"
    then
        echo 'sealed'
    else
        echo 'transparent'
    fi
}

echo '--- the user cannot read the tables'
${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SELECT count() FROM $db.dist; -- { serverError ACCESS_DENIED }
SELECT count() FROM $db.data; -- { serverError ACCESS_DENIED }
EOSQL

for view in v v_old v_two_shards v_two_shards_old
do
    for prefer_localhost_replica in 0 1
    do
        echo "--- $view, prefer_localhost_replica = $prefer_localhost_replica"
        read_kind "SELECT count() FROM $db.$view WHERE tenant = 't1' AND id = 4"
        ${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SET optimize_trivial_view_pushdown_to_distributed = 1, prefer_localhost_replica = $prefer_localhost_replica;
SELECT count() FROM $db.$view WHERE tenant = 't1' AND id = 4;
SELECT tenant, count(), sum(id) FROM $db.$view GROUP BY tenant ORDER BY tenant;
SELECT DISTINCT tenant, id, payload FROM $db.$view ORDER BY tenant DESC, id DESC, payload DESC LIMIT 3;
EOSQL
    done
done

# A user cannot be dropped while it is the definer of a view.
${CLICKHOUSE_CLIENT} <<EOSQL
DROP VIEW $db.v, $db.v_old, $db.v_two_shards, $db.v_two_shards_old;
DROP USER $user, $definer, $definer_old;
EOSQL
