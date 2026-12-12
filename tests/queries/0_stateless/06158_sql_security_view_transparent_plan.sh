#!/usr/bin/env bash

# A sealed `SQL SECURITY DEFINER` view is the opaque `ReadFromSealedView` step in the plan of the query that reads it,
# and `EXPLAIN` hides what is under it. With `sql_security_view_isolation = 'transparent'` in the settings of the
# definer, which a `compatibility` before 26.10 selects, there is no such step: the plan of the view is a part of the
# plan of the query, as before 26.10, so `ORDER BY ... LIMIT` and the other optimizations reach into it.
# The results are the same either way. The plans are not dumped into the reference: only the kind of the read is.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="user06158_${db}"
definer="definer06158_${db}"
definer_old="definer_old06158_${db}"

${CLICKHOUSE_CLIENT} <<EOSQL
DROP USER IF EXISTS $user, $definer, $definer_old;
CREATE USER $user;
CREATE USER $definer;
CREATE USER $definer_old SETTINGS compatibility = '26.8';

CREATE TABLE $db.data (tenant String, id UInt32, owner String, payload String)
    ENGINE = MergeTree ORDER BY (tenant, id) SETTINGS index_granularity = 1;
INSERT INTO $db.data SELECT
    concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10), if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
GRANT SELECT ON $db.data TO $definer, $definer_old;

CREATE VIEW $db.v DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.v_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
GRANT SELECT ON $db.v, SELECT ON $db.v_old TO $user;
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

for view in v v_old
do
    echo "--- $view"
    read_kind "SELECT count() FROM $db.$view WHERE tenant = 't1' AND id = 4"
    read_kind "SELECT tenant, id, payload FROM $db.$view ORDER BY tenant, id LIMIT 3"
    read_kind "SELECT tenant, count() FROM $db.$view GROUP BY tenant"
    read_kind "SELECT l.payload FROM $db.$view AS l INNER JOIN $db.$view AS r ON l.payload = r.payload WHERE l.id = 4"

    ${CLICKHOUSE_CLIENT} --user "$user" <<EOSQL
SELECT count() FROM $db.$view WHERE tenant = 't1' AND id = 4;
SELECT tenant, id, payload FROM $db.$view ORDER BY tenant, id, payload LIMIT 3;
SELECT tenant, id, payload FROM $db.$view ORDER BY tenant DESC, id DESC, payload DESC LIMIT 3;
SELECT tenant, id, payload FROM $db.$view WHERE id > 0 ORDER BY tenant, id, payload LIMIT 1 BY tenant LIMIT 2;
SELECT tenant, count(), sum(id) FROM $db.$view GROUP BY tenant ORDER BY tenant;
SELECT count() FROM $db.$view AS l INNER JOIN $db.$view AS r ON l.payload = r.payload WHERE l.id = 4;
SELECT count() FROM $db.$view WHERE payload IN (SELECT payload FROM $db.$view WHERE id = 2);
EOSQL
done

# A user cannot be dropped while it is the definer of a view.
${CLICKHOUSE_CLIENT} <<EOSQL
DROP VIEW $db.v, $db.v_old;
DROP USER $user, $definer, $definer_old;
EOSQL
