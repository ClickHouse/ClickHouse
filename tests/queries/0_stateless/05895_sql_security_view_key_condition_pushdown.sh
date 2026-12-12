#!/usr/bin/env bash

# With `sql_security_view_isolation = 'key_lookup'` in the settings of the definer, a sealed view applies
# the conditions `key_column = constant` and `key_column IN (constants)` of the query inside its own plan.
# The table has 100 rows in granules of one row, so a query that reads the whole view exceeds `max_rows_to_read`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user05895_${CLICKHOUSE_DATABASE}"
definer="definer05895_${CLICKHOUSE_DATABASE}"
definer_off="definer_off05895_${CLICKHOUSE_DATABASE}"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user, $definer, $definer_off;
CREATE USER $user;
CREATE USER $definer SETTINGS sql_security_view_isolation = 'key_lookup';
CREATE USER $definer_off;

-- Every (region, tenant, id) has one row, and the rows with an even id belong to alice.
CREATE TABLE $db.data (region String, tenant String, id UInt32, owner String, payload String)
    ENGINE = MergeTree PARTITION BY region ORDER BY (tenant, id) SETTINGS index_granularity = 1;
INSERT INTO $db.data SELECT
    ['eu', 'us'][number % 2 + 1], concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10),
    if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
GRANT SELECT ON $db.data TO $definer, $definer_off;

CREATE VIEW $db.v DEFINER = $definer SQL SECURITY DEFINER AS SELECT region, tenant, id, owner, payload FROM $db.data;
CREATE VIEW $db.v_off DEFINER = $definer_off SQL SECURITY DEFINER AS SELECT region, tenant, id, owner, payload FROM $db.data;
-- The column \`region\` of this view is a copy of \`owner\`, which is not a key column.
CREATE VIEW $db.v_alias DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant AS customer, owner AS region, id, owner FROM $db.data;
CREATE VIEW $db.v_tenant DEFINER = $definer SQL SECURITY DEFINER AS SELECT region, tenant, id, owner, payload FROM $db.data;
CREATE VIEW $db.v_where DEFINER = $definer SQL SECURITY DEFINER AS SELECT region, tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.v_aggregate DEFINER = $definer SQL SECURITY DEFINER AS SELECT tenant, count() AS c FROM $db.data WHERE owner = 'alice' GROUP BY tenant;

CREATE ROW POLICY policy05895 ON $db.v, $db.v_off, $db.v_alias USING owner = 'alice' TO $user;
CREATE ROW POLICY tenant_policy05895 ON $db.v_tenant USING tenant = 't1' TO $user;
GRANT SELECT ON $db.v, SELECT ON $db.v_off, SELECT ON $db.v_alias, SELECT ON $db.v_tenant,
    SELECT ON $db.v_where, SELECT ON $db.v_aggregate TO $user;
EOF

${CLICKHOUSE_CLIENT} --user "$user" <<EOF
SET max_rows_to_read = 50, read_overflow_mode = 'throw';

SELECT '--- without the setting of the definer, the view is read in full';
SELECT count() FROM $db.v_off WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_off WHERE tenant = 't1' AND id = 4 SETTINGS sql_security_view_isolation = 'key_lookup'; -- { serverError TOO_MANY_ROWS }

SELECT '--- key conditions are applied inside the view';
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 4;
SELECT count() FROM $db.v WHERE 't1' = tenant AND id = 4 SETTINGS sql_security_view_isolation = 'opaque';
SELECT count() FROM $db.v WHERE region = 'eu' AND tenant IN ('t1', 't2') AND id = 4;
SELECT count() FROM $db.v WHERE tenant = 't1' AND payload LIKE '%2';
SELECT count() FROM $db.v_alias WHERE customer = 't1' AND id = 4;
SELECT count() FROM $db.v_where WHERE tenant = 't1' AND id = 4;
SELECT '--- and so are the key conditions of the row policy';
SELECT count() FROM $db.v_tenant;

SELECT '--- other conditions are not';
SELECT count() FROM $db.v WHERE id > 3 AND id < 5; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v WHERE payload = '42'; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v WHERE toString(id) = '4'; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v WHERE tenant = 't1' OR id = 4; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v WHERE id IN (SELECT 4); -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_alias WHERE region = 'alice'; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_aggregate WHERE tenant = 't1'; -- { serverError TOO_MANY_ROWS }

SELECT '--- the rows the view hides stay hidden';
SELECT count() FROM $db.v WHERE tenant = 't1' AND id = 5;
SELECT count() FROM $db.v WHERE tenant = 't1' AND throwIf(owner != 'alice', 'LEAKED') = 0;
EOF

${CLICKHOUSE_CLIENT} --query "
    DROP ROW POLICY policy05895 ON $db.v, $db.v_off, $db.v_alias;
    DROP ROW POLICY tenant_policy05895 ON $db.v_tenant;
    DROP VIEW $db.v; DROP VIEW $db.v_off; DROP VIEW $db.v_alias; DROP VIEW $db.v_tenant; DROP VIEW $db.v_where; DROP VIEW $db.v_aggregate;
    DROP USER $user, $definer, $definer_off"
