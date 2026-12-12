#!/usr/bin/env bash

# A view with `SQL SECURITY DEFINER` that hides rows is sealed since 26.10: the query's conditions do not reach
# into it, so a query reads the whole view. With a `compatibility` before 26.10 in the settings of the definer,
# `sql_security_view_isolation` is `transparent` and the view is read as before. The invoker cannot select
# `transparent`, neither directly nor through its own `compatibility`.
# The table has 100 rows in granules of one row, so a query that reads the whole view exceeds `max_rows_to_read`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user06155_${CLICKHOUSE_DATABASE}"
definer_new="definer_new06155_${CLICKHOUSE_DATABASE}"
definer_old="definer_old06155_${CLICKHOUSE_DATABASE}"
definer_old_opaque="definer_old_opaque06155_${CLICKHOUSE_DATABASE}"
definer_transparent="definer_transparent06155_${CLICKHOUSE_DATABASE}"
db=${CLICKHOUSE_DATABASE}

${CLICKHOUSE_CLIENT} <<EOF
DROP USER IF EXISTS $user, $definer_new, $definer_old, $definer_old_opaque, $definer_transparent;
CREATE USER $user;
CREATE USER $definer_new;
CREATE USER $definer_old SETTINGS compatibility = '26.8';
CREATE USER $definer_old_opaque SETTINGS compatibility = '26.8', sql_security_view_isolation = 'opaque';
CREATE USER $definer_transparent SETTINGS sql_security_view_isolation = 'transparent';

CREATE TABLE $db.data (tenant String, id UInt32, owner String, payload String)
    ENGINE = MergeTree ORDER BY (tenant, id) SETTINGS index_granularity = 1;
INSERT INTO $db.data SELECT
    concat('t', toString(intDiv(number, 2) % 5)), intDiv(number, 10), if(intDiv(number, 10) % 2 = 0, 'alice', 'bob'), toString(number)
FROM numbers(100);
GRANT SELECT ON $db.data TO $definer_new, $definer_old, $definer_old_opaque, $definer_transparent;

CREATE VIEW $db.v_new DEFINER = $definer_new SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.v_old DEFINER = $definer_old SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.v_old_opaque DEFINER = $definer_old_opaque SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
CREATE VIEW $db.v_transparent DEFINER = $definer_transparent SQL SECURITY DEFINER AS SELECT tenant, id, payload FROM $db.data WHERE owner = 'alice';
GRANT SELECT ON $db.v_new, SELECT ON $db.v_old, SELECT ON $db.v_old_opaque, SELECT ON $db.v_transparent TO $user;
EOF

${CLICKHOUSE_CLIENT} --user "$user" <<EOF
SET max_rows_to_read = 50, read_overflow_mode = 'throw';

SELECT '--- the definer has no compatibility: the view is sealed';
SELECT count() FROM $db.v_new WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
SELECT '--- the invoker cannot unseal it, neither directly nor with its compatibility';
SELECT count() FROM $db.v_new WHERE tenant = 't1' AND id = 4 SETTINGS sql_security_view_isolation = 'transparent'; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_new WHERE tenant = 't1' AND id = 4 SETTINGS compatibility = '26.8'; -- { serverError TOO_MANY_ROWS }

SELECT '--- the definer has a compatibility before 26.10: the view is read as before';
SELECT count() FROM $db.v_old WHERE tenant = 't1' AND id = 4;
SELECT count() FROM $db.v_old WHERE tenant = 't1' AND id = 4 SETTINGS compatibility = '26.12';
SELECT '--- an explicit value of the definer wins over its compatibility';
SELECT count() FROM $db.v_old_opaque WHERE tenant = 't1' AND id = 4; -- { serverError TOO_MANY_ROWS }
SELECT count() FROM $db.v_transparent WHERE tenant = 't1' AND id = 4;

SELECT '--- the rows the view hides stay out of its result';
SELECT count() FROM $db.v_old WHERE tenant = 't1' AND id = 5;
EOF

# A user cannot be dropped while it is the definer of a view.
${CLICKHOUSE_CLIENT} --query "
    DROP VIEW $db.v_new, $db.v_old, $db.v_old_opaque, $db.v_transparent;
    DROP USER $user, $definer_new, $definer_old, $definer_old_opaque, $definer_transparent"
