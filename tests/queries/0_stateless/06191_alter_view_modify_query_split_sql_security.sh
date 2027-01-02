#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: a Replicated database refuses an ALTER with commands of different kinds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
author="author_${CLICKHOUSE_DATABASE}"
definer="definer_${CLICKHOUSE_DATABASE}"

# The author may read `secret`, but a row policy hides every row from it. The definer's policy shows every row
# (a policy of its own, so that `throw_on_unmatched_row_policies`, which CI enables, does not refuse its reads).
${CLICKHOUSE_CLIENT} --query "
DROP USER IF EXISTS $author, $definer;
CREATE USER $author, $definer IDENTIFIED WITH no_password;

CREATE TABLE $db.secret (id UInt64, secret String) ENGINE = MergeTree ORDER BY id;
INSERT INTO $db.secret VALUES (1, 'SECRET');
CREATE TABLE $db.src (id UInt64) ENGINE = MergeTree ORDER BY id;

GRANT SELECT ON $db.src TO $definer;
GRANT SELECT ON $db.secret TO $definer;
GRANT SELECT, INSERT ON $db.src TO $author;
GRANT SELECT ON $db.secret TO $author;
CREATE ROW POLICY policy_$db ON $db.secret USING 0 TO $author;
CREATE ROW POLICY policy_definer_$db ON $db.secret USING 1 TO $definer;
GRANT CLUSTER ON *.* TO $author;

CREATE MATERIALIZED VIEW $db.mv ENGINE = MergeTree ORDER BY id
DEFINER = $definer SQL SECURITY DEFINER
AS SELECT id, ''::String AS secret FROM $db.src;
CREATE MATERIALIZED VIEW $db.mv_none ENGINE = MergeTree ORDER BY id
SQL SECURITY NONE
AS SELECT id, ''::String AS secret FROM $db.src;
GRANT ALTER VIEW MODIFY QUERY, ALTER VIEW MODIFY SQL SECURITY, ALTER DELETE, SELECT ON $db.mv TO $author;
GRANT ALTER VIEW MODIFY QUERY, ALTER VIEW MODIFY SQL SECURITY, ALTER MODIFY COMMENT, ALTER DELETE, SELECT ON $db.mv_none TO $author;
"

# Prints the error code the statement failed with, or `accepted` when it succeeded.
run() {
    local err
    err=$(${CLICKHOUSE_CLIENT} --user "$author" --query "$2" 2>&1 | grep -o -m1 -E '\([A-Z_]+\)' | tr -d '()')
    echo "$1 ${err:-accepted}"
}

# `WHERE 1` ends the query: otherwise the parser reads the `, DELETE` that follows as a table joined in it.
reads_secret="SELECT e.id AS id, j.secret AS secret FROM $db.src AS e CROSS JOIN (SELECT * FROM $db.secret) AS j WHERE 1"
# The mutation fails after the new query is stored, so the SQL security change after it is never applied.
split="MODIFY QUERY $reads_secret, DELETE WHERE nonexistent = 1, MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER"

run 'alone          ' "ALTER TABLE $db.mv MODIFY QUERY $reads_secret"
run 'split          ' "ALTER TABLE $db.mv $split"
run 'split, cluster ' "ALTER TABLE $db.mv ON CLUSTER test_shard_localhost $split"
run 'split, none    ' "ALTER TABLE $db.mv_none $split"
echo -n 'stored          '
${CLICKHOUSE_CLIENT} --query "SELECT countIf(as_select LIKE '%CROSS JOIN%') FROM system.tables WHERE database = '$db' AND name IN ('mv', 'mv_none')"
${CLICKHOUSE_CLIENT} --user "$author" --query "INSERT INTO $db.src VALUES (1)"
echo -n 'leaked          '
${CLICKHOUSE_CLIENT} --user "$author" --query "SELECT (SELECT countIf(secret != '') FROM $db.mv) + (SELECT countIf(secret != '') FROM $db.mv_none)"

# Commands of another kind in between split the statement even when none of them fails.
run 'split, no error' "ALTER TABLE $db.mv MODIFY QUERY SELECT id, ''::String AS secret FROM $db.src WHERE 1, DELETE WHERE id = 0, MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER"
# Next to each other, the two are applied together.
run 'together       ' "ALTER TABLE $db.mv MODIFY QUERY SELECT id, ''::String AS secret FROM $db.src WHERE 1, MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER"
echo -n 'applied         '
${CLICKHOUSE_CLIENT} --query "SELECT as_select LIKE '%WHERE 1%' AND position(create_table_query, '$author') > 0 FROM system.tables WHERE database = '$db' AND name = 'mv'"
# A command that changes the definition of the view in between keeps the two in one step.
run 'with comment   ' "ALTER TABLE $db.mv_none MODIFY QUERY SELECT id, ''::String AS secret FROM $db.src WHERE 1, MODIFY COMMENT 'c', MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER"
echo -n 'applied comment '
${CLICKHOUSE_CLIENT} --query "SELECT as_select LIKE '%WHERE 1%' AND position(create_table_query, '$author') > 0 AND comment = 'c' FROM system.tables WHERE database = '$db' AND name = 'mv_none'"
# A `MODIFY SQL SECURITY` before the command in between is applied first, so the new query runs as the new definer.
${CLICKHOUSE_CLIENT} --query "ALTER TABLE $db.mv MODIFY SQL SECURITY DEFINER DEFINER = $definer"
run 'security first ' "ALTER TABLE $db.mv MODIFY SQL SECURITY DEFINER DEFINER = CURRENT_USER, DELETE WHERE id = 0, MODIFY QUERY SELECT id, ''::String AS secret FROM $db.src WHERE 2"
echo -n 'applied first   '
${CLICKHOUSE_CLIENT} --query "SELECT as_select LIKE '%WHERE 2%' AND position(create_table_query, '$author') > 0 FROM system.tables WHERE database = '$db' AND name = 'mv'"

${CLICKHOUSE_CLIENT} --query "
DROP TABLE $db.mv SYNC;
DROP TABLE $db.mv_none SYNC;
DROP ROW POLICY policy_$db ON $db.secret;
DROP ROW POLICY policy_definer_$db ON $db.secret;
DROP TABLE $db.src SYNC;
DROP TABLE $db.secret SYNC;
DROP USER $author, $definer;
"
