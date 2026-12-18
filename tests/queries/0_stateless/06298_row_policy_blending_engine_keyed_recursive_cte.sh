#!/usr/bin/env bash
# the blending engine check must not take the accumulated state of a keyed recursive cte in a view for a table

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER_POLICY="u_policy_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --enable_keyed_recursive_cte 1 -m -q "
DROP USER IF EXISTS $USER_POLICY;
CREATE VIEW v AS WITH RECURSIVE seq USING KEY (k) AS
    (SELECT toUInt64(1) AS k UNION ALL SELECT k + 1 FROM seq WHERE k < 3 AND k + 1 NOT IN (SELECT k FROM seq_settled))
SELECT k FROM seq;
CREATE USER $USER_POLICY;
GRANT CREATE ROW POLICY, SHOW TABLES ON ${CLICKHOUSE_DATABASE}.v TO $USER_POLICY;
"

echo "policy on a view of a keyed recursive cte, by a user who can see only the view"
$CLICKHOUSE_CLIENT --user "$USER_POLICY" -q "CREATE ROW POLICY p ON v USING k > 0 TO ALL" 2>&1 && echo "ok"
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY p ON v"

$CLICKHOUSE_CLIENT -q "CREATE TABLE seq_settled (k UInt64) ENGINE = SummingMergeTree ORDER BY k"
echo "policy on a view of a keyed recursive cte, with a blending table named as its accumulated state"
$CLICKHOUSE_CLIENT -q "CREATE ROW POLICY p ON v USING k > 0 TO ALL" 2>&1 && echo "ok"
$CLICKHOUSE_CLIENT -q "DROP ROW POLICY p ON v"
$CLICKHOUSE_CLIENT --enable_keyed_recursive_cte 1 -q "SELECT * FROM v ORDER BY k"

$CLICKHOUSE_CLIENT -q "DROP USER $USER_POLICY"
