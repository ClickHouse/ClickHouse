#!/usr/bin/env bash

# A rule whose template calls the parameterized view `db.pv(...)` (a compound name) must not match a call of the
# view `` `db.pv` ``(...) whose one-part name contains a dot: they have the same function name and arguments, but
# name different views.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Rule names are global; make the name unique per test database so the test is parallel-safe.
RULE="rule_compound_view_${CLICKHOUSE_DATABASE}"
# A database that does not exist, so that `` `${PREFIX}.pv` ``(...) resolves to the view with the dotted name.
PREFIX="nodb_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    CREATE VIEW \`${PREFIX}.pv\` AS SELECT {x:UInt64} AS x;
    SELECT * FROM \`${PREFIX}.pv\`(x = 1);
    CREATE RULE ${RULE} AS (SELECT * FROM ${PREFIX}.pv(x = 1)) REWRITE TO (SELECT 999 AS x);
"

# Not rewritten: the view with the dotted name is queried.
$CLICKHOUSE_CLIENT --query_rules "${RULE}" -q "SELECT * FROM \`${PREFIX}.pv\`(x = 1)"
# Rewritten: the query is the template of the rule.
$CLICKHOUSE_CLIENT --query_rules "${RULE}" -q "SELECT * FROM ${PREFIX}.pv(x = 1)"

$CLICKHOUSE_CLIENT -q "
    DROP RULE ${RULE};
    DROP VIEW \`${PREFIX}.pv\`;
"
