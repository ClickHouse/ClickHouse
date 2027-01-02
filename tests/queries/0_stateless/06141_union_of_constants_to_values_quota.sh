#!/usr/bin/env bash

# A query with no `FROM` reads only `system.one`, so it is exempt from quotas, and so is a chain of `UNION`
# of such queries. A chain that is replaced by a query from the `values` table function is exempt as well,
# and it is charged in the same cases as a chain that is not replaced: where it is a part of another query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06141_${CLICKHOUSE_DATABASE}"
quota="quota_06141_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP QUOTA IF EXISTS ${quota};
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    CREATE QUOTA ${quota} FOR INTERVAL 100 year MAX queries = 1000000 TO ${user};
"

usage() { $CLICKHOUSE_CLIENT -q "SELECT queries FROM system.quotas_usage WHERE quota_name = '${quota}'"; }
previous=$(usage)

# Prints the number of rows of the result, and whether the query was charged to the quota.
check()
{
    rows=$($CLICKHOUSE_CLIENT --user "${user}" --optimize_min_union_of_constants_chain_length "${min_length}" -q "$2" | wc -l)
    current=$(usage)
    echo -e "$1\t${rows}\t$(( current > previous ))"
    previous=${current}
}

for min_length in 0 3
do
    echo "optimize_min_union_of_constants_chain_length = ${min_length}"
    check "UNION ALL" "SELECT 1 AS x, 'a' AS s UNION ALL SELECT 2, 'b' UNION ALL SELECT 3, 'c'"
    check "UNION DISTINCT" "SELECT 1 AS x UNION DISTINCT SELECT 2 UNION DISTINCT SELECT 1"
    check "UNION of two chains" "(SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) UNION DISTINCT (SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5)"
    check "in a scalar subquery" "SELECT (SELECT 1 AS x UNION DISTINCT SELECT 1 UNION DISTINCT SELECT 1)"
    check "in FROM" "SELECT * FROM (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3)"
    check "in IN" "SELECT 1 IN (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3)"
    check "in WITH" "WITH t AS (SELECT 1 AS x UNION ALL SELECT 2 UNION ALL SELECT 3) SELECT * FROM t"
done

$CLICKHOUSE_CLIENT -q "
    DROP QUOTA ${quota};
    DROP USER ${user};
"
