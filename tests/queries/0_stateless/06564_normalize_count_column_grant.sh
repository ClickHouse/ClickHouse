#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `count(column)` normalized to `count()` must still require `SELECT` on the counted column:
# `count()` alone passes with a grant on any column of the table.

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
DROP USER IF EXISTS ${user};
DROP TABLE IF EXISTS count_privilege;
CREATE TABLE count_privilege (public UInt64, secret UInt64) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO count_privilege VALUES (1, 42);
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SELECT(public) ON ${CLICKHOUSE_DATABASE}.count_privilege TO ${user};
"

for normalize in 0 1; do
    ${CLICKHOUSE_CLIENT} --user "${user}" --optimize_normalize_count_variants "${normalize}" \
        --query "SELECT count(secret) FROM ${CLICKHOUSE_DATABASE}.count_privilege" 2>&1 | grep -o -m1 "ACCESS_DENIED" || echo "allowed"
    ${CLICKHOUSE_CLIENT} --user "${user}" --optimize_normalize_count_variants "${normalize}" \
        --query "SELECT count(public) FROM ${CLICKHOUSE_DATABASE}.count_privilege"
done

${CLICKHOUSE_CLIENT} --query "
DROP USER ${user};
DROP TABLE count_privilege;
"
