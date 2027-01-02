#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The name of an implicitly created skip index contains the name of its source column,
# so `system.parts.secondary_indices_materialized` hides it from users without `SHOW COLUMNS`.

user="user_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${user};
CREATE TABLE ${CLICKHOUSE_DATABASE}.confidential (private_column UInt64, s String, INDEX explicit_idx s TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1;
INSERT INTO ${CLICKHOUSE_DATABASE}.confidential SETTINGS materialize_skip_indexes_on_insert = 1 VALUES (42, 'a');
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.confidential TO ${user};
GRANT SELECT ON system.parts TO ${user};
"

query="SELECT arraySort(secondary_indices_materialized) FROM system.parts WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 'confidential' AND active"

echo "admin"
${CLICKHOUSE_CLIENT} -q "${query}"
echo "SHOW TABLES only"
${CLICKHOUSE_CLIENT} --user "${user}" -q "${query}"

${CLICKHOUSE_CLIENT} -q "GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.confidential TO ${user}"
echo "SHOW COLUMNS"
${CLICKHOUSE_CLIENT} --user "${user}" -q "${query}"

${CLICKHOUSE_CLIENT} -q "DROP USER ${user}"
