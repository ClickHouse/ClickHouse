#!/usr/bin/env bash
# A Buffer flush writes as the user who inserted the rows, with the settings of the buffer profile: of the profile of
# the user it takes only the settings the access check reads.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db=${CLICKHOUSE_DATABASE}
user="u_06071_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
CREATE USER ${user} SETTINGS max_partitions_per_insert_block = 1;
GRANT INSERT, OPTIMIZE ON ${db}.* TO ${user};
CREATE TABLE ${db}.dst (p UInt8) ENGINE = MergeTree PARTITION BY p ORDER BY p;
CREATE TABLE ${db}.buf (p UInt8) ENGINE = Buffer(${db}, dst, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
EOF

# Each insert has one partition, and the flushed block has two, more than the profile of the user allows.
${CLICKHOUSE_CLIENT} --user "${user}" --query "INSERT INTO ${db}.buf SETTINGS async_insert = 0 VALUES (1)"
${CLICKHOUSE_CLIENT} --user "${user}" --query "INSERT INTO ${db}.buf SETTINGS async_insert = 0 VALUES (2)"
${CLICKHOUSE_CLIENT} --user "${user}" --query "OPTIMIZE TABLE ${db}.buf"
echo -n "flushed:         "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(p) FROM (SELECT p FROM ${db}.dst ORDER BY p)"

# `readonly` is read by the access check, so a user made read-only after inserting is denied the flush.
${CLICKHOUSE_CLIENT} --user "${user}" --query "INSERT INTO ${db}.buf SETTINGS async_insert = 0 VALUES (3)"
${CLICKHOUSE_CLIENT} --query "ALTER USER ${user} SETTINGS readonly = 1"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE ${db}.buf" 2>/dev/null
echo -n "not written:     "; ${CLICKHOUSE_CLIENT} --query "SELECT countIf(p = 3) FROM ${db}.dst"
# `total_rows` of a buffer counts the rows of its destination too.
echo -n "dropped:         "
${CLICKHOUSE_CLIENT} --query "
    SELECT (SELECT total_rows FROM system.tables WHERE database = '${db}' AND name = 'buf') - (SELECT count() FROM ${db}.dst)"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
