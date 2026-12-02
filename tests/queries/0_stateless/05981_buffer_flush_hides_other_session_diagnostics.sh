#!/usr/bin/env bash
# A flush is billed to the quota key of the session that buffered the rows. When another session of the same user, with
# another quota key, triggers the flush and the quota of the buffering session is exceeded, it gets the neutral exception,
# not the quota usage of the other session, while the buffering session itself gets the cause.
# https://github.com/ClickHouse/ClickHouse/pull/131080#discussion_r4763948084

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_05981_${CLICKHOUSE_DATABASE}"
quota="q_05981_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiquery <<EOF
DROP USER IF EXISTS ${user};
DROP QUOTA IF EXISTS ${quota};
CREATE TABLE dst (s String) ENGINE = MergeTree ORDER BY s;
CREATE TABLE buf (s String) ENGINE = Buffer(${CLICKHOUSE_DATABASE}, dst, 1, 3600, 3600, 1000000, 1000000, 1000000000, 1000000000);
CREATE USER ${user};
GRANT INSERT, OPTIMIZE ON ${CLICKHOUSE_DATABASE}.* TO ${user};
-- The row buffered by k1 fits, but its flush, billed to k1 as well, exceeds the quota.
CREATE QUOTA ${quota} KEYED BY client_key FOR INTERVAL 1 year MAX written_bytes = 25 TO ${user};
EOF

${CLICKHOUSE_CLIENT} --user "${user}" --quota_key k1 --query "INSERT INTO buf SETTINGS async_insert = 0 VALUES ('from k1')"
# A row of k2 cannot join the batch of k1, so the batch of k1 is flushed first.
other=$(${CLICKHOUSE_CLIENT} --user "${user}" --quota_key k2 --query "INSERT INTO buf SETTINGS async_insert = 0 VALUES ('from k2')" 2>&1)
echo -n "other session refused:      "; if echo "${other}" | grep -q "QUOTA_EXCEEDED"; then echo "OK"; else echo "UNEXPECTED"; fi
echo -n "without the quota usage:    "; if echo "${other}" | grep -q "written_bytes"; then echo "UNEXPECTED"; else echo "OK"; fi
own=$(${CLICKHOUSE_CLIENT} --user "${user}" --quota_key k1 --query "OPTIMIZE TABLE buf" 2>&1)
echo -n "own session gets the cause: "; if echo "${own}" | grep -q "written_bytes"; then echo "OK"; else echo "UNEXPECTED"; fi

${CLICKHOUSE_CLIENT} --query "DROP QUOTA ${quota}"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE buf"
echo -n "delivered once:             "; ${CLICKHOUSE_CLIENT} --query "SELECT groupArray(s) FROM dst"

${CLICKHOUSE_CLIENT} --query "DROP USER ${user}"
