#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE l (id UInt64, other UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO l VALUES (1, 1), (2, 2);
    CREATE TABLE d AS l ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), l);
    DROP USER IF EXISTS ${user};
    CREATE USER ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.l TO ${user};
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.d TO ${user};
"

# The number of a shard needs no grant of its own.
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT d._shard_num AS s, count() FROM l INNER JOIN d ON l.id = d.id GROUP BY s ORDER BY s"

${CLICKHOUSE_CLIENT} -q "
    DROP USER ${user};
    DROP TABLE d;
    DROP TABLE l;
"
