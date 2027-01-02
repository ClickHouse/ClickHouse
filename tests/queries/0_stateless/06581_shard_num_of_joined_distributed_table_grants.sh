#!/usr/bin/env bash
# Tags: shard

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
user_without_grant="user_without_grant_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE l (id UInt64, other UInt64) ENGINE = MergeTree ORDER BY id;
    INSERT INTO l VALUES (1, 1), (2, 2);
    CREATE TABLE d AS l ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), l);
    CREATE TABLE p (id UInt64, _shard_num UInt32) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE dp AS p ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), p);
    DROP USER IF EXISTS ${user}, ${user_without_grant};
    CREATE USER ${user}, ${user_without_grant};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.l TO ${user}, ${user_without_grant};
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.d TO ${user};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.p TO ${user};
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.dp TO ${user};
"

# The number of a shard needs no grant of its own.
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT d._shard_num AS s, count() FROM l INNER JOIN d ON l.id = d.id GROUP BY s ORDER BY s"
# The table still needs a grant on one of its columns.
${CLICKHOUSE_CLIENT} --user "${user_without_grant}" -q "SELECT d._shard_num FROM l CROSS JOIN d" 2>&1 | grep -o -m1 ACCESS_DENIED
# A real column of that name needs its own grant.
${CLICKHOUSE_CLIENT} --user "${user}" -q "SELECT dp._shard_num FROM l INNER JOIN dp ON l.id = dp.id" 2>&1 | grep -o -m1 ACCESS_DENIED

${CLICKHOUSE_CLIENT} -q "
    DROP USER ${user}, ${user_without_grant};
    DROP TABLE dp;
    DROP TABLE p;
    DROP TABLE d;
    DROP TABLE l;
"
