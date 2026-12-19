#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the interserver `<secret>` requires SSL, which the fast test build does not have.
# Tag no-replicated-database: users and row policies are not a part of the replicated database.

# A `Buffer` flush runs a materialized view without `SQL SECURITY` as the user who inserted the rows.
# So the row policy of that user applies on both shards of a `Distributed` table the view reads.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
policy="p_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} <<EOF
CREATE TABLE secrets (k UInt8, s String) ENGINE = MergeTree ORDER BY k;
INSERT INTO secrets VALUES (1, 'visible'), (2, 'hidden');

-- Shard 1 (127.0.0.1) is read in-process, shard 2 (127.0.0.2) over the interserver secret.
CREATE TABLE dist AS secrets ENGINE = Distributed(test_cluster_interserver_secret, currentDatabase(), secrets);

CREATE TABLE src (k UInt8) ENGINE = MergeTree ORDER BY k;
CREATE TABLE dst (s String) ENGINE = MergeTree ORDER BY s;
-- A read shipped to a shard as a serialized query plan does not apply the row policy there:
-- https://github.com/ClickHouse/ClickHouse/issues/112891
CREATE MATERIALIZED VIEW mv TO dst AS SELECT d.s AS s FROM src INNER JOIN dist AS d USING k SETTINGS serialize_query_plan = 0;
CREATE TABLE buf AS src ENGINE = Buffer(currentDatabase(), src, 1, 100, 100, 1000000, 1000000, 100000000, 100000000);

CREATE USER ${user};
GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
CREATE ROW POLICY ${policy} ON secrets USING k = 1 TO ${user};
EOF

${CLICKHOUSE_CLIENT} --user "${user}" --query "INSERT INTO buf VALUES (1), (2)"
${CLICKHOUSE_CLIENT} --query "OPTIMIZE TABLE buf"
${CLICKHOUSE_CLIENT} --query "SELECT s, count() FROM dst GROUP BY s ORDER BY s"

${CLICKHOUSE_CLIENT} --query "DROP ROW POLICY ${policy} ON secrets; DROP USER ${user}"
