#!/usr/bin/env bash
# `SAMPLE` on a `SQL SECURITY NONE` view is refused also when the view would be pushed down to its `Distributed` table,
# which happens when the profile that reads a `NONE` view has `sql_security_view_isolation = 'transparent'`.
# `clickhouse-local` applies its command-line settings to that profile and has no clusters by default.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLUSTER_CONFIG="${CLICKHOUSE_TMP}/06193_cluster.xml"
cat > "${CLUSTER_CONFIG}" <<'EOF'
<clickhouse>
    <remote_servers>
        <test_06193>
            <shard>
                <replica>
                    <host>127.0.0.1</host>
                    <port>9000</port>
                </replica>
            </shard>
        </test_06193>
    </remote_servers>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file="${CLUSTER_CONFIG}" --sql_security_view_isolation=transparent --prefer_localhost_replica=0 --query "
CREATE TABLE t (id UInt64) ENGINE = MergeTree ORDER BY intHash32(id) SAMPLE BY intHash32(id);
CREATE TABLE d AS t ENGINE = Distributed(test_06193, currentDatabase(), t);
CREATE VIEW v SQL SECURITY NONE AS SELECT id FROM d;
SELECT 'pushed down', count() = 0 FROM (EXPLAIN SELECT id FROM v) WHERE explain ILIKE '%Convert VIEW subquery result%';
EXPLAIN SELECT id FROM v SAMPLE 1/2;
" 2>&1 | grep -o -E 'pushed down.*|SAMPLING_NOT_SUPPORTED' | head -2

rm -f "${CLUSTER_CONFIG}"
