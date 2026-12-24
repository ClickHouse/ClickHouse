#!/usr/bin/env bash
# Tags: zookeeper

# `ATTACH PARTITION FROM` deduplicates by the source table identity. Tables without a UUID (in an
# `Ordinary` database) are identified by their names, which must not collide when they contain dots:
# the table `a.b` in the database `D` and the table `b` in the database `D.a` are different tables.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB1="${CLICKHOUSE_DATABASE}_dot"
DB2="${CLICKHOUSE_DATABASE}_dot.a"

$CLICKHOUSE_CLIENT --allow_deprecated_database_ordinary 1 --send_logs_level fatal -m -q "
    DROP DATABASE IF EXISTS \`$DB1\`;
    DROP DATABASE IF EXISTS \`$DB2\`;
    CREATE DATABASE \`$DB1\` ENGINE = Ordinary;
    CREATE DATABASE \`$DB2\` ENGINE = Ordinary;

    CREATE TABLE \`$DB1\`.\`a.b\` (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
    CREATE TABLE \`$DB2\`.b (k Int32, v Int32) ENGINE = MergeTree PARTITION BY k ORDER BY v;
    CREATE TABLE dst (k Int32, v Int32)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/dst', 'r1')
    PARTITION BY k ORDER BY v;

    -- Identical data in both source tables, so the parts have identical checksums.
    INSERT INTO \`$DB1\`.\`a.b\` VALUES (0, 1), (0, 2), (0, 3);
    INSERT INTO \`$DB2\`.b VALUES (0, 1), (0, 2), (0, 3);

    ALTER TABLE dst ATTACH PARTITION 0 FROM \`$DB1\`.\`a.b\`;
    ALTER TABLE dst ATTACH PARTITION 0 FROM \`$DB2\`.b;
    SELECT count() FROM dst;

    DROP TABLE dst SYNC;
    DROP DATABASE \`$DB1\`;
    DROP DATABASE \`$DB2\`;
"
