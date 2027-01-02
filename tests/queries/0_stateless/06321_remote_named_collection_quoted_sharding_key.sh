#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: named collections are server-global.

set -e
CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC="nc_quoted_key_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} --query "
SET distributed_foreground_insert = 1;
DROP NAMED COLLECTION IF EXISTS ${NC};
CREATE NAMED COLLECTION ${NC} AS host = '127.0.0.{1,2}', db = '${CLICKHOUSE_DATABASE}';
CREATE TABLE \`target-06321\` (\`user-id\` UInt64, \`ключ\` UInt64) ENGINE = Memory;

-- An identifier override names one column even if its bare spelling would be an expression.
INSERT INTO TABLE FUNCTION remote(${NC}, \`table\` = \`target-06321\`, sharding_key = \`user-id\`) VALUES (1, 2);
INSERT INTO TABLE FUNCTION remote(${NC}, \`table\` = \`target-06321\`, sharding_key = \`ключ\`) VALUES (3, 4);

-- A string override still contains an expression.
INSERT INTO TABLE FUNCTION remote(${NC}, \`table\` = \`target-06321\`, sharding_key = '\`user-id\` + 1') VALUES (5, 6);
SELECT * FROM \`target-06321\` ORDER BY \`user-id\`;

DROP NAMED COLLECTION ${NC};
DROP TABLE \`target-06321\`;
"
