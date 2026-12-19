#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: that configuration replaces the user directories, so there is no `memory` storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A view attached with a full definition keeps a definer that outlives an ephemeral user, like CREATE does.
# The server does not support such an ATTACH, so the views are made in clickhouse-local.

ephemeral="ephemeral05628_${CLICKHOUSE_DATABASE}"
ephemeral_definer="${ephemeral}:definer"

${CLICKHOUSE_LOCAL} -q "
CREATE DATABASE d ENGINE = Memory;
USE d;
CREATE USER ${ephemeral} IN memory;

CREATE VIEW v_created DEFINER = ${ephemeral} SQL SECURITY DEFINER AS SELECT 1 AS x;
ATTACH VIEW v_attached (x UInt8) DEFINER = ${ephemeral} SQL SECURITY DEFINER AS SELECT 1 AS x;
SELECT name, countSubstrings(create_table_query, 'DEFINER = \`${ephemeral_definer}\`') FROM system.tables WHERE database = currentDatabase() ORDER BY name;

DROP USER ${ephemeral};
SELECT name, x FROM (SELECT 'v_attached' AS name, x FROM v_attached UNION ALL SELECT 'v_created', x FROM v_created) ORDER BY name;
"
