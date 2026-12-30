#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
  CREATE FUNCTION ${CLICKHOUSE_DATABASE}_discard AS (x) -> 'c';
  CREATE FUNCTION ${CLICKHOUSE_DATABASE}_keep AS (x) -> x;

  -- The only query parameter is an argument that the UDF discards, so the view is an ordinary one.
  CREATE VIEW v_discard AS SELECT 1 AS a WHERE ${CLICKHOUSE_DATABASE}_discard({p:String}) = 'c';
  SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'v_discard';
  SELECT * FROM v_discard;
  ALTER TABLE v_discard MODIFY COMMENT 'comment';
  SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'v_discard';

  -- A query parameter that the UDF keeps leaves the view parameterized.
  CREATE VIEW v_keep AS SELECT ${CLICKHOUSE_DATABASE}_keep({p:String}) AS a;
  SELECT * FROM v_keep(p = 'x');
  ALTER TABLE v_keep MODIFY COMMENT 'comment';
  SELECT create_table_query FROM system.tables WHERE database = currentDatabase() AND name = 'v_keep';

  DROP VIEW v_discard;
  DROP VIEW v_keep;
  DROP FUNCTION ${CLICKHOUSE_DATABASE}_discard;
  DROP FUNCTION ${CLICKHOUSE_DATABASE}_keep;
"
