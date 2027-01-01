#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: named collections are server-global, not database-scoped

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `sharding_key` stored in a named collection (or given as a literal override) must be used by
# the `remote` table function and the `Remote` engine, so an INSERT over several shards works.
# https://github.com/ClickHouse/ClickHouse/issues/143228
#
# Named collections are server-global, so the collection names are scoped to the (unique) test
# database to avoid collisions across concurrent runs.
#
# ast_fuzzer_any_query = 0: the AST fuzzer replays table DDL as a DETACH, or as a `__fuzz_N` clone that
# inherits the collection reference, either of which leaves metadata naming a collection dropped below.
# distributed_foreground_insert = 1: the rows must be in the target table before the counts are read.
NC_SK="nc_remote_sk_${CLICKHOUSE_DATABASE}"
NC_NO_SK="nc_remote_no_sk_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
SET ast_fuzzer_any_query = 0;
SET distributed_foreground_insert = 1;
DROP TABLE IF EXISTS nc_target;
CREATE TABLE nc_target (id UInt64) ENGINE = Memory;

DROP NAMED COLLECTION IF EXISTS ${NC_SK};
DROP NAMED COLLECTION IF EXISTS ${NC_NO_SK};

CREATE NAMED COLLECTION ${NC_SK} AS host = '127.0.0.{1,2}', db = '${CLICKHOUSE_DATABASE}', \`table\` = 'nc_target', sharding_key = 'id';
CREATE NAMED COLLECTION ${NC_NO_SK} AS host = '127.0.0.{1,2}', db = '${CLICKHOUSE_DATABASE}', \`table\` = 'nc_target';

-- The \`Remote\` engine takes the key stored in the collection.
CREATE TABLE t_remote_sk (id UInt64) ENGINE = Remote(${NC_SK});
INSERT INTO t_remote_sk VALUES (1), (2), (3), (4);
SELECT count() FROM nc_target;
DROP TABLE t_remote_sk;

-- So does the \`remote\` table function.
INSERT INTO TABLE FUNCTION remote(${NC_SK}) VALUES (5), (6);
SELECT count() FROM nc_target;

-- A literal override is merged into the collection and must be used as well.
INSERT INTO TABLE FUNCTION remote(${NC_NO_SK}, sharding_key = 0) VALUES (7);
SELECT count() FROM nc_target;

DROP NAMED COLLECTION ${NC_SK};
DROP NAMED COLLECTION ${NC_NO_SK};
DROP TABLE nc_target;
"
