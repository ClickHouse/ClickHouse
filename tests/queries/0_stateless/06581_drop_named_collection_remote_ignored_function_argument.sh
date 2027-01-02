#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-replicated-database: SQL named collections are local to a server, so the replicas of the test database cannot resolve the collection when they execute the replicated `CREATE TABLE`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `remote(nc_outer, url(nc_unused))` resolves through `nc_outer`: a non-`equals` function after the
# collection name is skipped, so `url(nc_unused)` is not the target and `nc_unused` is not used by the
# table. It must stay droppable, both for a persisted table function and for a lazily loaded `Remote` table.

NC_OUTER="nc_outer_${CLICKHOUSE_DATABASE}"
NC_UNUSED="nc_unused_${CLICKHOUSE_DATABASE}"
DB="${CLICKHOUSE_DATABASE}_1"

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC_OUTER} AS addresses_expr = '127.0.0.1', database = 'system', table = 'one';
CREATE NAMED COLLECTION ${NC_UNUSED} AS unused = 'x';
"

echo "--- AS remote(nc_outer, url(nc_unused)) ---"
${CLICKHOUSE_CLIENT} -m -q "
CREATE TABLE t (dummy UInt8) AS remote(${NC_OUTER}, url(${NC_UNUSED}));
SELECT dummy FROM t;
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC_UNUSED};
DROP NAMED COLLECTION ${NC_OUTER}; -- { serverError NAMED_COLLECTION_IS_USED }
DROP TABLE t;
CREATE NAMED COLLECTION ${NC_UNUSED} AS unused = 'x';
"

echo "--- ENGINE = Remote(nc_outer, url(nc_unused)) loaded lazily ---"
${CLICKHOUSE_CLIENT} -m -q "
CREATE DATABASE ${DB} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE ${DB}.t (dummy UInt8) ENGINE = Remote(${NC_OUTER}, url(${NC_UNUSED}));
DETACH DATABASE ${DB};
ATTACH DATABASE ${DB};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC_UNUSED};
DROP NAMED COLLECTION ${NC_OUTER}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT dummy FROM ${DB}.t;
DROP DATABASE ${DB} SYNC;
"

echo "--- the collection can be dropped once the tables are gone ---"
${CLICKHOUSE_CLIENT} -m -q "
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC_OUTER};
SELECT count() FROM system.named_collections WHERE name IN ('${NC_OUTER}', '${NC_UNUSED}');
"
