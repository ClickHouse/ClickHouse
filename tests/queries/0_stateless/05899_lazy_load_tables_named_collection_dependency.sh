#!/usr/bin/env bash

# A table engine registers its table as a dependent of the named collection it uses when the engine is created.
# A table of a database with `lazy_load_tables` is not created until its first access, and the dependencies are
# kept only in memory, so the stand-in has to register it: otherwise `DROP NAMED COLLECTION` would succeed
# for a table that was not accessed since the database was loaded, and the table would fail to load afterwards.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A killed client must stop the test, see the detached window below.
set -e

DB_LAZY="${CLICKHOUSE_DATABASE}_lazy"
NC_NAME="nc_${CLICKHOUSE_DATABASE}"

# ast_fuzzer_runs = 0: the server-side AST fuzzer of the stress profile clones a `CREATE TABLE` under another name,
# and the clone would keep the reference to the collection that this test drops.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_runs = 0;
DROP DATABASE IF EXISTS ${DB_LAZY};
DROP NAMED COLLECTION IF EXISTS ${NC_NAME};
CREATE NAMED COLLECTION ${NC_NAME} AS url = 'http://localhost:8123/?query=SELECT+1', format = 'TSV';
CREATE DATABASE ${DB_LAZY} ENGINE = Atomic SETTINGS lazy_load_tables = 1;
CREATE TABLE ${DB_LAZY}.t (x UInt8) ENGINE = URL(${NC_NAME});
"

# The dependency registered by `CREATE TABLE` is forgotten here the same way as by a server restart: the drop
# does not find the table of the detached database, so it removes the dependency. The collection is created
# again before the database is attached, and the table is not loaded in between.
$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_runs = 0;
DETACH DATABASE ${DB_LAZY};
DROP NAMED COLLECTION ${NC_NAME};
CREATE NAMED COLLECTION ${NC_NAME} AS url = 'http://localhost:8123/?query=SELECT+1', format = 'TSV';
ATTACH DATABASE ${DB_LAZY};
"

$CLICKHOUSE_CLIENT -m -q "
SET ast_fuzzer_runs = 0;
SELECT 'is_loaded', is_loaded FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't';
DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }
SELECT 'is_loaded', is_loaded FROM system.tables WHERE database = '${DB_LAZY}' AND name = 't';
SELECT count() FROM system.named_collections WHERE name = '${NC_NAME}';

DROP DATABASE ${DB_LAZY};
DROP NAMED COLLECTION ${NC_NAME};
SELECT count() FROM system.named_collections WHERE name = '${NC_NAME}';
"
