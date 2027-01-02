#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: named collections are stored in SQL, which the fast test does not set up.
# no-replicated-database: SQL named collections are local to a server, so the replicas of the test database cannot resolve the collection when they execute the replicated `CREATE TABLE`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `EXCHANGE DATABASES` moves the metadata of the tables of each database, detached ones included, to the
# other name. The named-collection dependencies recorded under each name must swap too: otherwise a
# `DROP DATABASE` of the name that is now empty removes the entry of a detached table that lives under
# the other name, and dropping the collection breaks its `ATTACH` and the next server start.

NC="nc_${CLICKHOUSE_DATABASE}"
NC_B="nc_b_${CLICKHOUSE_DATABASE}"
DB_A="${CLICKHOUSE_DATABASE}_a"
DB_B="${CLICKHOUSE_DATABASE}_b"

${CLICKHOUSE_CLIENT} -m -q "
CREATE NAMED COLLECTION ${NC} AS url = 'http://127.0.0.1:1', format = 'CSV';
CREATE NAMED COLLECTION ${NC_B} AS url = 'http://127.0.0.1:1', format = 'CSV';
CREATE DATABASE ${DB_A} ENGINE = Atomic;
CREATE DATABASE ${DB_B} ENGINE = Atomic;
"

echo "--- a detached table moves with its database, the empty database is dropped ---"
${CLICKHOUSE_CLIENT} -m -q "
CREATE TABLE ${DB_A}.t (x UInt8) ENGINE = URL(${NC});
DETACH TABLE ${DB_A}.t;
EXCHANGE DATABASES ${DB_A} AND ${DB_B};
DROP DATABASE ${DB_A};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
ATTACH TABLE ${DB_B}.t;
SELECT name FROM system.tables WHERE database = '${DB_B}';
"

echo "--- detached tables with the same name and collection on both sides ---"
${CLICKHOUSE_CLIENT} -m -q "
CREATE DATABASE ${DB_A} ENGINE = Atomic;
CREATE TABLE ${DB_A}.t (x UInt8) ENGINE = URL(${NC});
CREATE TABLE ${DB_A}.u (x UInt8) ENGINE = URL(${NC_B});
DETACH TABLE ${DB_A}.t;
DETACH TABLE ${DB_B}.t;
DETACH TABLE ${DB_A}.u;
EXCHANGE DATABASES ${DB_A} AND ${DB_B};
DROP DATABASE ${DB_A};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC}; -- { serverError NAMED_COLLECTION_IS_USED }
DROP NAMED COLLECTION ${NC_B}; -- { serverError NAMED_COLLECTION_IS_USED }
ATTACH TABLE ${DB_B}.t;
ATTACH TABLE ${DB_B}.u;
SELECT name FROM system.tables WHERE database = '${DB_B}' ORDER BY name;
"

echo "--- the collections can be dropped once the tables are gone ---"
${CLICKHOUSE_CLIENT} -m -q "
DROP DATABASE ${DB_B};
SET check_named_collection_dependencies = true;
DROP NAMED COLLECTION ${NC};
DROP NAMED COLLECTION ${NC_B};
SELECT count() FROM system.named_collections WHERE name IN ('${NC}', '${NC_B}');
"
