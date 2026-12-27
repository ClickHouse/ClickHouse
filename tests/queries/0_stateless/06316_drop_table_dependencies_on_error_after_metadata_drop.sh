#!/usr/bin/env bash
# Tags: no-parallel, no-replicated-database, no-fasttest
# no-parallel, no-fasttest: the failpoint below is server-global, so a concurrent DROP TABLE would consume it.
# no-replicated-database: there the DROP is enqueued in the replicated DDL log and returns before the
# local drop runs, so the injected failure never reaches the client.

# A DROP TABLE can report an error after the table is already gone, when the cleanup that follows the
# removal of its metadata throws. Such a table must not get its dependencies back, and must not keep its
# named collection: 05045_drop_table_keeps_dependencies_on_error covers the opposite case, where the
# table survives the error.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

NC_NAME="nc_drop_late_error_${CLICKHOUSE_DATABASE}"
ORDINARY_DB="${CLICKHOUSE_DATABASE}_ordinary"

cleanup()
{
    # The tables go before the collection: the reverse order leaves a table whose collection is gone,
    # which cannot be attached at the next start.
    $CLICKHOUSE_CLIENT -m -q "
    SYSTEM DISABLE FAILPOINT drop_table_fail_after_metadata_drop;
    SET ignore_drop_queries_probability = 0;
    SET ast_fuzzer_runs = 0;
    DROP DATABASE IF EXISTS ${ORDINARY_DB};
    DROP NAMED COLLECTION IF EXISTS ${NC_NAME};
    DROP DICTIONARY IF EXISTS d_dep;
    DROP TABLE IF EXISTS t_dep_src;
    " >/dev/null 2>&1
}
trap cleanup EXIT

# The dependencies in DatabaseCatalog. A dictionary is used because the default check reads
# loading_dependencies, where a materialized view, a view, Merge and Distributed register nothing.
# ignore_drop_queries_probability = 0: the stress runner sets it to 0.2, which turns a DROP into a no-op.
# ast_fuzzer_runs = 0: the stress profile enables the server-side AST fuzzer, which can rewrite a
# DROP into a DETACH and defeat the expected errors below.
$CLICKHOUSE_CLIENT -m -q "
SET ignore_drop_queries_probability = 0;
SET ast_fuzzer_runs = 0;

CREATE TABLE t_dep_src (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
CREATE DICTIONARY d_dep (id UInt64, v String) PRIMARY KEY id
SOURCE(CLICKHOUSE(TABLE 't_dep_src' DB currentDatabase())) LAYOUT(FLAT()) LIFETIME(0);

SELECT 'source protected while the dictionary is alive';
DROP TABLE t_dep_src; -- { serverError HAVE_DEPENDENT_OBJECTS }

SYSTEM ENABLE FAILPOINT drop_table_fail_after_metadata_drop;
DROP DICTIONARY d_dep; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT drop_table_fail_after_metadata_drop;

SELECT 'dictionaries after the drop that reported an error', count() FROM system.tables WHERE database = currentDatabase() AND name = 'd_dep';
DROP TABLE t_dep_src;
SELECT 'source after its drop', count() FROM system.tables WHERE database = currentDatabase() AND name = 't_dep_src';
"

# The dependency on a named collection. In an Ordinary database it is kept by the name of the table,
# so the next table with that name would inherit it. A dependency of a table that does not exist is
# ignored by DROP NAMED COLLECTION, which is why a table is created under the name first.
# --send_logs_level=error: to suppress the deprecation warning for the Ordinary database.
$CLICKHOUSE_CLIENT --send_logs_level=error -m -q "
SET allow_deprecated_database_ordinary = 1;
CREATE DATABASE ${ORDINARY_DB} ENGINE = Ordinary;
"

$CLICKHOUSE_CLIENT -m -q "
SET ignore_drop_queries_probability = 0;
SET ast_fuzzer_runs = 0;

CREATE NAMED COLLECTION ${NC_NAME} AS url = 'http://localhost:8123', format = 'CSV';
CREATE TABLE ${ORDINARY_DB}.t_drop_late_error (x UInt32) ENGINE = URL(${NC_NAME});

SELECT 'collection protected while the table is alive';
DROP NAMED COLLECTION ${NC_NAME}; -- { serverError NAMED_COLLECTION_IS_USED }

SYSTEM ENABLE FAILPOINT drop_table_fail_after_metadata_drop;
DROP TABLE ${ORDINARY_DB}.t_drop_late_error; -- { serverError FAULT_INJECTED }
SYSTEM DISABLE FAILPOINT drop_table_fail_after_metadata_drop;

SELECT 'tables after the drop that reported an error', count() FROM system.tables WHERE database = '${ORDINARY_DB}' AND name = 't_drop_late_error';
CREATE TABLE ${ORDINARY_DB}.t_drop_late_error (x UInt32) ENGINE = Memory;
DROP NAMED COLLECTION ${NC_NAME};
SELECT 'collection dropped';
DROP DATABASE ${ORDINARY_DB};
"
