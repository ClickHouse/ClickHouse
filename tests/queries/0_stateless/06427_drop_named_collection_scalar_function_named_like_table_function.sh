#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: SQL named collections are local to a server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A call in the stored `SELECT` of `view` that only has the name of a table function (here a lambda named `url`)
# does not reference a named collection, while a table function in its `FROM` does.
# Named collections are global, so the names have to be unique across concurrently running tests.

NC="nc_${CLICKHOUSE_DATABASE}"
NC2="nc2_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
CREATE TABLE scalar_lambda_view (x UInt8) AS view(WITH x -> x AS url SELECT url(${NC}) AS x FROM values('${NC} UInt8', 1));
SELECT * FROM scalar_lambda_view;
CREATE NAMED COLLECTION ${NC} AS unused = 'value';
SET check_named_collection_dependencies = 1;
DROP NAMED COLLECTION ${NC};
DROP TABLE scalar_lambda_view;

CREATE NAMED COLLECTION ${NC2} AS json_str = '{}';
CREATE TABLE table_function_view AS view(SELECT * FROM fuzzJSON(${NC2}) LIMIT 1);
DROP NAMED COLLECTION ${NC2}; -- { serverError NAMED_COLLECTION_IS_USED }
DROP TABLE table_function_view;
DROP NAMED COLLECTION ${NC2};
"
