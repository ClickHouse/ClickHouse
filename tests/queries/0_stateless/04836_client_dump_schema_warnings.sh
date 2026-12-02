#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: uses the URL and S3 engines.
# The warnings of `clickhouse-client --dump-schema` about what the dump does not create or carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

collection="CREATE NAMED COLLECTION ${D}_nc AS url = 'http://localhost:11111/test/x.csv';
CREATE NAMED COLLECTION ${D}_rnc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_b', table = 't'"
run "
$collection;
CREATE USER ${D}_user;
CREATE FUNCTION ${D}_udf AS (x) -> x + 1;
CREATE DATABASE ${D}_a;
CREATE DATABASE ${D}_b;
CREATE DATABASE ${D}_s3 ENGINE = S3('http://localhost:11111/test/', 'key', 'secret');
CREATE TABLE ${D}_a.tf AS url(${D}_nc, format = 'CSV', structure = 'x UInt64');
CREATE TABLE ${D}_a.eng (x UInt64) ENGINE = URL(${D}_nc, format = 'CSV');
CREATE DICTIONARY ${D}_a.dict (x UInt64) PRIMARY KEY x SOURCE(HTTP(NAME ${D}_nc FORMAT 'CSV')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE ${D}_a.s3 (x UInt64) ENGINE = S3('http://localhost:11111/test/x.csv', 'key', 'secret', 'CSV');
CREATE VIEW ${D}_a.pv AS SELECT {p:UInt64} AS x;
CREATE VIEW ${D}_a.over_pv AS SELECT * FROM ${D}_a.pv(p = 1);
CREATE TABLE ${D}_b.t (x UInt64) ENGINE = Memory;
CREATE VIEW ${D}_a.reads_b AS SELECT x FROM ${D}_b.t;
CREATE VIEW ${D}_a.definer DEFINER = ${D}_user SQL SECURITY DEFINER AS SELECT 1 AS x;
CREATE DICTIONARY ${D}_a.udf_dict (x UInt64, y UInt64 EXPRESSION ${D}_udf(x)) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS x')) LAYOUT(FLAT()) LIFETIME(0);
CREATE VIEW ${D}_a.dangling (x UInt8) AS SELECT x FROM ${D}_a.missing;
CREATE VIEW ${D}_a.dangling_with (x UInt8) AS WITH missing AS (SELECT toUInt8(1) AS x) SELECT x FROM ${D}_a.missing;
CREATE TABLE ${D}_a.remote_pw (x UInt64) AS remote('127.0.0.2', '${D}_b', 't', 'default', 'secret_x');
CREATE VIEW ${D}_a.over_cluster (x UInt64) AS SELECT x FROM clusterAllReplicas('default', '${D}_b', 't');
CREATE VIEW ${D}_a.remote_view (x UInt64) AS SELECT x FROM remote('127.0.0.2', view(SELECT x FROM ${D}_a.only_remote));
CREATE DICTIONARY ${D}_a.host_query (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(HOST '127.0.0.2' PORT 9000 QUERY 'SELECT x FROM ${D}_a.only_remote UNION ALL SELECT x FROM only_remote')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY ${D}_a.default_query (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT x FROM ${D}_only_default')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY ${D}_a.udf_query (x UInt64, y UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT 1 AS x, ${D}_udf(1) AS y')) LAYOUT(FLAT()) LIFETIME(0);
CREATE TABLE ${D}_a.udf_structure (v UInt64) AS null('v UInt64 DEFAULT ${D}_udf(1)');
CREATE DICTIONARY ${D}_a.query_nc (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS x SETTINGS filter = ''x IN (SELECT x FROM remote(${D}_rnc))''')) LAYOUT(FLAT()) LIFETIME(0);
CREATE DICTIONARY ${D}_a.settings_nc (x UInt64) PRIMARY KEY x SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS x')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(filter = 'x IN (SELECT x FROM remote(${D}_rnc))');
"

dbs="${D}_a,${D}_s3"
$CLICKHOUSE_CLIENT --dump-schema="$dbs" > "$WORK/dump.sql" 2> "$WORK/dump.err"
echo "dump rc=$?"
normalize < "$WORK/dump.err"
echo "named collections in the dump: $(grep -c 'NAMED COLLECTION' "$WORK/dump.sql")"

echo '--- the replay needs the collections'
drop "${D}_a" "${D}_s3"
run "DROP NAMED COLLECTION ${D}_nc; DROP NAMED COLLECTION ${D}_rnc"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/dump.sql" 2>&1 | grep -oE '\((NAMED_COLLECTION_DOESNT_EXIST)\)' | head -1
drop "${D}_a" "${D}_s3"
run "$collection"
$CLICKHOUSE_CLIENT --multiquery --queries-file "$WORK/dump.sql"
echo "replay with the collections rc=$?"

drop "${D}_a" "${D}_b" "${D}_s3"
run "DROP NAMED COLLECTION ${D}_nc; DROP NAMED COLLECTION ${D}_rnc; DROP USER ${D}_user; DROP FUNCTION ${D}_udf"
rm -rf "$WORK"
