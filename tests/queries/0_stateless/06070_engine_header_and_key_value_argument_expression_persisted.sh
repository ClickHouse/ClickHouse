#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the S3, Elasticsearch and BigQuery table engines

# A URL, S3 or S3Queue table stores the value that an expression in `headers(...)` had at CREATE, and so do Elasticsearch and
# BigQuery tables for their `key = value` arguments, because ATTACH and a restart load the stored definition again. The ATTACH
# below does not allow getClientHTTPHeader. A secret argument and a header value that reads the server configuration stay as
# written, so the metadata file does not hold the secret.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP}/06070_data"
rm -rf "$DATA"

# The URL tables read the current database of the test server, which the `X-ClickHouse-Database` header selects.
URL="http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+currentDatabase()"

CONFIG="${CLICKHOUSE_TMP}/06070_config.xml"
cat > "$CONFIG" <<EOF
<clickhouse>
    <zookeeper>
        <implementation>testkeeper</implementation>
    </zookeeper>
    <macros>
        <token_06070>TOPSECRET</token_06070>
    </macros>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file="$CONFIG" --path "$DATA" -n -q "
SET use_hive_partitioning = 1, enable_elasticsearch = 1, allow_get_client_http_header = 1;

CREATE NAMED COLLECTION nc_06070 AS url = '${URL}', format = 'TSV';

CREATE TABLE t_url (db String) ENGINE = URL('${URL}', 'TSV', headers('X-ClickHouse-Database' = if(getSetting('use_hive_partitioning'), 'default', 'system')));
CREATE TABLE t_url_nc (db String) ENGINE = URL(nc_06070, headers('X-ClickHouse-Database' = if(getSetting('use_hive_partitioning'), 'default', 'system')));
CREATE TABLE t_s3 (x UInt8) ENGINE = S3('http://localhost:11111/test/06070.csv', 'NOSIGN', 'CSV', headers('X-A' = if(getSetting('use_hive_partitioning'), 'a', 'b')));
CREATE TABLE t_url_query (x UInt8) ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('X-A' = concat('t', getClientHTTPHeader('X-Token'))));
CREATE TABLE t_s3queue (x UInt8) ENGINE = S3Queue('http://localhost:11111/test/06070_q/', 'NOSIGN', 'CSV', headers('X-A' = if(getSetting('use_hive_partitioning'), 'a', 'b'))) SETTINGS mode = 'unordered', keeper_path = '/06070_q';
CREATE TABLE t_es (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = if(getSetting('use_hive_partitioning'), 'a', 'b'), user = 'u', password = concat('SEC', 'RET'));
CREATE TABLE t_bigquery (x Int64) ENGINE = BigQuery(project = 'p', dataset = 'd', table = if(getSetting('use_hive_partitioning'), 'a', 'b'), access_token = concat('SEC', 'RET'));

-- Secrets stay as written.
CREATE TABLE t_url_macro (x UInt8) ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('Authorization' = concat('Bearer ', getMacro('token_06070')), 'X-B' = toString(getServerSetting('max_table_size_to_drop'))));
CREATE TABLE t_es_macro (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = 'i', api_key = getMacro('token_06070'));
CREATE TABLE t_bigquery_macro (x Int64) ENGINE = BigQuery(project = 'p', dataset = 'd', table = 't', client_id = 'c', client_secret = getMacro('token_06070'), refresh_token = concat('r', getMacro('token_06070')));

-- Literals and identifiers stay as written.
CREATE TABLE t_url_literal (db String) ENGINE = URL('${URL}', 'TSV', headers('X-ClickHouse-Database' = 'default'));
CREATE TABLE t_es_identifier (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = idx);

-- The table function path is not changed: a view evaluates the headers of url(...) when it is read.
CREATE VIEW v_url AS SELECT * FROM url('${URL}', 'TSV', 'db String', headers('X-ClickHouse-Database' = if(getSetting('use_hive_partitioning'), 'default', 'system')));

SELECT 'create', (SELECT db FROM t_url), (SELECT db FROM t_url_nc), (SELECT db FROM v_url);

DETACH TABLE t_url; DETACH TABLE t_url_nc; DETACH TABLE t_s3; DETACH TABLE t_url_query; DETACH TABLE t_s3queue; DETACH TABLE t_es; DETACH TABLE t_bigquery; DETACH TABLE t_url_literal; DETACH TABLE t_es_identifier; DETACH TABLE t_url_macro; DETACH TABLE t_es_macro; DETACH TABLE t_bigquery_macro;
SET use_hive_partitioning = 0, allow_get_client_http_header = 0;
ATTACH TABLE t_url; ATTACH TABLE t_url_nc; ATTACH TABLE t_s3; ATTACH TABLE t_url_query; ATTACH TABLE t_s3queue; ATTACH TABLE t_es; ATTACH TABLE t_bigquery; ATTACH TABLE t_url_literal; ATTACH TABLE t_es_identifier; ATTACH TABLE t_url_macro; ATTACH TABLE t_es_macro; ATTACH TABLE t_bigquery_macro;

SELECT 'attach', (SELECT db FROM t_url), (SELECT db FROM t_url_nc), (SELECT db FROM t_url_literal), (SELECT db FROM v_url);

SELECT name, engine_full FROM system.tables
WHERE database = currentDatabase() AND name IN ('t_es', 't_es_identifier', 't_bigquery') ORDER BY name FORMAT TSV;

SELECT 'secrets shown', count() FROM system.tables
WHERE database = currentDatabase() AND create_table_query LIKE '%' || 'SEC' || 'RET' || '%';
"

# The values in headers(...) are hidden in engine_full, the stored definitions show them.
for t in t_url t_url_nc t_s3 t_url_query t_s3queue t_url_literal t_url_macro; do
    echo -n "$t: "
    grep -o "headers(.*)" "$DATA/metadata/default/$t.sql"
done

for t in t_es t_bigquery t_es_macro t_bigquery_macro; do
    echo -n "$t: "
    grep -o "ENGINE = .*" "$DATA/metadata/default/$t.sql"
done

echo "metadata files with a secret: $(grep -l -e TOPSECRET -e SECRET "$DATA"/metadata/default/*.sql | wc -l)"

rm -rf "$DATA"
rm -f "$CONFIG"
