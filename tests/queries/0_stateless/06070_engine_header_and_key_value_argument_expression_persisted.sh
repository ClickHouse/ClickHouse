#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the Elasticsearch and BigQuery table engines

# Elasticsearch and BigQuery tables store the value that an expression in a `key = value` argument had at CREATE, because
# ATTACH and a restart load the stored definition again. A secret argument stays as written, and so does every `headers(...)`
# value of a URL table, because any header can carry a credential. So the metadata files do not hold the secret.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP}/06070_data"
rm -rf "$DATA"

CONFIG="${CLICKHOUSE_TMP}/06070_config.xml"
cat > "$CONFIG" <<EOF
<clickhouse>
    <macros>
        <token_06070>TOPSECRET</token_06070>
    </macros>
</clickhouse>
EOF

${CLICKHOUSE_LOCAL} --config-file="$CONFIG" --path "$DATA" -n -q "
SET use_hive_partitioning = 1, enable_elasticsearch = 1;

CREATE TABLE t_es (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = if(getSetting('use_hive_partitioning'), 'a', 'b'), user = 'u', password = concat('SEC', 'RET'));
CREATE TABLE t_bigquery (x Int64) ENGINE = BigQuery(project = 'p', dataset = 'd', table = if(getSetting('use_hive_partitioning'), 'a', 'b'), access_token = concat('SEC', 'RET'));

-- Secrets stay as written.
CREATE TABLE t_es_macro (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = 'i', api_key = getMacro('token_06070'));
CREATE TABLE t_bigquery_macro (x Int64) ENGINE = BigQuery(project = 'p', dataset = 'd', table = 't', client_id = 'c', client_secret = getMacro('token_06070'), refresh_token = concat('r', getMacro('token_06070')));
CREATE TABLE t_url_headers (x UInt8) ENGINE = URL('http://127.0.0.1:1/a.csv', 'CSV', headers('Authorization' = concat('Bearer ', getMacro('token_06070')), 'X-B' = concat('Bearer ', (SELECT substitution FROM system.macros WHERE macro = 'token_06070')), 'X-C' = if(getSetting('use_hive_partitioning'), 'a', 'b')));

-- Literals and identifiers stay as written.
CREATE TABLE t_es_identifier (d JSON) ENGINE = Elasticsearch(url = 'http://127.0.0.1:1', index = idx);

DETACH TABLE t_es; DETACH TABLE t_bigquery; DETACH TABLE t_es_macro; DETACH TABLE t_bigquery_macro; DETACH TABLE t_url_headers; DETACH TABLE t_es_identifier;
SET use_hive_partitioning = 0;
ATTACH TABLE t_es; ATTACH TABLE t_bigquery; ATTACH TABLE t_es_macro; ATTACH TABLE t_bigquery_macro; ATTACH TABLE t_url_headers; ATTACH TABLE t_es_identifier;

SELECT name, engine_full FROM system.tables
WHERE database = currentDatabase() AND name IN ('t_es', 't_es_identifier', 't_bigquery') ORDER BY name FORMAT TSV;

SELECT 'secrets shown', count() FROM system.tables
WHERE database = currentDatabase() AND create_table_query LIKE '%' || 'SEC' || 'RET' || '%';
"

# engine_full hides the secrets and the header values, the metadata files show what is stored.
for t in t_es t_bigquery t_es_macro t_bigquery_macro t_url_headers; do
    echo "$t: $(sed -n '/^ENGINE/,$p' "$DATA/metadata/default/$t.sql" | tr -s ' \n' ' ' | sed 's/ $//')"
done

echo "metadata files with a secret: $(grep -l -e TOPSECRET -e SECRET "$DATA"/metadata/default/*.sql | wc -l)"

rm -rf "$DATA"
rm -f "$CONFIG"
