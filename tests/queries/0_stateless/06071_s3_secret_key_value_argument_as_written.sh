#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the S3 table engine and the S3 server

# A secret `key = value` argument of an `S3` table, and a value that reads the server configuration (`getMacro`, `getServerSetting`),
# stay in the stored definition as written: the metadata file and a backup do not hold the secret, and a new value
# of a macro reaches the table after a restart. Other expression values are stored as the value they had at CREATE.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_data"
CONFIG="${DATA}/config.xml"
BACKUP="${DATA}/backups/b"
URL="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}.csv"

rm -rf "${DATA}"
mkdir -p "${DATA}"

function write_config()
{
    cat > "${CONFIG}" <<EOF
<clickhouse>
    <macros>
        <s3_key_id>$1</s3_key_id>
        <s3_secret>$2</s3_secret>
    </macros>
    <backups>
        <allowed_path>${DATA}/backups/</allowed_path>
    </backups>
</clickhouse>
EOF
}

function run_local()
{
    ${CLICKHOUSE_LOCAL} --config-file "${CONFIG}" --path "${DATA}/db" "$@"
}

function check_select()
{
    local out
    out=$(run_local -q "SELECT * FROM t_macro" 2>&1)
    if [[ "${out}" == "1" ]]; then
        echo "$1: 1"
    elif [[ "${out}" == *"Code: 499"* ]]; then
        echo "$1: error"
    else
        echo "$1: unexpected: ${out}"
    fi
}

write_config clickhouse clickhouse
run_local -n -q "
    CREATE TABLE t_macro (x UInt8) ENGINE = S3('${URL}', 'CSV',
        access_key_id = getMacro('s3_key_id'), secret_access_key = getMacro('s3_secret'));
    INSERT INTO t_macro SETTINGS s3_truncate_on_insert = 1 VALUES (1);
    SELECT * FROM t_macro;

    CREATE TABLE t_secret_expr (x UInt8) ENGINE = S3('http://localhost:11111/test/06071_secret.csv', 'CSV',
        access_key_id = 'k', secret_access_key = concat('SEC', 'RET'), session_token = concat('TOK', 'EN'));

    CREATE TABLE t_gcs (x UInt8) ENGINE = GCS('http://localhost:11111/test/06071_gcs.csv', 'CSV',
        access_key_id = 'k', secret_access_key = concat('SEC', 'RET'));

    CREATE TABLE t_server_setting (x UInt8) ENGINE = S3('http://localhost:11111/test/06071_server_setting.csv', 'CSV',
        access_key_id = toString(getServerSetting('max_thread_pool_size')), secret_access_key = 'k');

    SET use_hive_partitioning = 1;
    CREATE TABLE t_expr (p UInt8, x UInt8) ENGINE = S3('http://localhost:11111/test/{_partition_id}.csv', 'NOSIGN', 'CSV',
        partition_strategy = if(getSetting('use_hive_partitioning'), 'wildcard', 'none'))
    PARTITION BY p;

    BACKUP TABLE t_macro, TABLE t_secret_expr, TABLE t_gcs TO File('${BACKUP}') FORMAT Null;"

for table in t_macro t_secret_expr t_gcs t_server_setting t_expr; do
    echo "${table}"
    for file in "${DATA}/db/metadata/default/${table}.sql" "${BACKUP}/metadata/default/${table}.sql"; do
        if [[ -f "${file}" ]]; then
            grep -o "ENGINE = .*" "${file}" | sed "s/${CLICKHOUSE_TEST_UNIQUE_NAME}/<name>/"
        fi
    done
done

echo "files with a secret: $(grep -l -e SECRET -e TOKEN "${DATA}"/db/metadata/default/*.sql "${BACKUP}"/metadata/default/*.sql | wc -l)"

write_config rotated_id clickhouse
check_select "rotated key id"

write_config clickhouse rotated_secret
check_select "rotated secret"

write_config clickhouse clickhouse
check_select "original"

rm -rf "${DATA}"
