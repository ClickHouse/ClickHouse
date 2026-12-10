#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs the S3 table engine and the S3 server

# A positional credential of an `S3` table (`access_key_id`, `secret_access_key`, `session_token`) and an `extra_credentials(...)`
# value stay in the stored definition as written when they read the server configuration (`getMacro`, `getServerSetting`):
# the metadata file and a backup do not hold the secret, and a new value of a macro reaches the table after a restart.
# A credential written as another expression is stored as the value it had at CREATE.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME}_data"
CONFIG="${DATA}/config.xml"
BACKUP="${DATA}/backups/b"
URL="http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}"

rm -rf "${DATA}"
mkdir -p "${DATA}"

function write_config()
{
    cat > "${CONFIG}" <<EOF
<clickhouse>
    <macros>
        <s3_key_id>$1</s3_key_id>
        <s3_secret>$2</s3_secret>
        <s3_marker>TOPSECRET42</s3_marker>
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
    out=$(run_local -q "SELECT * FROM t_pos" 2>&1)
    if [[ "${out}" == "1" ]]; then
        echo "$1: 1"
    elif [[ "${out}" == *"Code: 499"* ]]; then
        echo "$1: error"
    else
        echo "$1: unexpected: ${out}"
    fi
}

TABLES="t_pos t_inferred t_token t_extra t_server_setting t_gcs t_eval"

write_config clickhouse clickhouse
run_local -n -q "
    CREATE TABLE t_pos (x UInt8) ENGINE = S3('${URL}.csv', getMacro('s3_key_id'), getMacro('s3_secret'), 'CSV');
    INSERT INTO t_pos SETTINGS s3_truncate_on_insert = 1 VALUES (1);
    SELECT * FROM t_pos;

    -- The format is inferred from the file name and added to the stored definition.
    CREATE TABLE t_inferred (x UInt8) ENGINE = S3('${URL}_inferred.csv', 'k', getMacro('s3_marker'));

    CREATE TABLE t_token (x UInt8) ENGINE = S3('${URL}_token.csv', 'k', 's', getMacro('s3_marker'), 'CSV');

    CREATE TABLE t_extra (x UInt8) ENGINE = S3('${URL}_extra.csv', 'CSV', extra_credentials(role_arn = 'arn:aws:iam::123456789012:role/r',
        external_id = getMacro('s3_marker'), role_session_name = concat('rsn_', getMacro('s3_marker'))));

    CREATE TABLE t_server_setting (x UInt8) ENGINE = S3('${URL}_server_setting.csv', 'k', toString(getServerSetting('max_thread_pool_size')), 'CSV');

    CREATE TABLE t_gcs (x UInt8) ENGINE = GCS('${URL}_gcs.csv', 'k', getMacro('s3_marker'), 'CSV');

    CREATE TABLE t_eval (x UInt8) ENGINE = S3('${URL}_eval.csv', concat('k', 'ey'), concat('pl', 'ain'), concat('CS', 'V'));

    SELECT name, engine_full FROM system.tables WHERE database = currentDatabase() AND name IN ('t_pos', 't_extra') ORDER BY name FORMAT TSVRaw;

    BACKUP TABLE t_pos, TABLE t_inferred, TABLE t_token, TABLE t_extra, TABLE t_server_setting, TABLE t_gcs, TABLE t_eval
    TO File('${BACKUP}') FORMAT Null;" | sed "s/${CLICKHOUSE_TEST_UNIQUE_NAME}/<name>/"

for table in ${TABLES}; do
    echo "${table}"
    for file in "${DATA}/db/metadata/default/${table}.sql" "${BACKUP}/metadata/default/${table}.sql"; do
        grep -o "ENGINE = .*" "${file}" | sed "s/${CLICKHOUSE_TEST_UNIQUE_NAME}/<name>/"
    done
done

echo "files with a secret: $(grep -l TOPSECRET42 "${DATA}"/db/metadata/default/*.sql "${BACKUP}"/metadata/default/*.sql | wc -l)"

# Only `t_pos` reads data, the other tables are not loaded again.
run_local -n -q "DROP TABLE t_inferred; DROP TABLE t_token; DROP TABLE t_extra; DROP TABLE t_server_setting; DROP TABLE t_gcs; DROP TABLE t_eval;"

write_config rotated_id clickhouse
check_select "rotated key id"

write_config clickhouse rotated_secret
check_select "rotated secret"

write_config clickhouse clickhouse
check_select "original"

rm -rf "${DATA}"
