#!/usr/bin/env bash

# The `Values` format can interpret SQL expressions found in the data. A query does it with the access rights
# of its user, and so does a direct SELECT from a streaming table engine. But when the engine consumes in the
# background, to push the data to materialized views, it reads with a context that has no user, so an expression
# in the data would run with unrestricted access on behalf of whoever wrote the data, e.g. a subquery would
# read any table. Only literals are accepted there: a value that is not a literal is a broken record.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DATA_DIR:?}"
mkdir -p "${DATA_DIR}/direct" "${DATA_DIR}/views"

# A user is a global object, so its name carries the name of the database of this run.
READER="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE secret (s String) ENGINE = Memory;
    INSERT INTO secret VALUES ('top secret');

    DROP USER IF EXISTS ${READER};
    CREATE USER ${READER};
"

# One record per line. The values `1e1` and `0x1F` are literals which the streaming parser of `UInt64` does
# not take, so they go through the SQL parser as the expressions do, and the first of them leaves a template
# of an expression behind for the record after it.
cat > "${DATA_DIR}/direct/data.values" <<EOF
(1, 'a literal')
(2, (SELECT s FROM ${CLICKHOUSE_DATABASE}.secret))
(3, concat('a ', 'function'))
(4 + 1, 'an operator')
(1e1, 'a literal for the SQL parser')
(2e1 + (SELECT count() FROM ${CLICKHOUSE_DATABASE}.secret), 'an expression after a template')
(0x1F, 'the last literal')
EOF
cp "${DATA_DIR}/direct/data.values" "${DATA_DIR}/views/data.values"

echo "--- A query of a user interprets the expressions, with the access rights of the user"
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM file('${DATA_DIR}/direct/data.values', 'Values', 'k UInt64, v String') ORDER BY k
"

echo "--- So does a direct SELECT from the streaming engine: this user may read the table, but not the secret"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE file_log_direct (k UInt64, v String)
    ENGINE = FileLog('${DATA_DIR}/direct/', 'Values')
    SETTINGS handle_error_mode = 'stream';

    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.file_log_direct TO ${READER};
"
$CLICKHOUSE_CLIENT --user "${READER}" -q "
    SELECT k, v, replaceAll(_raw_record, currentDatabase() || '.', ''), extract(_error, 'Not enough privileges')
    FROM ${CLICKHOUSE_DATABASE}.file_log_direct
    ORDER BY _offset
    SETTINGS stream_like_engine_allow_direct_select = 1;
"

echo "--- The background streaming to a materialized view does not interpret the expressions at all"
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE dst (k UInt64, v String, raw Nullable(String), error Nullable(String)) ENGINE = MergeTree ORDER BY k;

    CREATE TABLE file_log_views (k UInt64, v String)
    ENGINE = FileLog('${DATA_DIR}/views/', 'Values')
    SETTINGS poll_directory_watch_events_backoff_max = 1000, handle_error_mode = 'stream';

    -- One view: \`FileLog\` starts streaming as soon as the first view is attached, so a second view could miss the records.
    CREATE MATERIALIZED VIEW mv TO dst AS
        SELECT k, v,
            if(_error IS NULL, NULL, replaceAll(_raw_record, '${CLICKHOUSE_DATABASE}.', '')) AS raw,
            if(_error IS NULL, NULL, extract(_error, 'Only literals are accepted')) AS error
        FROM file_log_views;
"

# A record that is not consumed in the background stops the whole stream in the default `handle_error_mode` of this version,
# so the records with the expressions are streamed as broken ones, with their error.
# The last record and the four broken ones tell that all of them were consumed.
for _ in $(seq 1 600); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT countIf(k = 31) >= 1 AND countIf(error IS NOT NULL) >= 4 FROM dst")" = 1 ] && break
    sleep 0.5
done

$CLICKHOUSE_CLIENT -q "
    SELECT k, v FROM dst WHERE error IS NULL ORDER BY k;
    SELECT raw, error FROM dst WHERE error IS NOT NULL ORDER BY raw;

    DROP TABLE mv SYNC;
    DROP TABLE file_log_views SYNC;
    DROP TABLE file_log_direct SYNC;
    DROP USER ${READER};
"

rm -rf "${DATA_DIR:?}"
