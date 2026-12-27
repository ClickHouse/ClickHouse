#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: reads files of user_files through url()
# Tag no-replicated-database: creates users, grants and SQL SECURITY views

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In the body of a SQL SECURITY DEFINER or NONE view, a relative source resolves against the `url_base` and `s3_base`
# of the definer (the server for NONE), not against the ones set by the user who reads the view.

db="${CLICKHOUSE_DATABASE}"
u="${CLICKHOUSE_TEST_UNIQUE_NAME}"
definer="definer_${u}"
definer2="definer2_${u}"
reader="reader_${u}"
dir="${USER_FILES_PATH}/${u}"
benign_base="file://${dir}/benign/"
protected_base="file://${dir}/protected/"

cleanup()
{
    # A definer cannot be dropped while an object uses it, so the objects are dropped first, with SYNC.
    ${CLICKHOUSE_CLIENT} --query "
        DROP DICTIONARY IF EXISTS ${db}.d_base SYNC;
        DROP DICTIONARY IF EXISTS ${db}.d_base_none SYNC;
        DROP VIEW IF EXISTS ${db}.v_definer SYNC;
        DROP VIEW IF EXISTS ${db}.v_invoker SYNC;
        DROP VIEW IF EXISTS ${db}.v_set_definer SYNC;
        DROP VIEW IF EXISTS ${db}.v_set_none SYNC;
        DROP VIEW IF EXISTS ${db}.v_set_invoker SYNC;
        DROP USER IF EXISTS ${definer}, ${definer2}, ${reader};
    "
    rm -rf "${dir}"
}

trap cleanup EXIT
cleanup

mkdir -p "${dir}/benign" "${dir}/protected"
printf 'BENIGN_FILE\n' > "${dir}/benign/data.tsv"
printf 'PROTECTED_FILE\n' > "${dir}/protected/data.tsv"

${CLICKHOUSE_CLIENT} --query "
    CREATE USER ${definer} SETTINGS url_base = '${benign_base}';
    GRANT CREATE TEMPORARY TABLE ON *.* TO ${definer};
    GRANT READ ON FILE TO ${definer};
    CREATE USER ${definer2} SETTINGS url_base = 'http://definer.example/', s3_base = 's3://definer-bucket/';
    CREATE USER ${reader};

    CREATE VIEW ${db}.v_definer DEFINER = ${definer} SQL SECURITY DEFINER AS SELECT value FROM url('data.tsv', 'TSV', 'value String');
    CREATE VIEW ${db}.v_invoker SQL SECURITY INVOKER AS SELECT value FROM url('data.tsv', 'TSV', 'value String');
    GRANT SELECT ON ${db}.v_definer TO ${reader};
"

echo "--- DEFINER view, read by a user who may only read the view ---"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "SELECT value FROM ${db}.v_definer"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "SELECT value FROM file('${u}/protected/data.tsv', 'TSV', 'value String')" 2>&1 \
    | grep -o -m1 "ACCESS_DENIED"
${CLICKHOUSE_CLIENT} --user "${reader}" --query "SELECT value FROM ${db}.v_definer SETTINGS url_base = '${protected_base}'"

echo "--- INVOKER view: the url_base of the user who reads it applies ---"
${CLICKHOUSE_CLIENT} --query "SELECT value FROM ${db}.v_invoker SETTINGS url_base = '${protected_base}'"

echo "--- url_base and s3_base in the body of a view ---"
${CLICKHOUSE_CLIENT} --query "
    CREATE VIEW ${db}.v_set_definer DEFINER = ${definer2} SQL SECURITY DEFINER
        AS SELECT 'definer' AS kind, getSetting('url_base') AS u, getSetting('s3_base') AS s;
    CREATE VIEW ${db}.v_set_none SQL SECURITY NONE
        AS SELECT 'none' AS kind, getSetting('url_base') AS u, getSetting('s3_base') AS s;
    CREATE VIEW ${db}.v_set_invoker SQL SECURITY INVOKER
        AS SELECT 'invoker' AS kind, getSetting('url_base') AS u, getSetting('s3_base') AS s;
"
for view in v_set_definer v_set_none v_set_invoker
do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT kind, concat('[', u, ']'), concat('[', s, ']') FROM ${db}.${view}
        SETTINGS url_base = 'http://invoker.example/', s3_base = 's3://invoker-bucket/'"
done

echo "--- a dictionary keeps the url_base and s3_base of its own SETTINGS ---"
definition="(k UInt64, u String, s String) PRIMARY KEY k
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS k, getSetting(''url_base'') AS u, getSetting(''s3_base'') AS s'))
    LAYOUT(DIRECT())
    SETTINGS(url_base = 'http://dictionary.example/', s3_base = 's3://dictionary-bucket/')"
${CLICKHOUSE_CLIENT} --query "
    CREATE DICTIONARY ${db}.d_base ${definition} DEFINER = ${definer2} SQL SECURITY DEFINER;
    CREATE DICTIONARY ${db}.d_base_none ${definition} SQL SECURITY NONE;
"
for dictionary in d_base d_base_none
do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT '${dictionary}', dictGet('${db}.${dictionary}', 'u', toUInt64(1)), dictGet('${db}.${dictionary}', 's', toUInt64(1))"
done
