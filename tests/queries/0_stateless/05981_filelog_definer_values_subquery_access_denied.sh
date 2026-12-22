#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A `FileLog` table with `SQL SECURITY DEFINER` evaluates the expressions of the `Values` data it consumes in the
# background with the grants of its definer, so a scalar subquery over a table the definer can't read is refused,
# while a table with `SQL SECURITY INVOKER` parses the same data without a user, where no expression is interpreted.
# The background data is parsed with the format settings of the table and the server, not the definer's settings
# profile, so a format setting on that profile, such as `format_csv_delimiter`, does not change how the data is
# parsed: the `CSV` table below splits its data on the engine's default `,`, not the definer profile's `;`.

# A user, a settings profile and a directory in `user_files` are global names, and the flaky check runs several
# copies of one test at once, so they carry the pid as well as the unique name.
NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}_$$"
USER="low_${NAME}"
PROFILE="profile_${NAME}"
DIR="${NAME}_dir"
DB="${CLICKHOUSE_DATABASE}"

rm -rf "${USER_FILES_PATH:?}/${DIR}"
mkdir -p "${USER_FILES_PATH}/${DIR}/"{definer,invoker,csv}
for kind in definer invoker; do
    printf "('user', currentUser())\n('secret', (SELECT s FROM %s.secret))\n" "${DB}" > "${USER_FILES_PATH}/${DIR}/${kind}/a.values"
done
echo "p;q,r" > "${USER_FILES_PATH}/${DIR}/csv/a.csv"

${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS ${USER};
    DROP SETTINGS PROFILE IF EXISTS ${PROFILE};
    CREATE USER ${USER};
    GRANT CREATE TABLE ON ${DB}.* TO ${USER};
    GRANT READ, WRITE ON FILE TO ${USER};
    CREATE SETTINGS PROFILE ${PROFILE} SETTINGS format_csv_delimiter = ';' TO ${USER};
    CREATE TABLE ${DB}.secret (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${DB}.secret VALUES ('TOPSECRET');"

${CLICKHOUSE_CLIENT} --user "${USER}" -q "
    CREATE TABLE ${DB}.fl_definer (k String, v String) ENGINE = FileLog('${DIR}/definer/', 'Values')
    SETTINGS handle_error_mode = 'stream' SQL SECURITY DEFINER;
    CREATE TABLE ${DB}.fl_csv (k String, v String) ENGINE = FileLog('${DIR}/csv/', 'CSV')
    SETTINGS handle_error_mode = 'stream' SQL SECURITY DEFINER;"
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE ${DB}.fl_invoker (k String, v String) ENGINE = FileLog('${DIR}/invoker/', 'Values')
    SETTINGS handle_error_mode = 'stream' SQL SECURITY INVOKER"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${DB}.dst (t String, v String, err String) ENGINE = MergeTree ORDER BY t"
for kind in definer invoker csv; do
    ${CLICKHOUSE_CLIENT} -q "
        CREATE MATERIALIZED VIEW ${DB}.mv_${kind} TO ${DB}.dst
        AS SELECT '${kind}' AS t, v, ifNull(_error, '') AS err FROM ${DB}.fl_${kind}"
done

for _ in {1..240}; do
    [ "$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM ${DB}.dst")" -ge 5 ] && break
    sleep 0.5
done

# Per table: the rows that read the secret, that were refused for the missing grant, that ran as the definer,
# that were parsed with the engine's `CSV` delimiter (`v` becomes `'r'` only if the table's default `,` applied,
# not the definer profile's `;`, which would give `'q,r'`), and that were refused for an expression in data read
# without a user.
${CLICKHOUSE_CLIENT} -q "
    SELECT
        t,
        countIf(v = 'TOPSECRET'),
        countIf(position(err, 'necessary to have the grant SELECT') > 0),
        countIf(v = '${USER}'),
        countIf(v = 'r'),
        countIf(position(err, 'Only literals are accepted') > 0)
    FROM ${DB}.dst GROUP BY t ORDER BY t"

${CLICKHOUSE_CLIENT} -q "
    DROP TABLE ${DB}.mv_definer, ${DB}.mv_invoker, ${DB}.mv_csv, ${DB}.fl_definer, ${DB}.fl_invoker, ${DB}.fl_csv SYNC;
    DROP USER ${USER};
    DROP SETTINGS PROFILE ${PROFILE};"
rm -rf "${USER_FILES_PATH:?}/${DIR}"
