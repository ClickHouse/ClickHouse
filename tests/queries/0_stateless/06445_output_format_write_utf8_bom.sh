#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: checks all the formats, and needs psql

# `output_format_write_utf8_bom` writes the bytes `EF BB BF` once, at the start of the output of every text format.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

out="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_write_utf8_bom"
rm -rf "$out"
mkdir -p "$out/formats" "$out/scripts"

echo "-- every output format, without the setting (*.0) and with it (*.1)"
$CLICKHOUSE_LOCAL --query "
    SELECT format(
        '{0} INTO OUTFILE \'$out/formats/{1}.{2}\' FORMAT {1} SETTINGS output_format_write_utf8_bom = {2}, output_format_write_statistics = 0{3};',
        multiIf(
            name = 'Chart', 'SELECT 1 AS x, 2 AS y',
            name = 'GeoJSON', 'SELECT (1., 2.)::Point AS geometry',
            name = 'Prometheus', 'SELECT \'m\' AS name, 1. AS value',
            'SELECT 1 AS x, \'abc\' AS s'),
        name,
        toString(arrayJoin([0, 1])),
        name = 'Template' ? ', format_template_row_format = \'\${x:CSV};\${s:CSV}\'' : '')
    FROM system.formats
    WHERE is_output
    FORMAT TSVRaw" > "$out/formats.sql"

# Some binary formats do not support these columns.
$CLICKHOUSE_LOCAL --ignore-error --queries-file "$out/formats.sql" > /dev/null 2>&1

$CLICKHOUSE_LOCAL --query "
    CREATE TABLE outputs ENGINE = Memory AS
    SELECT
        name,
        is_tty_friendly AND name NOT IN ('RawBLOB', 'Null') AS is_text,
        groupArrayIf(content, _file = name || '.0') AS without_setting,
        groupArrayIf(content, _file = name || '.1') AS with_setting
    FROM system.formats AS formats
    LEFT JOIN file('$out/formats/*', 'RawBLOB', 'content String') AS files ON name = splitByChar('.', _file)[1]
    WHERE is_output
    GROUP BY name, is_tty_friendly;

    SELECT 'a text format without output', name FROM outputs WHERE is_text AND (empty(without_setting) OR empty(with_setting));

    -- The progress in the output of the formats *WithProgress differs from run to run.
    SELECT 'wrong output', name
    FROM outputs
    WHERE notEmpty(with_setting) AND NOT multiIf(
        NOT is_text, NOT startsWith(with_setting[1], unhex('EFBBBF')),
        name LIKE '%WithProgress', startsWith(with_setting[1], unhex('EFBBBF')) AND countSubstrings(with_setting[1], unhex('EFBBBF')) = 1,
        with_setting[1] = unhex('EFBBBF') || without_setting[1]);

    SELECT 'more than 60 text formats are checked', countIf(is_text AND notEmpty(with_setting)) > 60 FROM outputs;

    SELECT name, startsWith(with_setting[1], unhex('EFBBBF'))
    FROM outputs
    WHERE name IN ('CSV', 'TSVWithNames', 'JSON', 'JSONEachRow', 'XML', 'Values', 'Vertical', 'RowBinary', 'Native', 'RawBLOB', 'Null')
    ORDER BY is_text DESC, name"

echo "-- parallel formatting"
for parallel in 0 1; do
    $CLICKHOUSE_LOCAL --query "
        SELECT number, 'abc' AS s FROM numbers(100000) INTO OUTFILE '$out/parallel.$parallel' FORMAT CSVWithNames
        SETTINGS output_format_write_utf8_bom = 1, output_format_parallel_formatting = $parallel, max_block_size = 1000"
done
cmp "$out/parallel.0" "$out/parallel.1" && echo "equal"
head -c 11 "$out/parallel.1" | xxd -p
$CLICKHOUSE_LOCAL --query "SELECT countSubstrings(content, unhex('EFBBBF')) FROM file('$out/parallel.1', 'RawBLOB', 'content String')"

echo "-- an empty result"
$CLICKHOUSE_LOCAL --query "SELECT 1 AS x WHERE 0 FORMAT CSV SETTINGS output_format_write_utf8_bom = 1" | xxd -p
$CLICKHOUSE_LOCAL --query "SELECT 1 AS x WHERE 0 FORMAT CSVWithNames SETTINGS output_format_write_utf8_bom = 1" | xxd -p

echo "-- INTO OUTFILE with APPEND, and a compressed file"
$CLICKHOUSE_CLIENT --query "SELECT 1 INTO OUTFILE '$out/append.csv' APPEND SETTINGS output_format_write_utf8_bom = 1"
$CLICKHOUSE_CLIENT --query "SELECT 2 INTO OUTFILE '$out/append.csv' APPEND SETTINGS output_format_write_utf8_bom = 1"
xxd -p "$out/append.csv"
# Here the progress is written before the place of the prefix.
for _ in 1 2; do
    $CLICKHOUSE_CLIENT --interactive_delay 0 --query "
        SELECT sum(number) FROM numbers(1000000) INTO OUTFILE '$out/append.progress' APPEND FORMAT JSONEachRowWithProgress
        SETTINGS output_format_write_utf8_bom = 1"
done
$CLICKHOUSE_LOCAL --query "
    SELECT startsWith(content, unhex('EFBBBF')), countSubstrings(content, unhex('EFBBBF'))
    FROM file('$out/append.progress', 'RawBLOB', 'content String')"
$CLICKHOUSE_CLIENT --query "SELECT 1 INTO OUTFILE '$out/compressed.csv.gz' SETTINGS output_format_write_utf8_bom = 1"
gzip -dc "$out/compressed.csv.gz" | xxd -p

echo "-- HTTP"
$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&output_format_write_utf8_bom=1" --data-binary "SELECT 1 FORMAT CSV" | xxd -p

echo "-- HTTP, the progress is written before the prefix"
$CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&output_format_write_utf8_bom=1&interactive_delay=0" \
    --data-binary "SELECT sum(number) FROM numbers(1000000) FORMAT JSONEachRowWithProgress" > "$out/progress"
head -c 14 "$out/progress" | xxd -p
$CLICKHOUSE_LOCAL --query "SELECT countSubstrings(content, unhex('EFBBBF')) FROM file('$out/progress', 'RawBLOB', 'content String')"

echo "-- the input of an executable script"
cat > "$out/scripts/hex_input.sh" << 'SCRIPT'
#!/usr/bin/env bash
xxd -p
SCRIPT
chmod +x "$out/scripts/hex_input.sh"
cat > "$out/config.xml" << EOF_CONFIG
<clickhouse>
    <user_scripts_path>$out/scripts/</user_scripts_path>
</clickhouse>
EOF_CONFIG
$CLICKHOUSE_LOCAL --config-file="$out/config.xml" --output_format_write_utf8_bom=1 --query "
    SELECT * FROM executable('hex_input.sh', 'TabSeparated', 'input String', (SELECT 'a')) FORMAT RawBLOB"
echo

echo "-- the requests of HTTP dictionaries: by id, by key"
# The source is this server. It appends a line feed and the body of the request to the text of the query, which returns the body.
# (The mark does not break the query, because the parser skips it as a whitespace.)
source_url="${CLICKHOUSE_URL}&query=SELECT+1,hex(substringIndex(query,%27%0A%27,-2))+FROM+system.processes+WHERE+query_id%3DqueryID()+AND+1%3D"
for layout in DIRECT COMPLEX_KEY_DIRECT; do
    $CLICKHOUSE_CLIENT --query "
        CREATE DICTIONARY dict_${layout} (id UInt64, body String) PRIMARY KEY id
        SOURCE(HTTP(url '${source_url}' format 'TabSeparated'))
        LAYOUT(${layout}())
        SETTINGS(output_format_write_utf8_bom = 1)"
done
$CLICKHOUSE_CLIENT --query "SELECT dictGet('dict_DIRECT', 'body', 1::UInt64)"
$CLICKHOUSE_CLIENT --query "SELECT dictGet('dict_COMPLEX_KEY_DIRECT', 'body', tuple(1::UInt64))"
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY dict_DIRECT; DROP DICTIONARY dict_COMPLEX_KEY_DIRECT"

echo "-- COPY ... TO over the PostgreSQL protocol"
pg_user="postgresql_user_06445_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --query "
    DROP USER IF EXISTS ${pg_user};
    CREATE USER ${pg_user} IDENTIFIED WITH plaintext_password BY 'pgpass' SETTINGS output_format_write_utf8_bom = 1"
PGPASSWORD=pgpass psql --host 127.0.0.1 --port "${CLICKHOUSE_PORT_POSTGRESQL}" "${CLICKHOUSE_DATABASE}" --user "${pg_user}" \
    --no-psqlrc --quiet --command "COPY (SELECT 'a') TO STDOUT" 2>&1 | xxd -p
$CLICKHOUSE_CLIENT --query "DROP USER ${pg_user}"

rm -rf "$out"
