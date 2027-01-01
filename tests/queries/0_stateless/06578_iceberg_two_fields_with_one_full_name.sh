#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: IcebergLocal needs USE_AVRO.

# The field `c` of a struct `s` and a column `s.c` have one full name, which Iceberg does not allow: `CREATE` and `ALTER` refuse such
# a schema. A table that already has it can still be read, written and altered.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${DIR}"
trap 'rm -rf "${DIR}"' EXIT
mkdir -p "${DIR}"

# Runs all queries. For the expected exception, prints its error code and the full name. A query must be on one line.
run()
{
    ${CLICKHOUSE_LOCAL} --allow_insert_into_iceberg=1 --ignore-error --query "$1" 2>&1 | sed -E \
        -e '/^Received exception:$/d' \
        -e '/^\(query: .*\)$/d' \
        -e "s/^Code: .* would be invalid: (several fields have the full name '[^']*'), .*\((.*)\)$/\2: \1/"
}

run "
    SELECT '-- CREATE is refused';
    CREATE TABLE refused_1 (s Tuple(c Nullable(Int32)), \`s.c\` Nullable(Int32)) ENGINE = IcebergLocal('${DIR}/refused_1/');
    CREATE TABLE refused_2 (\`s.c\` Nullable(Int32), s Tuple(c Nullable(Int32))) ENGINE = IcebergLocal('${DIR}/refused_2/');
    CREATE TABLE refused_3 (s Tuple(\`a.b\` Tuple(x Int32), a Tuple(b Tuple(x Int32)))) ENGINE = IcebergLocal('${DIR}/refused_3/');
    CREATE TABLE refused_4 (a Array(Int32), \`a.element\` Int32) ENGINE = IcebergLocal('${DIR}/refused_4/');
    CREATE TABLE refused_5 (m Map(String, Int32), \`m.key\` String) ENGINE = IcebergLocal('${DIR}/refused_5/');
    SHOW TABLES;

    SELECT '-- CREATE is accepted: the full names are different';
    CREATE TABLE struct_in_list (a Array(Tuple(b Int32)), \`a.b\` Int32) ENGINE = IcebergLocal('${DIR}/struct_in_list/');
    INSERT INTO struct_in_list VALUES ([tuple(1)], 2);
    SELECT * FROM struct_in_list;
    CREATE TABLE nested (n Nested(a Int32, b Int32)) ENGINE = IcebergLocal('${DIR}/nested/');
    INSERT INTO nested VALUES ([1], [2]);
    SELECT * FROM nested;
    CREATE TABLE other_field (s Tuple(x Int32), \`s.y\` Int32) ENGINE = IcebergLocal('${DIR}/other_field/');
    INSERT INTO other_field VALUES (tuple(1), 2);
    SELECT * FROM other_field;

    SELECT '-- ADD COLUMN is refused, the table does not change';
    CREATE TABLE t_add (id Int32, s Tuple(c Nullable(Int32))) ENGINE = IcebergLocal('${DIR}/t_add/');
    INSERT INTO t_add VALUES (1, tuple(10));
    ALTER TABLE t_add ADD COLUMN \`s.c\` Nullable(Int32);
    SELECT * FROM t_add FORMAT TSVWithNamesAndTypes;
    ALTER TABLE t_add ADD COLUMN \`s.d\` Nullable(Int32);
    SELECT * FROM t_add FORMAT TSVWithNames;

    SELECT '-- RENAME COLUMN is refused, the table does not change';
    CREATE TABLE t_rename (\`s.c\` Nullable(Int32), r Tuple(c Nullable(Int32))) ENGINE = IcebergLocal('${DIR}/t_rename/');
    INSERT INTO t_rename VALUES (1, tuple(10));
    ALTER TABLE t_rename RENAME COLUMN r TO s;
    SELECT * FROM t_rename FORMAT TSVWithNames;

    CREATE TABLE existing (id Int32, s Tuple(c Nullable(Int32)), column_to_rename Nullable(Int32)) ENGINE = IcebergLocal('${DIR}/existing/');
"
echo "-- a refused CREATE writes nothing"
find "${DIR}" -path '*refused*' -name '*.json'

# Gives the table `existing` the schema that older versions accepted.
sed -i 's/"column_to_rename"/"s.c"/' "${DIR}/existing/metadata/v1.metadata.json"

run "
    SELECT '-- a table that already has such a schema';
    CREATE TABLE IF NOT EXISTS existing (id Int32, s Tuple(c Nullable(Int32)), \`s.c\` Nullable(Int32)) ENGINE = IcebergLocal('${DIR}/existing/');
    INSERT INTO existing VALUES (1, tuple(10), 20);
    SELECT * FROM existing FORMAT TSVWithNames;
    ALTER TABLE existing ADD COLUMN z Nullable(Int32);
    ALTER TABLE existing RENAME COLUMN z TO y;
    SELECT * FROM existing FORMAT TSVWithNames;
    ALTER TABLE existing DROP COLUMN \`s.c\`;
    SELECT * FROM existing FORMAT TSVWithNames;
    ALTER TABLE existing ADD COLUMN \`s.c\` Nullable(Int32);
    SELECT * FROM existing FORMAT TSVWithNames;
"
