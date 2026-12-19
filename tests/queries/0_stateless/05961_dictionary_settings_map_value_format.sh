#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The value of a setting can be a map (`additional_table_filters = {'t':'k = 1'}`). The `SETTINGS` of a
# dictionary and the keys of a named collection are read by the same parser as `SET`, but they were written
# back as `[('t', 'k = 1')]`, which no parser accepts. A dictionary with such a setting was created, and
# after that `SHOW CREATE DICTIONARY` and `ATTACH` failed with `SYNTAX_ERROR`, and so did the next start of
# the server. `CREATE NAMED COLLECTION` with such a value was refused with a `SYNTAX_ERROR` at a `[` that
# is not in the query.

echo "--- the formatted query is parseable, and the format is stable"
$CLICKHOUSE_CLIENT <<'SQL'
SELECT formatQuerySingleLine($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(x = {'a':'b'})$$) AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;
SELECT formatQuerySingleLine($$CREATE DICTIONARY d (k UInt64) PRIMARY KEY k SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(max_threads = 2, x = {'a':'b', 'c':'it''s'}, y = {}, format_csv_delimiter = ';')$$) AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;
SELECT formatQuerySingleLine($$CREATE NAMED COLLECTION c AS a = {'k':'v'}, b = 'x', n = 1 NOT OVERRIDABLE$$) AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;
SELECT formatQuerySingleLine($$ALTER NAMED COLLECTION c SET a = {'k':'v', 'k2':'v2'}, b = 2 DELETE d$$) AS f, formatQuerySingleLine(f) = f FORMAT TSVRaw;
SQL

# The key of `additional_table_filters` has to name the table with its database to be applied to the
# query of the dictionary, so the name of the database is replaced in the output.
$CLICKHOUSE_CLIENT --query "
CREATE TABLE dsrc (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
INSERT INTO dsrc VALUES (1, 'one'), (2, 'two');

CREATE DICTIONARY dict_map_setting (k UInt64, v String) PRIMARY KEY k
SOURCE(CLICKHOUSE(TABLE 'dsrc')) LAYOUT(FLAT()) LIFETIME(0)
SETTINGS(additional_table_filters = {'${CLICKHOUSE_DATABASE}.dsrc':'k = 1'});

SELECT '--- the definition of the dictionary';
SHOW CREATE DICTIONARY dict_map_setting FORMAT TSVRaw;

SELECT '--- the setting is applied when the dictionary is loaded: the row with the key 2 is filtered out';
SELECT dictGet('dict_map_setting', 'v', toUInt64(1)), dictHas('dict_map_setting', toUInt64(2));

SELECT '--- the stored definition is read again';
DETACH DICTIONARY dict_map_setting;
ATTACH DICTIONARY dict_map_setting;
SELECT dictGet('dict_map_setting', 'v', toUInt64(1)), dictHas('dict_map_setting', toUInt64(2));

DROP DICTIONARY dict_map_setting;
DROP TABLE dsrc;
" | sed "s/${CLICKHOUSE_DATABASE}/db/g"

# The values of a named collection are hidden in `system.named_collections`: the query shows that the
# collection was stored and altered.
NC_NAME="nc_map_value_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
DROP NAMED COLLECTION IF EXISTS ${NC_NAME};

SELECT '--- a named collection';
CREATE NAMED COLLECTION ${NC_NAME} AS a = {'k':'v'}, b = 'x';
ALTER NAMED COLLECTION ${NC_NAME} SET c = {'k2':'v2'} DELETE b;
SELECT create_query FROM system.named_collections WHERE name = '${NC_NAME}';

DROP NAMED COLLECTION ${NC_NAME};
" | sed "s/${NC_NAME}/nc/g"
