#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RESTORE under a new name renames the dictionary of `assignCentroid`, unless the definition also reads that literal,
# or a column named like its text, as a plain string.
$CLICKHOUSE_CLIENT -m -q "
CREATE DICTIONARY d (cid UInt64, vec Array(Float32))
PRIMARY KEY cid SOURCE(CLICKHOUSE(QUERY 'SELECT 1::UInt64, [1.0]::Array(Float32)')) LAYOUT(FLAT()) LIFETIME(0);

CREATE VIEW v_unread_alias AS SELECT assignCentroid([1.0], '$CLICKHOUSE_DATABASE.d' AS s) AS c;
CREATE VIEW v_read_alias AS SELECT s = '$CLICKHOUSE_DATABASE.d' FROM (SELECT assignCentroid([1.0], '$CLICKHOUSE_DATABASE.d' AS \`'label'\`) AS c, \`'label'\` AS s);
CREATE VIEW v_text_as_name AS SELECT ignore(assignCentroid([1.0], '$CLICKHOUSE_DATABASE.d')) AS c, \`'$CLICKHOUSE_DATABASE.d'\` AS s FROM (SELECT 'column' AS \`'$CLICKHOUSE_DATABASE.d'\`);

BACKUP VIEW v_unread_alias, VIEW v_read_alias, VIEW v_text_as_name, DICTIONARY d TO Memory('b') FORMAT Null;
RESTORE VIEW v_unread_alias AS v_unread_alias_restored, VIEW v_read_alias AS v_read_alias_restored, VIEW v_text_as_name AS v_text_as_name_restored,
DICTIONARY d AS d_restored FROM Memory('b') FORMAT Null;

SELECT countSubstrings(create_table_query, '''$CLICKHOUSE_DATABASE.d_restored'' AS s') FROM system.tables WHERE database = currentDatabase() AND name = 'v_unread_alias_restored';
SELECT * FROM v_read_alias_restored;
SELECT * FROM v_text_as_name_restored;

DROP VIEW v_unread_alias;
DROP VIEW v_unread_alias_restored;
DROP VIEW v_read_alias;
DROP VIEW v_read_alias_restored;
DROP VIEW v_text_as_name;
DROP VIEW v_text_as_name_restored;
DROP DICTIONARY d;
DROP DICTIONARY d_restored;
"
