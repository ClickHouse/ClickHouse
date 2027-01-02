#!/usr/bin/env bash

# Under `uuid_type_version = 2`, a bare `UUID` means `UUID2` also in the occurrence of a repeated setting or a repeated
# `structure` override that takes effect: the last one.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Named collections are server-wide, so the name is unique for each run of the test.
NC="nc_uuid2_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --multiquery <<EOF
SET enable_time_series_table = 1;
SET uuid_type_version = 2;

SELECT 'repeated expression setting of TimeSeries';
CREATE TABLE ts_repeated ENGINE = TimeSeries
SETTINGS samples_partition_by = 'tuple(id)', samples_partition_by = 'CAST(tupleElement(id, 2), \'UUID\')';
SELECT partition_key FROM system.tables WHERE database = currentDatabase() AND name LIKE '.inner_id.samples.%';
DROP TABLE ts_repeated;


SELECT 'repeated id_type of TimeSeries';
CREATE TABLE ts_id_single ENGINE = TimeSeries SETTINGS version = 9, id_type = 'UUID', id_generator = 'reinterpretAsUUID(sipHash128(metric_name, all_tags))';
CREATE TABLE ts_id_repeated ENGINE = TimeSeries SETTINGS version = 9, id_type = 'UInt128', id_type = 'UUID', id_generator = 'reinterpretAsUUID(sipHash128(metric_name, all_tags))';
SELECT t.name, c.type
FROM system.tables AS t
INNER JOIN system.columns AS c ON c.database = t.database AND c.table = '.inner_id.tags.' || toString(t.uuid)
WHERE t.database = currentDatabase() AND t.name IN ('ts_id_single', 'ts_id_repeated') AND c.name = 'id'
ORDER BY t.name;
DROP TABLE ts_id_single;
DROP TABLE ts_id_repeated;

SELECT 'repeated structure override of a named collection';
DROP NAMED COLLECTION IF EXISTS ${NC};
CREATE NAMED COLLECTION ${NC} AS url = 'http://127.0.0.1:1/nothing', format = 'CSV';
CREATE VIEW v_single AS SELECT * FROM url(${NC}, structure = 'u UUID');
CREATE VIEW v_duplicate AS SELECT * FROM url(${NC}, structure = 'u String', structure = 'u UUID');
SELECT table, type FROM system.columns
WHERE database = currentDatabase() AND table IN ('v_single', 'v_duplicate')
ORDER BY table;
DROP VIEW v_single;
DROP VIEW v_duplicate;
DROP NAMED COLLECTION ${NC};
EOF
