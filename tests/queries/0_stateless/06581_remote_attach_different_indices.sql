-- The data parts attached from a table of another server keep the files of the secondary indices that fit
-- the destination table, and lose the files of the other indices.

DROP TABLE IF EXISTS indices_src;
DROP TABLE IF EXISTS indices_dst;

SELECT 'identical tables with implicit indices and strict match of indices';
CREATE TABLE indices_src (x UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS add_minmax_index_for_numeric_columns = 1, enforce_index_structure_match_on_partition_manipulation = 1, index_granularity = 10;
CREATE TABLE indices_dst AS indices_src;
INSERT INTO indices_src SELECT number FROM numbers(100);
ALTER TABLE indices_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), indices_src);
SELECT count() FROM indices_dst WHERE x = 55;
-- The implicit index of the source part is kept: it skips all granules but one.
SELECT count() FROM indices_dst WHERE x = 55 SETTINGS force_data_skipping_indices = 'auto_minmax_index_x', max_rows_to_read = 10, use_skip_indexes_on_data_read = 0;
DROP TABLE indices_src;
DROP TABLE indices_dst;

-- Both layouts of the files of the indices: separate files, and the archive of small indices.
SELECT 'an index with another definition, and an index that the destination does not have';
CREATE TABLE indices_src (k UInt64, s String, INDEX i k TYPE minmax GRANULARITY 1, INDEX j s TYPE bloom_filter GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10, packed_skip_index_max_bytes = 0;
CREATE TABLE indices_dst (k UInt64, s String, INDEX i k + 1000 TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10;
INSERT INTO indices_src SELECT number, toString(number) FROM numbers(100);

ALTER TABLE indices_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), indices_src);
-- The files of index `i` of the source would skip every granule here.
SELECT count() FROM indices_dst WHERE k + 1000 = 1055;
ALTER TABLE indices_dst MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM indices_dst WHERE k + 1000 = 1055 SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 10, use_skip_indexes_on_data_read = 0;
-- An index added later must not take the files of index `j` of the source.
ALTER TABLE indices_dst ADD INDEX j s TYPE set(0) GRANULARITY 1;
SELECT count() FROM indices_dst WHERE s = '55';
DROP TABLE indices_dst;

CREATE TABLE indices_dst (k UInt64, s String, INDEX i k + 1000 TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10;
ALTER TABLE indices_dst FETCH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), indices_src);
ALTER TABLE indices_dst ATTACH PARTITION ALL;
SELECT count() FROM indices_dst WHERE k + 1000 = 1055;
DROP TABLE indices_src;
DROP TABLE indices_dst;

SELECT 'the same in the archive of small indices';
CREATE TABLE indices_src (k UInt64, s String, INDEX i k TYPE minmax GRANULARITY 1, INDEX j s TYPE bloom_filter GRANULARITY 1, INDEX l k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10, packed_skip_index_max_bytes = 1048576;
CREATE TABLE indices_dst (k UInt64, s String, INDEX i k + 1000 TYPE minmax GRANULARITY 1, INDEX l k TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 10, packed_skip_index_max_bytes = 1048576;
INSERT INTO indices_src SELECT number, toString(number) FROM numbers(100);

ALTER TABLE indices_dst ATTACH PARTITION ALL FROM remote('127.0.0.1', currentDatabase(), indices_src);
SELECT count() FROM indices_dst WHERE k + 1000 = 1055;
-- Index `l` has the same definition and is kept.
SELECT count() FROM indices_dst WHERE k = 55 SETTINGS force_data_skipping_indices = 'l', max_rows_to_read = 10, use_skip_indexes_on_data_read = 0;
ALTER TABLE indices_dst ADD INDEX j s TYPE set(0) GRANULARITY 1;
SELECT count() FROM indices_dst WHERE s = '55';
ALTER TABLE indices_dst MATERIALIZE INDEX i SETTINGS mutations_sync = 2;
SELECT count() FROM indices_dst WHERE k + 1000 = 1055 SETTINGS force_data_skipping_indices = 'i', max_rows_to_read = 10, use_skip_indexes_on_data_read = 0;
CHECK TABLE indices_dst SETTINGS check_query_single_value_result = 1;
DROP TABLE indices_src;
DROP TABLE indices_dst;
