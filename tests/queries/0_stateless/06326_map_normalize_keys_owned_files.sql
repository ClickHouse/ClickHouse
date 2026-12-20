-- Tags: no-replicated-database
-- Tag no-replicated-database: CREATE CLONE AS is not supported with Replicated databases.

SET mutations_sync = 2;
SET optimize_functions_to_subcolumns = 1;
SET check_query_single_value_result = 1;

CREATE TABLE owners (id UInt64, m Map(String, UInt64), untouched String)
ENGINE = MergeTree ORDER BY id
SETTINGS map_normalize_keys = 1, replace_long_file_name_to_hash = 1, serialization_info_version = 'with_types',
         min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0, index_granularity = 2;
INSERT INTO owners SELECT number, map('old', number + 1), 'unchanged' FROM numbers(8);
CREATE TABLE snapshot CLONE AS owners;

ALTER TABLE owners UPDATE m = map('new', id + 10) WHERE 1;
SELECT sum(m['new']), sum(m['old']) FROM owners;
-- A clone keeps the original part alive across a column-only mutation.
SELECT sum(m['new']), sum(m['old']) FROM snapshot;
CHECK TABLE snapshot;

ALTER TABLE owners RENAME COLUMN m TO renamed;
SELECT sum(renamed['new']), sum(mapContains(renamed, 'new')) FROM owners;
CHECK TABLE owners;
ALTER TABLE owners DROP COLUMN renamed;
ALTER TABLE owners ADD COLUMN renamed Map(String, UInt64) DEFAULT map('after', id);
SELECT sum(renamed['after']), sum(renamed['new']) FROM owners;
CHECK TABLE owners;
DROP TABLE owners;
DROP TABLE snapshot;
