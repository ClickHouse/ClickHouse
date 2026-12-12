-- `TTL GROUP BY` aggregates the expired rows by dictionary index, so the result key column shares the dictionary
-- of the part, which also holds the keys of the rows that are not expired. `SET` expressions must not be evaluated
-- on them: `space(1000001)` throws `TOO_LARGE_STRING_SIZE`.

SET allow_suspicious_low_cardinality_types = 1;

DROP TABLE IF EXISTS ttl_lc_single_dictionary;

CREATE TABLE ttl_lc_single_dictionary (k LowCardinality(UInt64), ts DateTime, x UInt64)
ENGINE = MergeTree ORDER BY (k, ts)
SETTINGS min_rows_for_wide_part = 0, min_bytes_for_wide_part = 0;

INSERT INTO ttl_lc_single_dictionary
SETTINGS low_cardinality_use_single_dictionary_for_part = 1
VALUES (3, '2000-01-01 00:00:00', 1), (3, '2000-01-02 00:00:00', 2), (1000001, '2100-01-01 00:00:00', 2);

ALTER TABLE ttl_lc_single_dictionary MODIFY TTL ts GROUP BY k SET x = length(space(k)) + sum(x) SETTINGS mutations_sync = 2;

SELECT k, x FROM ttl_lc_single_dictionary ORDER BY k;

DROP TABLE ttl_lc_single_dictionary;
