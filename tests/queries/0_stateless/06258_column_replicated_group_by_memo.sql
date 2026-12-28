-- `GROUP BY` caches lookups by position in each block. The three blocks grow and then shrink.
-- Each key occurs in two blocks with different payloads, so reusing a stale lookup changes the result.
SET enable_lazy_columns_replication = 1, query_plan_lift_up_array_join = 0;
SET max_threads = 1, max_block_size = 1024, enable_adaptive_aggregator = 0;
SET max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0;

DROP TABLE IF EXISTS t;
CREATE TABLE t (n UInt64, s String, l String) ENGINE = Memory;
INSERT INTO t SELECT number, toString(number), 'first' FROM numbers(64);
INSERT INTO t SELECT number, toString(number % 96), if(number < 96, 'first', 'second') FROM numbers(64, 96);
INSERT INTO t SELECT number, toString(number % 96), 'second' FROM numbers(160, 32);

-- Cache aggregate states and set membership across repeated rows. A lone `count` updates the table directly.
SELECT count(), sum(cityHash64(s, m, c)) FROM (SELECT s, max(l) AS m, count() AS c FROM t ARRAY JOIN range(3) AS r GROUP BY s);
SELECT count(), sum(cityHash64(s)) FROM (SELECT s FROM t ARRAY JOIN range(3) AS r GROUP BY s);
SELECT count(), sum(cityHash64(s, c)) FROM (SELECT s, count() AS c FROM t ARRAY JOIN range(3) AS r GROUP BY s);

-- After the first block exceeds the limit, `findKey` must reject the new keys and update the retained ones.
SELECT count() BETWEEN 1 AND 95, countIf(c != 6 OR m != 'second')
FROM (SELECT s, max(l) AS m, count() AS c FROM t ARRAY JOIN range(3) AS r GROUP BY s)
SETTINGS max_rows_to_group_by = 16, group_by_overflow_mode = 'any';

-- A nullable `LowCardinality` key uses the same cache with the NULL key at position 0 of its dictionary.
SELECT count(), sum(cityHash64(k, c, m)) FROM (
    SELECT toLowCardinality(if(n % 5 = 0, NULL, toString(n % 50))) AS k, count() AS c, max(n) AS m FROM t GROUP BY k);

DROP TABLE t;
