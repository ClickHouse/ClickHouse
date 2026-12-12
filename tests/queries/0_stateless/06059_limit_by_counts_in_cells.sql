-- `LIMIT BY` counts the rows of every group in the cell of its key in the hash table. The lookups bypass the
-- cache that the hash methods keep for consecutive equal keys, because a hit of that cache returns a copy of
-- the cell, which would count the rows of a run in the copy. The keys come in runs of five equal values, and
-- the window of every group spans two runs. One stream keeps the input order, so the reference holds the
-- exact rows of every group.

SET max_threads = 1, max_block_size = 1000;
-- Spilling may keep other rows of a group, so the queries that check the exact rows do not spill.
SET max_bytes_before_external_limit_by = 0, max_bytes_ratio_before_external_limit_by = 0;

CREATE TABLE limit_by_runs
(
    n UInt64, k8 UInt8, k64 UInt64, s String, fs FixedString(2), a UInt64, b UInt64, arr Array(UInt64),
    nk Nullable(UInt64), lc LowCardinality(String), lc2 LowCardinality(String)
)
ENGINE = Memory;

INSERT INTO limit_by_runs SELECT
    number, r, r, toString(r), toFixedString(toString(r), 2), r, r % 7, [r], if(r % 10 = 0, NULL, r), toString(r), toString(r % 7)
FROM (SELECT number, intDiv(number, 5) % 100 AS r FROM numbers(10000));

-- Every family of hash methods: a number of one byte, a number, a string, a fixed string, two numbers, a
-- serialized key, and a `Nullable` key, whose `NULL` group has a cell of its own.
SELECT 'UInt8', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY k8);
SELECT 'UInt64', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY k64);
SELECT 'String', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY s);
SELECT 'FixedString', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY fs);
SELECT 'two numbers', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY a, b);
SELECT 'Array', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY arr);
SELECT 'Nullable', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY nk);

-- The methods of `LowCardinality` keys cache the cells of the dictionary entries, one key or several, so
-- these keys count by group index.
SELECT 'LowCardinality', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY lc);
SELECT 'two LowCardinality', count(), sum(cityHash64(n)) FROM (SELECT n FROM limit_by_runs LIMIT 4 OFFSET 3 BY lc, lc2);

DROP TABLE limit_by_runs;
