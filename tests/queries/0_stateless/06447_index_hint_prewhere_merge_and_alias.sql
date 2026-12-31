-- An `indexHint` in `PREWHERE` selects the granules of its predicate also over a `Merge` table and over an `ALIAS`
-- column. Its columns are named as those of the `PREWHERE` around it, which index analysis finds in the table. The
-- query reads the granules with `k < 300`, three of 128 rows in one part and a few more if the rows are in several parts,
-- instead of all 10000 rows.

DROP TABLE IF EXISTS t_hint_prewhere;
DROP TABLE IF EXISTS m_hint_prewhere;

CREATE TABLE t_hint_prewhere (k UInt64, a UInt64 ALIAS k + 1) ENGINE = MergeTree ORDER BY k
SETTINGS index_granularity = 128, index_granularity_bytes = '10Mi';
INSERT INTO t_hint_prewhere SELECT number FROM numbers(10000);
CREATE TABLE m_hint_prewhere AS t_hint_prewhere ENGINE = Merge(currentDatabase(), '^t_hint_prewhere$');

SELECT uniqExact(k) BETWEEN 300 AND 1000 FROM t_hint_prewhere PREWHERE indexHint(k < 300);
SELECT uniqExact(k) BETWEEN 300 AND 1000 FROM m_hint_prewhere PREWHERE indexHint(k < 300);
SELECT uniqExact(k) BETWEEN 300 AND 1000 FROM t_hint_prewhere PREWHERE indexHint(a < 300);

DROP TABLE m_hint_prewhere;
DROP TABLE t_hint_prewhere;
