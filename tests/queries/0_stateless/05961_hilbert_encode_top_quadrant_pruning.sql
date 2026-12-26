-- Primary key analysis over a `hilbertEncode` range that reaches the last quadrant of the 64-bit curve
-- must not overflow when computing the end of that quadrant.

DROP TABLE IF EXISTS t_hilbert_top_quadrant;

CREATE TABLE t_hilbert_top_quadrant (x UInt32, y UInt32)
ENGINE = MergeTree ORDER BY hilbertEncode(x, y)
SETTINGS index_granularity = 1;

INSERT INTO t_hilbert_top_quadrant VALUES (0, 0), (4294967295, 0), (0, 4294967295), (4294967295, 4294967295);

SELECT hex(min(hilbertEncode(x, y))), hex(max(hilbertEncode(x, y))) FROM t_hilbert_top_quadrant;
SELECT count() FROM t_hilbert_top_quadrant WHERE x < 10 AND y < 10;
SELECT count() FROM t_hilbert_top_quadrant WHERE x > 4294967285 AND y < 10;
SELECT count() FROM t_hilbert_top_quadrant WHERE x > 4294967285 AND y > 4294967285;
SELECT count() FROM t_hilbert_top_quadrant WHERE x >= 0 AND y >= 0;

DROP TABLE t_hilbert_top_quadrant;
