DROP TABLE IF EXISTS rounding_scale;
CREATE TABLE rounding_scale (s Int8) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 2;
INSERT INTO rounding_scale VALUES (-2), (-1), (0);

-- The endpoint results are 0 and 15, but the middle scale rounds 15 to 20.
SELECT s FROM rounding_scale WHERE round(toInt8(15), s) > 17 ORDER BY s;
SELECT s FROM rounding_scale WHERE roundBankers(toInt8(15), s) > 17 ORDER BY s;

-- Increasing the scale can also decrease the result.
SELECT count() FROM rounding_scale WHERE ceil(toInt8(15), s) > 17;
SELECT count() FROM rounding_scale WHERE trunc(toInt8(-15), s) < -12;

-- Controls for a varying scale with a monotonic result and for a fixed scale.
SELECT count() FROM rounding_scale WHERE floor(toInt8(-15), s) > -17;
SELECT count() FROM rounding_scale WHERE round(s, 0) < 0;

DROP TABLE rounding_scale;
