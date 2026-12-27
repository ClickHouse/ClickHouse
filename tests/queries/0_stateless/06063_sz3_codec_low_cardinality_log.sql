-- Tags: no-fasttest, log-engine
-- no-fasttest: needs sz3 library

-- Test that a LowCardinality column of a Log or TinyLog table cannot be compressed by a lossy codec like SZ3, as in MergeTree.

SET enable_sz3_codec = 1, allow_suspicious_low_cardinality_types = 1;
-- skip the "float codec on a non-float column" sanity check, which is not what is tested here
SET allow_suspicious_codecs = 1;

DROP TABLE IF EXISTS tab;

CREATE TABLE tab (x LowCardinality(Float64) CODEC(FirstApplicable(SZ3('ALGO_LORENZO_REG', 'ABS', 0.001), ZSTD))) ENGINE = TinyLog; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (x LowCardinality(Float64) CODEC(FirstApplicable(SZ3('ALGO_LORENZO_REG', 'ABS', 0.001), ZSTD))) ENGINE = Log; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (x LowCardinality(Float64) CODEC(SZ3)) ENGINE = TinyLog; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (x Array(LowCardinality(Float32)) CODEC(FirstApplicable(SZ3, ZSTD))) ENGINE = Log; -- { serverError BAD_ARGUMENTS }
CREATE TABLE tab (x Tuple(a LowCardinality(Float64), b Float64) CODEC(SZ3)) ENGINE = TinyLog; -- { serverError BAD_ARGUMENTS }

-- A lossless codec on LowCardinality, a lossy codec on Float64 and on an EPHEMERAL column are allowed
CREATE TABLE tab (x LowCardinality(Float64) CODEC(ZSTD), y Float64 CODEC(FirstApplicable(SZ3, ZSTD)), e LowCardinality(Float64) EPHEMERAL 0 CODEC(SZ3)) ENGINE = TinyLog;
INSERT INTO tab (x, y) SELECT number % 10, number FROM numbers(1000);
SELECT count(), uniqExact(x) FROM tab;
DROP TABLE tab;
