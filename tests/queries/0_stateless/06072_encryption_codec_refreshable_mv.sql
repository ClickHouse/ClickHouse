-- Tags: no-fasttest, no-replicated-database, log-engine
-- Tag no-fasttest: the encryption codecs depend on OpenSSL
-- Tag no-replicated-database: a Replicated database refuses a refreshable materialized view without APPEND over a non-replicated table
-- Tag log-engine: the test is about StripeLog, so it must not be replaced with MergeTree

-- The inner table of a refreshable materialized view refuses the encryption codecs when its engine does not apply column codecs.
CREATE TABLE t_mt (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = MergeTree ORDER BY k;
CREATE MATERIALIZED VIEW t_rmv REFRESH EVERY 1 YEAR (k UInt64, s String CODEC(AES_128_GCM_SIV)) ENGINE = StripeLog EMPTY AS SELECT k, s FROM t_mt; -- { serverError ILLEGAL_COLUMN }
DROP TABLE t_mt;
