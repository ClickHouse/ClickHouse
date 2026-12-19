-- Tags: no-parallel, no-fasttest, no-random-detach
-- no-parallel, no-fasttest: the index mark cache, its metrics and the fail point are server-global.
-- no-random-detach: while the fail point is enabled, attaching `tab` back after a reattach fails on its text index, and the table is lost.

-- Dropping a table evicts the marks of its text indexes with a `preprocessor` and a `postprocessor` from the index mark cache.

DROP TABLE IF EXISTS tab SYNC;

CREATE TABLE tab
(
    id UInt64,
    s String,
    t String,
    INDEX idx_pre s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)) GRANULARITY 1,
    INDEX idx_post t TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(t)) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY id
SETTINGS min_bytes_for_wide_part = 0, index_granularity = 1024,
         add_minmax_index_for_numeric_columns = 0, add_minmax_index_for_string_columns = 0;

INSERT INTO tab SELECT number, concat('Foo ', toString(number)), concat('Bar ', toString(number)) FROM numbers(20000);

SYSTEM DROP INDEX MARK CACHE;
SELECT 'empty', value FROM system.metrics WHERE metric = 'IndexMarkCacheFiles';

SYSTEM PREWARM MARK CACHE tab;
SELECT 'prewarmed', value > 0 FROM system.metrics WHERE metric = 'IndexMarkCacheFiles';

-- Eviction must not build the indexes: analysis of the `preprocessor` fails, as it does after the global context shutdown.
SYSTEM ENABLE FAILPOINT text_index_preprocessor_analysis_throw;
DROP TABLE tab SYNC;
SYSTEM DISABLE FAILPOINT text_index_preprocessor_analysis_throw;
SELECT 'dropped', value FROM system.metrics WHERE metric = 'IndexMarkCacheFiles';
