-- Tags: no-replicated-database

-- estimateCompressionRatio must reject a codec whose enable setting is disabled, like a column definition does.

SET enable_wallaby_codec = 0, enable_zxc_codec = 0;

SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('wallaby', 65536)(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Delta, ZXC')(number) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('FirstApplicable(Wallaby, ZSTD)')(toFloat64(number)) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatioIf('Wallaby')(toFloat64(number), number % 2 = 0) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatioState('Wallaby')(toFloat64(number)) FROM numbers(1000) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) OVER () FROM numbers(10) FORMAT Null; -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby (s AggregateFunction(estimateCompressionRatio('Wallaby'), Float64)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
SELECT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [toFloat64(1), toFloat64(2), toFloat64(3)]); -- { serverError BAD_ARGUMENTS }
SELECT arrayReduceInRanges('estimateCompressionRatio(\'Wallaby\')', [(1, 3)], [toFloat64(1), toFloat64(2), toFloat64(3)]); -- { serverError BAD_ARGUMENTS }
SELECT initializeAggregation('estimateCompressionRatioState(\'Wallaby\')', toFloat64(number)) FROM numbers(10) FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatioTuple('Wallaby')(tuple(toFloat64(number))) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT arrayReduce('estimateCompressionRatioTuple(\'Wallaby\')', [tuple(toFloat64(1)), tuple(toFloat64(2))]); -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby_tuple (s AggregateFunction(estimateCompressionRatioTuple('Wallaby'), Tuple(Float64))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
DESC format(TSV, 's AggregateFunction(estimateCompressionRatio(\'Wallaby\'), Float64)', ''); -- { serverError BAD_ARGUMENTS }

-- Codecs without an enable setting and the default codec are not affected.
SELECT estimateCompressionRatio('ZSTD')(number) > 1, estimateCompressionRatio('Delta, LZ4')(number) > 1, estimateCompressionRatio(number) > 1 FROM numbers(1000);
SELECT estimateCompressionRatio('FirstApplicable(FPC, ZSTD)')(toFloat64(number)) > 1 FROM numbers(1000);

SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) > 1 FROM numbers(1000) SETTINGS enable_wallaby_codec = 1;
SELECT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [toFloat64(1), toFloat64(2), toFloat64(3)]) > 0 SETTINGS enable_wallaby_codec = 1;
SELECT estimateCompressionRatio('Delta, ZXC')(number) > 1 FROM numbers(1000) SETTINGS enable_zxc_codec = 1;
SELECT estimateCompressionRatio('FirstApplicable(Wallaby, ZSTD)')(toFloat64(number)) > 1 FROM numbers(1000) SETTINGS enable_wallaby_codec = 1;

-- The settings of the query scope that uses the aggregate are honoured, not those of the outer query.
SELECT ratio > 1 FROM (SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) AS ratio FROM numbers(1000) SETTINGS enable_wallaby_codec = 1) SETTINGS enable_wallaby_codec = 0;
SELECT ratio > 1 FROM (SELECT estimateCompressionRatio('Wallaby')(toFloat64(number)) AS ratio FROM numbers(1000) SETTINGS enable_wallaby_codec = 0) SETTINGS enable_wallaby_codec = 1; -- { serverError BAD_ARGUMENTS }

-- Already stored states stay readable when the codec is disabled.
DROP TABLE IF EXISTS estimate_wallaby_states;
CREATE TABLE estimate_wallaby_states (s Dynamic) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO estimate_wallaby_states SELECT estimateCompressionRatioState('Wallaby')(toFloat64(number)) FROM numbers(1000) SETTINGS enable_wallaby_codec = 1;
SELECT dynamicType(s) FROM estimate_wallaby_states;
DROP TABLE estimate_wallaby_states;

-- A table defined over a table function with an estimator state column is created with the codec enabled and stays usable after it is disabled.
DROP TABLE IF EXISTS estimate_wallaby_null;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_null AS null('s AggregateFunction(estimateCompressionRatio(\'Wallaby\'), Float64)');
SET enable_wallaby_codec = 0;
SELECT count() FROM estimate_wallaby_null;
DROP TABLE estimate_wallaby_null;

DROP TABLE IF EXISTS estimate_wallaby_file;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_file AS file('06017_estimate_wallaby.tsv', TSV, 's AggregateFunction(estimateCompressionRatio(\'Wallaby\'), Float64)');
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_file;
ATTACH TABLE estimate_wallaby_file;
DROP TABLE estimate_wallaby_file;

DROP TABLE IF EXISTS estimate_wallaby_key;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_key (x Float64) ENGINE = MergeTree ORDER BY toUInt64(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]));
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_key;
ATTACH TABLE estimate_wallaby_key;
DROP TABLE estimate_wallaby_key;

-- TTL ... GROUP BY with an estimator is created and reloaded.
DROP TABLE IF EXISTS estimate_wallaby_ttl;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_ttl (d Date, k UInt8, x Float64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY GROUP BY k SET x = estimateCompressionRatio('Wallaby')(x);
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_ttl;
ATTACH TABLE estimate_wallaby_ttl;
DROP TABLE estimate_wallaby_ttl;

-- An unrelated ALTER does not recheck the existing defaults.
DROP TABLE IF EXISTS estimate_wallaby_alter;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_alter (x Float64, r Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
ALTER TABLE estimate_wallaby_alter ADD COLUMN y UInt8;
DROP TABLE estimate_wallaby_alter;

-- A stored values table with an estimator in its arguments is reattached.
-- A new `CREATE TABLE ... AS values(...)` is not supported: the values tables of this test are defined by a full `ATTACH`,
-- which needs no `UUID` in an `Ordinary` database.
SET allow_deprecated_database_ordinary = 1;
DROP DATABASE IF EXISTS {CLICKHOUSE_DATABASE_1:Identifier};
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Ordinary;
SET enable_wallaby_codec = 1;
-- A full `ATTACH` logs that it is not recommended.
SET send_logs_level = 'fatal';
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values (c1 AggregateFunction(estimateCompressionRatio('Wallaby'), Float64)) AS values(initializeAggregation('estimateCompressionRatioState(\'Wallaby\')', toFloat64(1)));
SET enable_wallaby_codec = 0;
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values;
DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values;

-- Merging stored states does not run the codec.
DROP TABLE IF EXISTS estimate_wallaby_merge;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_merge (s AggregateFunction(estimateCompressionRatio('Wallaby'), Float64)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO estimate_wallaby_merge SELECT estimateCompressionRatioState('Wallaby')(toFloat64(number)) FROM numbers(1000);
SET enable_wallaby_codec = 0;
SELECT estimateCompressionRatioMerge('Wallaby')(s) > 1 FROM estimate_wallaby_merge;
SELECT arrayReduce('estimateCompressionRatioMerge(\'Wallaby\')', groupArray(s)) > 1 FROM estimate_wallaby_merge;
DROP TABLE estimate_wallaby_merge;

-- A projection with an estimator is created and reloaded.
DROP TABLE IF EXISTS estimate_wallaby_projection;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_projection (x Float64, PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x))) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_projection;
ATTACH TABLE estimate_wallaby_projection;
DROP TABLE estimate_wallaby_projection;

-- An insert into a table with an estimator projection does not recheck the stored projection.
DROP TABLE IF EXISTS estimate_wallaby_projection;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_projection (x Float64, PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x))) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
INSERT INTO estimate_wallaby_projection SELECT toFloat64(number) FROM numbers(10);
SELECT count() FROM estimate_wallaby_projection;
DROP TABLE estimate_wallaby_projection;

-- A fresh projection is checked.
CREATE TABLE estimate_wallaby_projection (x Float64, PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby_projection (x Float64, PROJECTION p (SELECT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]) AS r ORDER BY r)) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby_projection (x Float64) ENGINE = MergeTree ORDER BY tuple();
ALTER TABLE estimate_wallaby_projection ADD PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x)); -- { serverError BAD_ARGUMENTS }
DROP TABLE estimate_wallaby_projection;

-- Unrelated ALTERs do not recheck the existing defaults and keys.
DROP TABLE IF EXISTS estimate_wallaby_alter;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_alter (x Float64, y UInt8, r Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
ALTER TABLE estimate_wallaby_alter DROP COLUMN y;
ALTER TABLE estimate_wallaby_alter MODIFY COLUMN r Float32;
DROP TABLE estimate_wallaby_alter;

DROP TABLE IF EXISTS estimate_wallaby_key;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_key (x Float64) ENGINE = MergeTree ORDER BY toUInt64(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]));
SET enable_wallaby_codec = 0;
ALTER TABLE estimate_wallaby_key ADD COLUMN y UInt8;
DROP TABLE estimate_wallaby_key;

-- A fresh default or alias of an ALTER is checked.
DROP TABLE IF EXISTS estimate_wallaby_alias;
CREATE TABLE estimate_wallaby_alias (x Float64) ENGINE = Memory;
ALTER TABLE estimate_wallaby_alias ADD COLUMN r Float64 ALIAS arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]); -- { serverError BAD_ARGUMENTS }
ALTER TABLE estimate_wallaby_alias ADD COLUMN r Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]); -- { serverError BAD_ARGUMENTS }
DROP TABLE estimate_wallaby_alias;

-- A fresh TTL ... GROUP BY is checked, also when the estimator is inside another expression.
CREATE TABLE estimate_wallaby_ttl (d Date, k UInt8, x Float64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY GROUP BY k SET x = sum(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])); -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby_ttl (d Date, k UInt8, x Float64) ENGINE = MergeTree ORDER BY k TTL d + INTERVAL 1 DAY GROUP BY k SET x = arrayReduce('estimateCompressionRatio(\'Wallaby\')', [sum(x)]); -- { serverError BAD_ARGUMENTS }

-- A fresh TTL timestamp or `DELETE WHERE` is checked against the settings of the query, and the stored one is not.
CREATE TABLE estimate_wallaby_ttl (d Date, x Float64) ENGINE = MergeTree ORDER BY tuple() TTL d + toIntervalDay(toUInt32(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]))); -- { serverError BAD_ARGUMENTS }
CREATE TABLE estimate_wallaby_ttl (d Date, x Float64) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 DAY DELETE WHERE arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]) >= 0; -- { serverError BAD_ARGUMENTS }
DROP TABLE IF EXISTS estimate_wallaby_ttl;
DROP TABLE IF EXISTS estimate_wallaby_ttl_where;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_ttl (d Date, x Float64) ENGINE = MergeTree ORDER BY tuple() TTL d + toIntervalDay(toUInt32(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])));
CREATE TABLE estimate_wallaby_ttl_where (d Date, x Float64) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 DAY DELETE WHERE arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]) >= 0;
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_ttl;
ATTACH TABLE estimate_wallaby_ttl;
ALTER TABLE estimate_wallaby_ttl ADD COLUMN y UInt8;
DETACH TABLE estimate_wallaby_ttl_where;
ATTACH TABLE estimate_wallaby_ttl_where;
DROP TABLE estimate_wallaby_ttl;
DROP TABLE estimate_wallaby_ttl_where;

-- The sorting key of a normal projection is not rechecked on `ATTACH` or an unrelated `ALTER`.
DROP TABLE IF EXISTS estimate_wallaby_projection_key;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_projection_key (x Float64, PROJECTION p (SELECT x ORDER BY arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x]))) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
DETACH TABLE estimate_wallaby_projection_key;
ATTACH TABLE estimate_wallaby_projection_key;
ALTER TABLE estimate_wallaby_projection_key ADD COLUMN y UInt8;
DROP TABLE estimate_wallaby_projection_key;

-- A variant of a codec that has an enable setting of its own, such as the mask variants of `T64`, is checked by the
-- arguments of the codec, also in a chain and as an alternative of `FirstApplicable`.
SET enable_t64_codec_mask_variants = 0;
SELECT estimateCompressionRatio('T64(\'bit_mask\')')(number) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('T64(\'byte_mask\'), ZSTD')(number) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('FirstApplicable(T64(\'bit_mask\'), ZSTD)')(number) FROM numbers(1000); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('T64(\'bit_mask\')')(number) FROM numbers(0); -- { serverError BAD_ARGUMENTS }
SELECT estimateCompressionRatio('T64')(number) > 1, estimateCompressionRatio('T64(\'bit\')')(number) > 1 FROM numbers(1000);
SELECT estimateCompressionRatio('T64(\'bit_mask\')')(number) > 1, estimateCompressionRatio('T64(\'byte_mask\'), ZSTD')(number) > 1 FROM numbers(1000) SETTINGS enable_t64_codec_mask_variants = 1;
SELECT estimateCompressionRatio('FirstApplicable(T64(\'bit_mask\'), ZSTD)')(number) > 1 FROM numbers(1000) SETTINGS enable_t64_codec_mask_variants = 1;

-- `Default` is not a codec family with a setting, it stays usable.
SELECT estimateCompressionRatio('Default')(number) > 1, estimateCompressionRatio('Delta, Default')(number) > 1 FROM numbers(1000);

-- An unrelated `ALTER` keeps the query context for the existing defaults, which a function in them may need.
DROP TABLE IF EXISTS estimate_wallaby_query_context;
CREATE TABLE estimate_wallaby_query_context (tags Map(String, String), derived Map(String, String) DEFAULT timeSeriesGroupToTags(timeSeriesTagsToGroup(tags))) ENGINE = Memory;
INSERT INTO estimate_wallaby_query_context (tags) VALUES ({'env': 'prod'});
ALTER TABLE estimate_wallaby_query_context ADD COLUMN unrelated UInt8;
SELECT derived FROM estimate_wallaby_query_context;
DROP TABLE estimate_wallaby_query_context;

-- `CREATE TABLE ... AS` checks the copied projections against the settings of the query.
DROP TABLE IF EXISTS estimate_wallaby_projection_source;
DROP TABLE IF EXISTS estimate_wallaby_projection_copy;
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_projection_source (x Float64, PROJECTION p (SELECT estimateCompressionRatio('Wallaby')(x))) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
CREATE TABLE estimate_wallaby_projection_copy AS estimate_wallaby_projection_source; -- { serverError BAD_ARGUMENTS }
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_projection_copy AS estimate_wallaby_projection_source;
SET enable_wallaby_codec = 0;
INSERT INTO estimate_wallaby_projection_copy SELECT toFloat64(number) FROM numbers(10);
SELECT count() FROM estimate_wallaby_projection_copy;
DROP TABLE estimate_wallaby_projection_copy;
DROP TABLE estimate_wallaby_projection_source;

-- A stored definition is analyzed with the settings of the query as they are, a function in it reads their actual values.
DROP TABLE IF EXISTS estimate_wallaby_get_setting_ttl;
SET enable_wallaby_codec = 0;
CREATE TABLE estimate_wallaby_get_setting_ttl (d Date) ENGINE = MergeTree ORDER BY tuple() TTL d DELETE WHERE getSetting('enable_wallaby_codec');
INSERT INTO estimate_wallaby_get_setting_ttl VALUES ('2020-01-01');
OPTIMIZE TABLE estimate_wallaby_get_setting_ttl FINAL;
SELECT count() FROM estimate_wallaby_get_setting_ttl;
SET allow_nondeterministic_engine_arguments = 1;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_get_setting_values (c1 UInt64) AS values(CAST(256, if(getSetting('enable_wallaby_codec'), 'UInt8', 'UInt64')));
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_get_setting_values;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_get_setting_values;
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_get_setting_values;
DROP TABLE estimate_wallaby_get_setting_ttl;
DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_get_setting_values;

-- A column TTL is checked when it is defined, and not on an unrelated `ALTER`.
DROP TABLE IF EXISTS estimate_wallaby_column_ttl;
SET enable_wallaby_codec = 0;
CREATE TABLE estimate_wallaby_column_ttl (d Date, x Float64 TTL d + toIntervalDay(toUInt32(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])))) ENGINE = MergeTree ORDER BY tuple(); -- { serverError BAD_ARGUMENTS }
SET enable_wallaby_codec = 1;
CREATE TABLE estimate_wallaby_column_ttl (d Date, x Float64 TTL d + toIntervalDay(toUInt32(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [x])))) ENGINE = MergeTree ORDER BY tuple();
SET enable_wallaby_codec = 0;
ALTER TABLE estimate_wallaby_column_ttl ADD COLUMN unrelated UInt8;
ALTER TABLE estimate_wallaby_column_ttl MODIFY COLUMN unrelated UInt8 TTL d + toIntervalDay(toUInt32(arrayReduce('estimateCompressionRatio(\'Wallaby\')', [toFloat64(unrelated)]))); -- { serverError BAD_ARGUMENTS }
ALTER TABLE estimate_wallaby_column_ttl RENAME COLUMN x TO y;
ALTER TABLE estimate_wallaby_column_ttl RENAME COLUMN d TO day;
DETACH TABLE estimate_wallaby_column_ttl;
ATTACH TABLE estimate_wallaby_column_ttl;
DROP TABLE estimate_wallaby_column_ttl;

-- A stored explicit-schema values table with an estimator in a default is reattached.
SET enable_wallaby_codec = 1;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values_default (x Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [1.])) AS values($$x Float64 DEFAULT arrayReduce('estimateCompressionRatio(\'Wallaby\')', [1.])$$, 1.);
SET enable_wallaby_codec = 0;
DETACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values_default;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values_default;
SELECT * FROM {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values_default;
DROP TABLE {CLICKHOUSE_DATABASE_1:Identifier}.estimate_wallaby_values_default;
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
