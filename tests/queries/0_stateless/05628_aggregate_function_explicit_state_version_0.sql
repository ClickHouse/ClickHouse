-- The name of an `AggregateFunction` type does not keep an explicit state version 0 of a function whose default state version
-- is not 0, so such a type is refused unless `allow_suspicious_aggregate_function_version_0 = 1`. A table that already has one
-- keeps loading, replaying its mutations and restoring, and so does a stored expression that spells it in a `CAST`.

SET allow_suspicious_variant_types = 1;
SET allow_suspicious_aggregate_function_version_0 = 0;

CREATE TABLE t (k UInt8, s String) ENGINE = MergeTree ORDER BY k;

CREATE TABLE t_plain (s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_avg (v Variant(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)), AggregateFunction(avg, UInt64))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_pair (v Variant(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)), AggregateFunction(1, sumMap, Array(UInt8), Array(UInt8)))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_bitmap (s AggregateFunction(0, groupBitmapOr, AggregateFunction(groupBitmap, UInt32))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_if (s AggregateFunction(0, sumMapIf, Array(UInt8), Array(UInt8), UInt8)) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_simple (s SimpleAggregateFunction(anyLast, AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_argument (s AggregateFunction(anyLast, AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)))) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_alias (k UInt8, v Variant(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)), AggregateFunction(1, sumMap, Array(UInt8), Array(UInt8))) ALIAS NULL) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
CREATE TABLE t_ephemeral (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)) EPHEMERAL) ENGINE = Memory; -- { serverError BAD_ARGUMENTS }
ALTER TABLE t ADD COLUMN s2 AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t MODIFY COLUMN s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)); -- { serverError BAD_ARGUMENTS }
SELECT CAST(sumMapState([1::UInt8], [2::UInt8]), 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))'); -- { serverError BAD_ARGUMENTS }
SELECT * FROM format(RowBinary, 's AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))', ''); -- { serverError BAD_ARGUMENTS }
CREATE VIEW v_refused AS SELECT * FROM format(RowBinary, 's AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))', ''); -- { serverError BAD_ARGUMENTS }
CREATE TABLE tf_refused AS file(currentDatabase() || '_05628_default.rb', RowBinary, 's String DEFAULT toTypeName(CAST(unhex(''00''), ''AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))''))'); -- { serverError BAD_ARGUMENTS }
-- A temporary table is not created by a DDL worker, also in a `Replicated` database.
CREATE TEMPORARY TABLE t_ttl_refused (s String, d DateTime) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 YEAR DELETE WHERE arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) = 7; -- { serverError BAD_ARGUMENTS }

-- The default version, and version 0 of a function whose default state version is 0.
CREATE TABLE t_allowed (a AggregateFunction(sumMap, Array(UInt8), Array(UInt8)), b AggregateFunction(1, sumMap, Array(UInt8), Array(UInt8)), c AggregateFunction(0, uniq, UInt64), d AggregateFunction(0, quantileDeterministic, UInt64, UInt64), e AggregateFunction(0, groupBitmap, UInt32)) ENGINE = Memory;
-- Like the other checks of a type, this one does not look into nested types when their validation is turned off.
SELECT toTypeName(CAST([sumMapState([1::UInt8], [2::UInt8])], 'Array(AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)))')) SETTINGS validate_experimental_and_suspicious_types_inside_nested_types = 0;

SET allow_suspicious_aggregate_function_version_0 = 1;
CREATE TABLE t_v0 (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) ENGINE = MergeTree ORDER BY k;
INSERT INTO t_v0 SELECT 1, sumMapState([1::UInt8], [2::UInt8]);
ALTER TABLE t MODIFY COLUMN s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8));
CREATE TABLE tf (s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) AS file(currentDatabase() || '_05628.rb', RowBinary, 's AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))');
CREATE TABLE tf_default (s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)) DEFAULT CAST(unhex('00'), 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')) AS file(currentDatabase() || '_05628_default.rb', RowBinary, 's AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8)) DEFAULT CAST(unhex(''00''), ''AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))'')');
-- Unlike `file`, `redis` parses its structure along with its other arguments.
CREATE TABLE tr (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) AS redis('127.0.0.1:1', 'k', 'k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))');
CREATE TABLE t_expr (s String, INDEX i arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) TYPE minmax, PROJECTION p (SELECT arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) AS e, count() GROUP BY e))
ENGINE = MergeTree PARTITION BY arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) ORDER BY arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2));
INSERT INTO t_expr (s) VALUES (unhex('00'));
CREATE TABLE t_default (s String, x UInt64 DEFAULT arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2))) ENGINE = Memory;
BACKUP TABLE t_v0 TO Memory('b_05628') FORMAT Null;
CREATE TABLE t_ttl (s String, d DateTime DEFAULT now(), x UInt64 DEFAULT 1 TTL d + toIntervalDay(arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) + 365)) ENGINE = MergeTree ORDER BY tuple() TTL d + INTERVAL 1 YEAR DELETE WHERE arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) = 7;
ALTER TABLE t_ttl MODIFY TTL d + toIntervalDay(arraySum(tupleElement(finalizeAggregation(CAST(s, 'AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))')), 2)) + 365) SETTINGS materialize_ttl_after_modify = 0;
INSERT INTO t_ttl (s) VALUES (unhex('00'));
BACKUP TABLE t_ttl TO Memory('b_05628_ttl') FORMAT Null;

SET allow_suspicious_aggregate_function_version_0 = 0;
DETACH TABLE t;
ATTACH TABLE t;
SELECT command FROM system.mutations WHERE database = currentDatabase() AND table = 't';
SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 't' AND name = 's';
DETACH TABLE t_v0;
ATTACH TABLE t_v0;
SELECT sumMapMerge(s) FROM t_v0;
CREATE TABLE t_copy AS t_v0; -- { serverError BAD_ARGUMENTS }
DETACH TABLE tf;
ATTACH TABLE tf;
DETACH TABLE tf_default;
ATTACH TABLE tf_default;
DETACH TABLE tr;
ATTACH TABLE tr;
DETACH TABLE t_expr;
ATTACH TABLE t_expr;
INSERT INTO t_expr (s) VALUES (unhex('00'));
OPTIMIZE TABLE t_expr FINAL;
SELECT count() FROM t_expr;
-- An expression that a query evaluates is checked like the query.
INSERT INTO t_default (s) VALUES (unhex('00')); -- { serverError BAD_ARGUMENTS }
-- A full `ATTACH` needs a `UUID` in an `Atomic` database, but not in a `Memory` one.
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = Memory;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.t_full (s AggregateFunction(sumMap, Array(UInt8), Array(UInt8))) ENGINE = Memory;
ATTACH TABLE {CLICKHOUSE_DATABASE_1:Identifier}.tr_full (k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))) AS redis('127.0.0.1:1', 'k', 'k UInt8, s AggregateFunction(0, sumMap, Array(UInt8), Array(UInt8))');
DROP DATABASE {CLICKHOUSE_DATABASE_1:Identifier};
RESTORE TABLE t_v0 AS t_v0_restored FROM Memory('b_05628') FORMAT Null;
SELECT sumMapMerge(s) FROM t_v0_restored;
DETACH TABLE t_ttl;
ATTACH TABLE t_ttl;
INSERT INTO t_ttl (s) VALUES (unhex('00'));
OPTIMIZE TABLE t_ttl FINAL;
SELECT count() FROM t_ttl;
RESTORE TABLE t_ttl AS t_ttl_restored FROM Memory('b_05628_ttl') FORMAT Null;
SELECT count() FROM t_ttl_restored;

DROP TABLE t;
DROP TABLE t_allowed;
DROP TABLE t_v0;
DROP TABLE tf;
DROP TABLE tf_default;
DROP TABLE tr;
DROP TABLE t_v0_restored;
DROP TABLE t_expr;
DROP TABLE t_default;
DROP TABLE t_ttl;
DROP TABLE t_ttl_restored;
