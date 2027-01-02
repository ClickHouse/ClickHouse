-- Argument checks and sort-key dispatch of the aggregate function `mergedJSONPatch(json, sort_key)`.
-- Expected behaviour: the `FunctionDocumentation` of `registerAggregateFunctionMergedJSONPatch`
-- and docs/reference/functions/aggregate-functions/mergedJSONPatch.mdx. The function takes the JSON
-- value and a comparable sort key, and "The row with the largest sort_key value is retained", so for
-- every accepted sort-key type the patch of the row with the larger key is the result.

DROP TABLE IF EXISTS t_mjp_key_dispatch;
CREATE TABLE t_mjp_key_dispatch (p JSON, k Int64) ENGINE = Memory;
INSERT INTO t_mjp_key_dispatch VALUES ('{"a":1}', 1), ('{"a":2}', 2);

-- Exactly two arguments: the JSON value and the sort key.
SELECT mergedJSONPatch(p) FROM t_mjp_key_dispatch; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT mergedJSONPatch(p, k, k) FROM t_mjp_key_dispatch; -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }

-- The first argument must be a JSON value.
SELECT mergedJSONPatch(k, k) FROM t_mjp_key_dispatch; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- A sort key that is a scalar but not comparable is rejected as well.
SELECT mergedJSONPatch(p, initializeAggregation('sumState', k)) FROM t_mjp_key_dispatch; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- Accepted sort-key types, one row for every key representation the factory can choose.
-- A Nullable sort-key column is accepted as well, and the row with the largest key still wins.
SELECT 'Nullable(UInt16)', toJSONString(mergedJSONPatch(p, toNullable(toUInt16(k)))) FROM t_mjp_key_dispatch;
SELECT 'UInt16', toJSONString(mergedJSONPatch(p, toUInt16(k))) FROM t_mjp_key_dispatch;
SELECT 'UInt128', toJSONString(mergedJSONPatch(p, toUInt128(k))) FROM t_mjp_key_dispatch;
SELECT 'UInt256', toJSONString(mergedJSONPatch(p, toUInt256(k))) FROM t_mjp_key_dispatch;
SELECT 'Int8', toJSONString(mergedJSONPatch(p, toInt8(k))) FROM t_mjp_key_dispatch;
SELECT 'Int16', toJSONString(mergedJSONPatch(p, toInt16(k))) FROM t_mjp_key_dispatch;
SELECT 'Int64', toJSONString(mergedJSONPatch(p, toInt64(k))) FROM t_mjp_key_dispatch;
SELECT 'Int128', toJSONString(mergedJSONPatch(p, toInt128(k))) FROM t_mjp_key_dispatch;
SELECT 'Int256', toJSONString(mergedJSONPatch(p, toInt256(k))) FROM t_mjp_key_dispatch;
SELECT 'Float32', toJSONString(mergedJSONPatch(p, toFloat32(k))) FROM t_mjp_key_dispatch;
SELECT 'Decimal32', toJSONString(mergedJSONPatch(p, toDecimal32(k, 2))) FROM t_mjp_key_dispatch;
SELECT 'Decimal64', toJSONString(mergedJSONPatch(p, toDecimal64(k, 2))) FROM t_mjp_key_dispatch;
SELECT 'Decimal128', toJSONString(mergedJSONPatch(p, toDecimal128(k, 2))) FROM t_mjp_key_dispatch;
SELECT 'Decimal256', toJSONString(mergedJSONPatch(p, toDecimal256(k, 2))) FROM t_mjp_key_dispatch;
SELECT 'Date', toJSONString(mergedJSONPatch(p, CAST(k, 'Date'))) FROM t_mjp_key_dispatch;
SELECT 'Date32', toJSONString(mergedJSONPatch(p, CAST(k, 'Date32'))) FROM t_mjp_key_dispatch;
SELECT 'DateTime', toJSONString(mergedJSONPatch(p, CAST(k, 'DateTime'))) FROM t_mjp_key_dispatch;
SELECT 'IPv4', toJSONString(mergedJSONPatch(p, toIPv4('1.2.3.' || toString(k)))) FROM t_mjp_key_dispatch;

DROP TABLE t_mjp_key_dispatch;
