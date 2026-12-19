-- https://github.com/ClickHouse/ClickHouse/issues/141445
DROP TABLE IF EXISTS src_sum;
DROP TABLE IF EXISTS dst_max;
DROP TABLE IF EXISTS src_last2;
DROP TABLE IF EXISTS dst_last3;
DROP TABLE IF EXISTS src_tuple;
DROP TABLE IF EXISTS dst_tuple;
DROP TABLE IF EXISTS tuple_elements;
DROP TABLE IF EXISTS whole_tuple;
DROP TABLE IF EXISTS nested_tuple_elements;
DROP TABLE IF EXISTS whole_nested_tuple;
DROP TABLE IF EXISTS plain_tuple;
DROP TABLE IF EXISTS tuple_elements_replicated;
DROP TABLE IF EXISTS whole_tuple_replicated;
DROP TABLE IF EXISTS dst_sum;
DROP TABLE IF EXISTS dst_plain;
DROP TABLE IF EXISTS src_replicated;
DROP TABLE IF EXISTS dst_replicated;

CREATE TABLE src_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE dst_max (k UInt8, s SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO src_sum VALUES (1, 10), (1, 20);
OPTIMIZE TABLE src_sum FINAL;

-- Another function.
ALTER TABLE dst_max ATTACH PARTITION tuple() FROM src_sum; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE dst_max REPLACE PARTITION tuple() FROM src_sum; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE src_sum MOVE PARTITION tuple() TO TABLE dst_max; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM dst_max;
SELECT k, s FROM src_sum;

-- Other parameters.
CREATE TABLE src_last2 (k UInt8, l SimpleAggregateFunction(groupArrayLastArray(2), Array(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE dst_last3 (k UInt8, l SimpleAggregateFunction(groupArrayLastArray(3), Array(UInt64))) ENGINE = AggregatingMergeTree ORDER BY k;
INSERT INTO src_last2 VALUES (1, [1, 2]);
ALTER TABLE dst_last3 ATTACH PARTITION tuple() FROM src_last2; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM dst_last3;

-- Tuple elements, which `allow_tuple_element_aggregation` aggregates one by one.
CREATE TABLE src_tuple (k UInt8, t Tuple(a SimpleAggregateFunction(sum, UInt64), b SimpleAggregateFunction(max, UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
CREATE TABLE dst_tuple (k UInt8, t Tuple(a SimpleAggregateFunction(max, UInt64), b SimpleAggregateFunction(max, UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO src_tuple VALUES (1, (10, 10));
ALTER TABLE dst_tuple ATTACH PARTITION tuple() FROM src_tuple; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM dst_tuple;

-- One side aggregates the whole tuple, the other one its elements.
CREATE TABLE tuple_elements (k UInt8, t Tuple(a SimpleAggregateFunction(sum, UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
CREATE TABLE whole_tuple (k UInt8, t SimpleAggregateFunction(max, Tuple(a UInt64)))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO tuple_elements VALUES (1, (10,)), (1, (20,));
OPTIMIZE TABLE tuple_elements FINAL;
INSERT INTO whole_tuple VALUES (1, (5,));
ALTER TABLE whole_tuple ATTACH PARTITION tuple() FROM tuple_elements; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE whole_tuple REPLACE PARTITION tuple() FROM tuple_elements; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE tuple_elements MOVE PARTITION tuple() TO TABLE whole_tuple; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE tuple_elements ATTACH PARTITION tuple() FROM whole_tuple; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE tuple_elements REPLACE PARTITION tuple() FROM whole_tuple; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE whole_tuple MOVE PARTITION tuple() TO TABLE tuple_elements; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT k, t FROM tuple_elements;
SELECT k, t FROM whole_tuple;

CREATE TABLE nested_tuple_elements (k UInt8, t Tuple(x Tuple(a SimpleAggregateFunction(sum, UInt64))))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
CREATE TABLE whole_nested_tuple (k UInt8, t SimpleAggregateFunction(max, Tuple(x Tuple(a UInt64))))
ENGINE = AggregatingMergeTree ORDER BY k SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO nested_tuple_elements VALUES (1, ((10,),));
ALTER TABLE whole_nested_tuple ATTACH PARTITION tuple() FROM nested_tuple_elements; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM whole_nested_tuple;

-- A plain tuple on the other side is still allowed.
CREATE TABLE plain_tuple (k UInt8, t Tuple(a UInt64)) ENGINE = MergeTree ORDER BY k;
ALTER TABLE plain_tuple ATTACH PARTITION tuple() FROM whole_tuple;
ALTER TABLE plain_tuple ATTACH PARTITION tuple() FROM tuple_elements;
ALTER TABLE plain_tuple MOVE PARTITION tuple() TO TABLE whole_tuple;
OPTIMIZE TABLE whole_tuple FINAL;
SELECT k, t FROM whole_tuple;

-- The same function, and the plain type on either side, are still allowed.
CREATE TABLE dst_sum (k UInt8, s SimpleAggregateFunction(sum, UInt64)) ENGINE = AggregatingMergeTree ORDER BY k;
CREATE TABLE dst_plain (k UInt8, s UInt64) ENGINE = MergeTree ORDER BY k;
ALTER TABLE dst_sum ATTACH PARTITION tuple() FROM src_sum;
ALTER TABLE dst_plain ATTACH PARTITION tuple() FROM src_sum;
ALTER TABLE dst_plain MOVE PARTITION tuple() TO TABLE dst_sum;
INSERT INTO dst_sum VALUES (1, 5);
OPTIMIZE TABLE dst_sum FINAL;
SELECT k, s FROM dst_sum;

-- ReplicatedMergeTree goes through the same check.
CREATE TABLE src_replicated (k UInt8, s SimpleAggregateFunction(sum, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/src_replicated', 'r1') ORDER BY k;
CREATE TABLE dst_replicated (k UInt8, s SimpleAggregateFunction(max, UInt64))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/dst_replicated', 'r1') ORDER BY k;
INSERT INTO src_replicated VALUES (1, 10);
ALTER TABLE dst_replicated ATTACH PARTITION tuple() FROM src_replicated; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE dst_replicated REPLACE PARTITION tuple() FROM src_replicated; -- { serverError INCOMPATIBLE_COLUMNS }
ALTER TABLE src_replicated MOVE PARTITION tuple() TO TABLE dst_replicated; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM dst_replicated;

CREATE TABLE tuple_elements_replicated (k UInt8, t Tuple(a SimpleAggregateFunction(sum, UInt64)))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/tuple_elements_replicated', 'r1') ORDER BY k
SETTINGS allow_tuple_element_aggregation = 1;
CREATE TABLE whole_tuple_replicated (k UInt8, t SimpleAggregateFunction(max, Tuple(a UInt64)))
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{database}/whole_tuple_replicated', 'r1') ORDER BY k
SETTINGS allow_tuple_element_aggregation = 1;
INSERT INTO tuple_elements_replicated VALUES (1, (10,));
ALTER TABLE whole_tuple_replicated ATTACH PARTITION tuple() FROM tuple_elements_replicated; -- { serverError INCOMPATIBLE_COLUMNS }
SELECT count() FROM whole_tuple_replicated;

DROP TABLE src_sum;
DROP TABLE dst_max;
DROP TABLE src_last2;
DROP TABLE dst_last3;
DROP TABLE src_tuple;
DROP TABLE dst_tuple;
DROP TABLE tuple_elements;
DROP TABLE whole_tuple;
DROP TABLE nested_tuple_elements;
DROP TABLE whole_nested_tuple;
DROP TABLE plain_tuple;
DROP TABLE tuple_elements_replicated;
DROP TABLE whole_tuple_replicated;
DROP TABLE dst_sum;
DROP TABLE dst_plain;
DROP TABLE src_replicated;
DROP TABLE dst_replicated;
