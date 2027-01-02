-- REPLACE/ATTACH PARTITION FROM must treat type-name aliases that select a subcolumn of a `Dynamic` or `Variant`
-- column by its type as equal: `d.INT` is `d.Int32`. Fields of an ordinary `Tuple` are selected by name, not by type.

SET allow_suspicious_types_in_order_by = 1;

DROP TABLE IF EXISTS dst;
DROP TABLE IF EXISTS src;

SELECT 'Dynamic subcolumn identifier';
CREATE TABLE dst (v Dynamic) ENGINE = MergeTree ORDER BY ifNull(v.Int32, 0);
CREATE TABLE src (v Dynamic) ENGINE = MergeTree ORDER BY ifNull(v.INT, 0);
INSERT INTO src SELECT 1::Int32;
ALTER TABLE dst REPLACE PARTITION tuple() FROM src;
SELECT v.Int32 FROM dst;
DROP TABLE dst;
DROP TABLE src;

SELECT 'Dynamic getSubcolumn';
CREATE TABLE dst (v Dynamic) ENGINE = MergeTree ORDER BY ifNull(getSubcolumn(v, 'Int32'), 0);
CREATE TABLE src (v Dynamic) ENGINE = MergeTree ORDER BY ifNull(getSubcolumn(v, 'INT'), 0);
INSERT INTO src SELECT 2::Int32;
ALTER TABLE dst ATTACH PARTITION tuple() FROM src;
SELECT v.Int32 FROM dst;
DROP TABLE dst;
DROP TABLE src;

SELECT 'Variant tupleElement';
CREATE TABLE dst (v Variant(Int32, String)) ENGINE = MergeTree ORDER BY ifNull(tupleElement(v, 'Int32'), 0);
CREATE TABLE src (v Variant(Int32, String)) ENGINE = MergeTree ORDER BY ifNull(tupleElement(v, 'INT'), 0);
INSERT INTO src SELECT 3::Int32;
ALTER TABLE dst REPLACE PARTITION tuple() FROM src;
SELECT v.Int32 FROM dst;
DROP TABLE dst;
DROP TABLE src;

SELECT 'Tuple fields named like types stay different';
CREATE TABLE dst (t Tuple(INT Int32, Int32 Int32)) ENGINE = MergeTree ORDER BY t.Int32;
CREATE TABLE src (t Tuple(INT Int32, Int32 Int32)) ENGINE = MergeTree ORDER BY t.INT;
INSERT INTO src VALUES ((1, 2));
ALTER TABLE dst REPLACE PARTITION tuple() FROM src; -- { serverError BAD_ARGUMENTS }
DROP TABLE dst;
DROP TABLE src;

CREATE TABLE dst (t Tuple(INT Int32, Int32 Int32)) ENGINE = MergeTree ORDER BY tupleElement(t, 'Int32');
CREATE TABLE src (t Tuple(INT Int32, Int32 Int32)) ENGINE = MergeTree ORDER BY tupleElement(t, 'INT');
INSERT INTO src VALUES ((1, 2));
ALTER TABLE dst REPLACE PARTITION tuple() FROM src; -- { serverError BAD_ARGUMENTS }
DROP TABLE dst;
DROP TABLE src;
