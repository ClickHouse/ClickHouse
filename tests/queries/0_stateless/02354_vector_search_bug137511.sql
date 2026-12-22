-- Tags: no-fasttest, no-ordinary-database

-- Regression test for https://github.com/ClickHouse/ClickHouse/issues/137511
-- RENAME COLUMN used to rewrite unquoted positional arguments of a vector_similarity
-- index when a column of the same name was renamed, because those arguments are parsed
-- as bare identifiers but interpreted as string constants by getFieldFromIndexArgumentAST.
-- After the fix, the index arguments stay unchanged and the rename succeeds. DETACH/ATTACH
-- exercises the serialized form of the metadata so a mangled rewrite would fail to load.

SET enable_analyzer = 1;

DROP TABLE IF EXISTS tab;

-- 1. Column shares the name of the method argument (`hnsw`).
CREATE TABLE tab (id UInt64, v Array(Float32), hnsw UInt64,
                  INDEX i v TYPE vector_similarity(hnsw, L2Distance, 3))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, [1.0, 0.0, 0.0], 10), (2, [0.0, 1.0, 0.0], 20);
ALTER TABLE tab RENAME COLUMN hnsw TO renamed;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT id, renamed FROM tab ORDER BY L2Distance(v, [1.0, 0.0, 0.0]) LIMIT 1;
DROP TABLE tab;

-- 2. Column shares the name of the distance-function argument (`L2Distance`).
CREATE TABLE tab (id UInt64, v Array(Float32), L2Distance UInt64,
                  INDEX i v TYPE vector_similarity(hnsw, L2Distance, 3))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, [1.0, 0.0, 0.0], 10), (2, [0.0, 1.0, 0.0], 20);
ALTER TABLE tab RENAME COLUMN L2Distance TO d;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT id, d FROM tab ORDER BY L2Distance(v, [1.0, 0.0, 0.0]) LIMIT 1;
DROP TABLE tab;

-- 3. Column shares the name of the quantization argument (`bf16`) in the 6-arg form.
CREATE TABLE tab (id UInt64, v Array(Float32), bf16 UInt64,
                  INDEX i v TYPE vector_similarity(hnsw, L2Distance, 3, bf16, 16, 128))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, [1.0, 0.0, 0.0], 10), (2, [0.0, 1.0, 0.0], 20);
ALTER TABLE tab RENAME COLUMN bf16 TO q;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT id, q FROM tab ORDER BY L2Distance(v, [1.0, 0.0, 0.0]) LIMIT 1;
DROP TABLE tab;

-- 4. Renaming the actually-indexed column must still update the index expression.
CREATE TABLE tab (id UInt64, v Array(Float32),
                  INDEX i v TYPE vector_similarity(hnsw, L2Distance, 3))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, [1.0, 0.0, 0.0]), (2, [0.0, 1.0, 0.0]);
ALTER TABLE tab RENAME COLUMN v TO vec;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT id FROM tab ORDER BY L2Distance(vec, [1.0, 0.0, 0.0]) LIMIT 1;
DROP TABLE tab;

-- 5. Control: quoted arguments already worked before the fix; must keep working.
CREATE TABLE tab (id UInt64, v Array(Float32), hnsw UInt64,
                  INDEX i v TYPE vector_similarity('hnsw', 'L2Distance', 3))
ENGINE = MergeTree ORDER BY id;
INSERT INTO tab VALUES (1, [1.0, 0.0, 0.0], 10), (2, [0.0, 1.0, 0.0], 20);
ALTER TABLE tab RENAME COLUMN hnsw TO renamed;
DETACH TABLE tab;
ATTACH TABLE tab;
SELECT id, renamed FROM tab ORDER BY L2Distance(v, [1.0, 0.0, 0.0]) LIMIT 1;
DROP TABLE tab;
