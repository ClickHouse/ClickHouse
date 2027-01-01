-- Tags: memory-engine
-- Tag memory-engine: the test needs `ENGINE = Memory SETTINGS compress = 1`; with
-- --replace-log-memory-with-mergetree a block holds no compressed column and there is nothing to decompress.

-- A `Memory` table with `compress = 1` keeps every column as separately compressed parts. A subcolumn is
-- served from a single part when the requested name is that part, otherwise the whole column is decompressed
-- first; both ways must give the same value. Specification: `tryDecompressSubcolumn` in
-- src/Interpreters/getColumnFromBlock.cpp returns what `type.tryGetSubcolumn(subcolumn_name,
-- column.decompress())` would. Read here are the subcolumns that are *not* a part of their column:
--   `na.size1`      the lengths of the inner arrays, while the part holds the outer ones
--                   (docs/reference/data-types/array.mdx, "Array Size": `sizeN-1` names dimension N);
--   `es.size0`      the tuple element the user named, which wins over the array sizes of the same name
--                   (04936_subcolumn_name_resolution_order; docs/reference/data-types/array.mdx,
--                   "Reading nested subcolumns from Array");
--   `kv.keys.size`  the byte lengths of the map keys, a subcolumn of the `keys` subcolumn
--                   (docs/reference/data-types/map.mdx, "Reading subcolumns of Map").
-- The same data in a table with `compress = 0` is the reference answer.

DROP TABLE IF EXISTS t_subcol_plain;
DROP TABLE IF EXISTS t_subcol_compressed;

CREATE TABLE t_subcol_plain
(
    id UInt32,
    na Array(Array(UInt32)),
    es Array(Tuple(`size0` UInt64)),
    kv Map(String, UInt64)
)
ENGINE = Memory SETTINGS compress = 0;

CREATE TABLE t_subcol_compressed AS t_subcol_plain ENGINE = Memory SETTINGS compress = 1;

INSERT INTO t_subcol_plain VALUES (1, [[1, 2, 3], [4]], [(100), (200)], {'alpha': 7, 'beta': 8});
INSERT INTO t_subcol_plain VALUES (2, [], [], {});
INSERT INTO t_subcol_plain VALUES (3, [[], [5, 6]], [(300)], {'gamma': 9});
INSERT INTO t_subcol_compressed SELECT * FROM t_subcol_plain;

-- `es.size0` is an `Array(UInt64)` of the elements, not the `UInt64` number of them.
SELECT 'types', toTypeName(na.size1), toTypeName(es.size0), toTypeName(kv.keys.size)
FROM t_subcol_compressed ORDER BY id LIMIT 1;

SELECT 'compressed', id, na.size1, es.size0, kv.keys.size FROM t_subcol_compressed ORDER BY id;
SELECT 'plain', id, na.size1, es.size0, kv.keys.size FROM t_subcol_plain ORDER BY id;

-- The names that are a part keep their own meaning: the outer array lengths and the number of map keys.
SELECT 'parts', id, na.size0, kv.size0 FROM t_subcol_compressed ORDER BY id;
SELECT 'parts', id, na.size0, kv.size0 FROM t_subcol_plain ORDER BY id;

DROP TABLE t_subcol_compressed;
DROP TABLE t_subcol_plain;
