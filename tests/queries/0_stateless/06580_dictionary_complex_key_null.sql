-- A `NULL` in a `Nullable` complex key matches the source row with the same `NULL`, as it does in the `hashed` layout.

DROP DICTIONARY IF EXISTS dict_hashed;
DROP DICTIONARY IF EXISTS dict_direct;
DROP DICTIONARY IF EXISTS dict_cache;
DROP DICTIONARY IF EXISTS dict_where;
DROP DICTIONARY IF EXISTS dict_query;
DROP DICTIONARY IF EXISTS dict_condition;
DROP DICTIONARY IF EXISTS dict_types;
DROP DICTIONARY IF EXISTS dict_bulk;
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS requests;
DROP TABLE IF EXISTS src_types;
DROP TABLE IF EXISTS src_bulk;

CREATE TABLE src (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) ENGINE = Memory;
INSERT INTO src VALUES ('a', 1, 10), ('a', NULL, 20), ('b', NULL, 30), (NULL, 1, 40), (NULL, NULL, 50), ('', 0, 60);

CREATE TABLE requests (k1 Nullable(String), k2 Nullable(UInt64)) ENGINE = Memory;
INSERT INTO requests SELECT k1, k2 FROM src;
INSERT INTO requests VALUES ('absent', NULL), (NULL, 2), ('b', 1);

CREATE DICTIONARY dict_hashed (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0);
CREATE DICTIONARY dict_direct (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(COMPLEX_KEY_DIRECT());
CREATE DICTIONARY dict_cache (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(COMPLEX_KEY_CACHE(SIZE_IN_CELLS 100)) LIFETIME(0);

-- The filter of the source also applies to the keys with `NULL`.
-- `QUERY` has the rows of `src` inline, because it does not run in the database of the test.
CREATE DICTIONARY dict_where (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(TABLE 'src' WHERE 'v < 30')) LAYOUT(COMPLEX_KEY_DIRECT());
CREATE DICTIONARY dict_query (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(QUERY $$
    SELECT k1, k2, v FROM values('k1 Nullable(String), k2 Nullable(UInt64), v UInt64', ('a', 1, 10), ('a', NULL, 20), ('b', NULL, 30), (NULL, 1, 40), (NULL, NULL, 50), ('', 0, 60)) WHERE v < 30
$$)) LAYOUT(COMPLEX_KEY_DIRECT());
CREATE DICTIONARY dict_condition (k1 Nullable(String), k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(QUERY $$
    SELECT k1, k2, v FROM values('k1 Nullable(String), k2 Nullable(UInt64), v UInt64', ('a', 1, 10), ('a', NULL, 20), ('b', NULL, 30), (NULL, 1, 40), (NULL, NULL, 50), ('', 0, 60)) WHERE v < 30 AND {condition}
$$)) LAYOUT(COMPLEX_KEY_DIRECT());

SELECT
    k1, k2,
    dictGet('dict_hashed', 'v', (k1, k2)) AS hashed, dictHas('dict_hashed', (k1, k2)) AS hashed_has,
    dictGet('dict_direct', 'v', (k1, k2)) AS direct, dictHas('dict_direct', (k1, k2)) AS direct_has,
    dictGet('dict_cache', 'v', (k1, k2)) AS cache, dictHas('dict_cache', (k1, k2)) AS cache_has,
    dictGet('dict_where', 'v', (k1, k2)) AS with_where,
    dictGet('dict_query', 'v', (k1, k2)) AS with_query,
    dictGet('dict_condition', 'v', (k1, k2)) AS with_condition
FROM requests ORDER BY ALL
FORMAT TSVWithNames;

-- The other columns of a key with `NULL` are compared as in a key without it.
CREATE TABLE src_types (f Float64, i Int256, a Array(Int128), n Nullable(Decimal(38, 3)), v UInt64) ENGINE = Memory;
INSERT INTO src_types VALUES (nan, 1, [1], NULL, 1), (0.5, '170141183460469231731687303715884105729', ['170141183460469231731687303715884105727'], NULL, 2), (0.5, 3, [], '12345678901234567890123456789012345.678', 3);
CREATE DICTIONARY dict_types (f Float64, i Int256, a Array(Int128), n Nullable(Decimal(38, 3)), v UInt64) PRIMARY KEY f, i, a, n
SOURCE(CLICKHOUSE(TABLE 'src_types')) LAYOUT(COMPLEX_KEY_DIRECT());
SELECT v, dictGet('dict_types', 'v', (f, i, a, n)) FROM src_types ORDER BY v;

-- Many keys with `NULL` in one request.
CREATE TABLE src_bulk (k1 String, k2 Nullable(UInt64), v UInt64) ENGINE = Memory;
INSERT INTO src_bulk SELECT toString(number), NULL, 1 FROM numbers(20000);
CREATE DICTIONARY dict_bulk (k1 String, k2 Nullable(UInt64), v UInt64) PRIMARY KEY k1, k2
SOURCE(CLICKHOUSE(TABLE 'src_bulk')) LAYOUT(COMPLEX_KEY_DIRECT());
SELECT sum(dictGet('dict_bulk', 'v', (k1, k2))) FROM src_bulk SETTINGS max_block_size = 65536;

DROP DICTIONARY dict_hashed;
DROP DICTIONARY dict_direct;
DROP DICTIONARY dict_cache;
DROP DICTIONARY dict_where;
DROP DICTIONARY dict_query;
DROP DICTIONARY dict_condition;
DROP DICTIONARY dict_types;
DROP DICTIONARY dict_bulk;
DROP TABLE src;
DROP TABLE requests;
DROP TABLE src_types;
DROP TABLE src_bulk;
