-- { echo }

SET enable_nullable_tuple_type = 1;
SET engine_file_truncate_on_insert = 1;

-- Nullable struct with non-nullable elements
DROP TABLE IF EXISTS test_nullable_tuple_basic;
CREATE TABLE test_nullable_tuple_basic (c0 Nullable(Tuple(UInt32, String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_basic VALUES ((1, 'a')), (NULL), ((3, 'c'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))') SELECT c0 FROM test_nullable_tuple_basic;

-- Parquet V3 native reader: physically nullable struct (OPTIONAL group, all-REQUIRED subtree)
-- read as Nullable(Tuple). The group null map is reconstructed from the leaves (issue #109605).
SELECT c0 FROM file(currentDatabase() || '_04065.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))');

DROP TABLE test_nullable_tuple_basic;

-- Both struct and element nullable: Nullable(Tuple(Nullable(UInt32), String))
DROP TABLE IF EXISTS test_nullable_tuple_both;
CREATE TABLE test_nullable_tuple_both (c0 Nullable(Tuple(Nullable(UInt32), String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_both VALUES ((1, 'a')), (NULL), ((NULL, 'c')), ((4, 'd'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_both.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_both;

-- The group's nulls live at the group's own definition level, so a nullable element does not hide
-- them: a NULL struct and a struct holding a NULL element stay distinguishable.
SELECT c0 FROM file(currentDatabase() || '_04065_both.parquet', 'Parquet', 'c0 Nullable(Tuple(Nullable(UInt32), String))');
SELECT c0 IS NULL FROM file(currentDatabase() || '_04065_both.parquet', 'Parquet', 'c0 Nullable(Tuple(Nullable(UInt32), String))');

DROP TABLE test_nullable_tuple_both;

-- Physically-nullable struct (all-REQUIRED leaves) read as Nullable(Tuple) with a leaf hint that
-- materializes the first leaf as Nullable. That leaf's own null map becomes its ColumnNullable, so
-- the group's null map has to be derived at the group's own definition level or the middle
-- (struct-level NULL) row would be silently returned as a non-null tuple. Middle row must stay NULL.
DROP TABLE IF EXISTS test_nullable_tuple_leaf_nullable;
CREATE TABLE test_nullable_tuple_leaf_nullable (c0 Nullable(Tuple(UInt32, String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_leaf_nullable VALUES ((1, 'a')), (NULL), ((3, 'c'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_leaf_nullable.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))') SELECT c0 FROM test_nullable_tuple_leaf_nullable;

SELECT c0 FROM file(currentDatabase() || '_04065_leaf_nullable.parquet', 'Parquet', 'c0 Nullable(Tuple(Nullable(UInt32), String))');
SELECT c0 IS NULL FROM file(currentDatabase() || '_04065_leaf_nullable.parquet', 'Parquet', 'c0 Nullable(Tuple(Nullable(UInt32), String))');

DROP TABLE test_nullable_tuple_leaf_nullable;

-- Non-nullable struct with nullable elements
DROP TABLE IF EXISTS test_nullable_tuple_elem;
CREATE TABLE test_nullable_tuple_elem (c0 Tuple(Nullable(UInt32), String)) ENGINE = Memory;
INSERT INTO test_nullable_tuple_elem VALUES ((1, 'a')), ((NULL, 'b'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_elem.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_elem;

-- Parquet V3 native reader nullable elements
SELECT c0 FROM file(currentDatabase() || '_04065_elem.parquet', 'Parquet', 'c0 Tuple(Nullable(UInt32), String)');

DROP TABLE test_nullable_tuple_elem;

-- Plain non-nullable tuple
DROP TABLE IF EXISTS test_nullable_tuple_plain;
CREATE TABLE test_nullable_tuple_plain (c0 Tuple(UInt32, String)) ENGINE = Memory;
INSERT INTO test_nullable_tuple_plain VALUES ((1, 'a')), ((2, 'b'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_plain.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_plain;

-- Parquet V3 native reader plain
SELECT c0 FROM file(currentDatabase() || '_04065_plain.parquet', 'Parquet', 'c0 Tuple(UInt32, String)');

DROP TABLE test_nullable_tuple_plain;

-- Named tuple
DROP TABLE IF EXISTS test_nullable_tuple_named;
CREATE TABLE test_nullable_tuple_named (c0 Nullable(Tuple(a UInt32, b String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_named VALUES ((1, 'x')), (NULL), ((3, 'z'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_named.parquet', 'Parquet', 'c0 Nullable(Tuple(a UInt32, b String))') SELECT c0 FROM test_nullable_tuple_named;

-- Parquet V3 native reader named: physically nullable struct read as Nullable(Tuple)
SELECT c0 FROM file(currentDatabase() || '_04065_named.parquet', 'Parquet', 'c0 Nullable(Tuple(a UInt32, b String))');

DROP TABLE test_nullable_tuple_named;

-- All-NULL column
DROP TABLE IF EXISTS test_nullable_tuple_allnull;
CREATE TABLE test_nullable_tuple_allnull (c0 Nullable(Tuple(UInt32, String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_allnull VALUES (NULL), (NULL), (NULL);

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_allnull.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))') SELECT c0 FROM test_nullable_tuple_allnull;

-- Parquet V3 native reader all null: every row is a struct-level NULL
SELECT c0 FROM file(currentDatabase() || '_04065_allnull.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))');

DROP TABLE test_nullable_tuple_allnull;

-- No-NULL column (nullable type, zero actual NULLs)
DROP TABLE IF EXISTS test_nullable_tuple_nonull;
CREATE TABLE test_nullable_tuple_nonull (c0 Nullable(Tuple(UInt32, String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_nonull VALUES ((1, 'a')), ((2, 'b')), ((3, 'c'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_nonull.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))') SELECT c0 FROM test_nullable_tuple_nonull;

-- Parquet V3 native reader no null: nullable struct type, zero actual struct-level NULLs
SELECT c0 FROM file(currentDatabase() || '_04065_nonull.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))');

DROP TABLE test_nullable_tuple_nonull;

-- Single-element tuple
DROP TABLE IF EXISTS test_nullable_tuple_single;
CREATE TABLE test_nullable_tuple_single (c0 Nullable(Tuple(UInt32))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_single VALUES ((1,)), (NULL), ((3,));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_single.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32))') SELECT c0 FROM test_nullable_tuple_single;

-- Parquet V3 native reader single: single-element physically nullable struct
SELECT c0 FROM file(currentDatabase() || '_04065_single.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32))');

DROP TABLE test_nullable_tuple_single;

-- Deeply nested: nullable tuple inside nullable tuple
DROP TABLE IF EXISTS test_nullable_tuple_deep;
CREATE TABLE test_nullable_tuple_deep (c0 Nullable(Tuple(Nullable(Tuple(UInt32, String)), UInt64))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_deep VALUES (((1, 'a'), 10)), (NULL), ((NULL, 20)), (((4, 'd'), 40));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_deep.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_deep;

-- Each nullable group gets a null map at its own definition level, so an outer NULL and an inner
-- NULL are distinct at any nesting depth.
SELECT c0 FROM file(currentDatabase() || '_04065_deep.parquet', 'Parquet', 'c0 Nullable(Tuple(Nullable(Tuple(UInt32, String)), UInt64))');

DROP TABLE test_nullable_tuple_deep;

-- Nullable tuple with Array element
DROP TABLE IF EXISTS test_nullable_tuple_arr;
CREATE TABLE test_nullable_tuple_arr (c0 Nullable(Tuple(Array(UInt32), String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_arr VALUES (([1, 2], 'a')), (NULL), (([3], 'c'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_arr.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_arr;

-- An Array element adds a repetition level below the group; the group null map is read at the
-- group's own level and skips values that continue an array below it, so it stays one entry per row.
SELECT c0 FROM file(currentDatabase() || '_04065_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(Array(UInt32), String))');

DROP TABLE test_nullable_tuple_arr;

-- Multiple nullable tuple columns
DROP TABLE IF EXISTS test_nullable_tuple_multi;
CREATE TABLE test_nullable_tuple_multi (c0 Nullable(Tuple(UInt32, String)), c1 Nullable(Tuple(Float64))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_multi VALUES ((1, 'a'), (1.5)), (NULL, (2.5)), ((3, 'c'), NULL);

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_multi.parquet', 'Parquet') SELECT c0, c1 FROM test_nullable_tuple_multi;

-- Parquet V3 native reader multi col: two independent physically nullable structs
SELECT c0, c1 FROM file(currentDatabase() || '_04065_multi.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String)), c1 Nullable(Tuple(Float64))');

DROP TABLE test_nullable_tuple_multi;

-- Type hint mismatch: file has a REQUIRED Tuple group, read as Nullable(Tuple(...)) (issue #109605).
-- A REQUIRED group is always defined, so the outer Nullable is always-non-null and reading it as
-- Nullable(Tuple) is lossless and now supported.
DROP TABLE IF EXISTS test_nullable_tuple_mismatch2;
CREATE TABLE test_nullable_tuple_mismatch2 (c0 Tuple(UInt32, String)) ENGINE = Memory;
INSERT INTO test_nullable_tuple_mismatch2 VALUES ((1, 'a')), ((2, 'b'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_mismatch2.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_mismatch2;

-- Parquet V3 native reader: read a non-nullable (REQUIRED group) file as Nullable(Tuple)
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_mismatch2.parquet', 'Parquet', 'c0 Nullable(Tuple(UInt32, String))');

-- Same REQUIRED group, requested as Nullable(Tuple) with named, reordered subset of elements
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_mismatch2.parquet', 'Parquet', 'c0 Nullable(Tuple(`2` String, `1` UInt32))');

DROP TABLE test_nullable_tuple_mismatch2;

-- Physically nullable outer struct with a REQUIRED nested struct (all-REQUIRED subtree): the outer
-- group's def-level null map is reconstructed and the nested tuple is preserved (issue #109605).
DROP TABLE IF EXISTS test_nullable_tuple_nested_required;
CREATE TABLE test_nullable_tuple_nested_required (c0 Nullable(Tuple(inner Tuple(a UInt32, b String), c UInt64))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_nested_required VALUES (((1, 'a'), 10)), (NULL), (((3, 'c'), 30));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_nested_required.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_nested_required;

SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_nested_required.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(a UInt32, b String), c UInt64))') ORDER BY c0.c;

DROP TABLE test_nullable_tuple_nested_required;

-- Schema inference: inferred type with toTypeName
DROP TABLE IF EXISTS test_nullable_tuple_describe;
CREATE TABLE test_nullable_tuple_describe (c0 Nullable(Tuple(UInt32, String))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_describe VALUES ((1, 'a')), (NULL), ((3, 'c'));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_describe.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_describe;

-- Parquet V3 native reader: an OPTIONAL group with an all-REQUIRED subtree is inferred as
-- Nullable(Tuple), so the struct-level NULL survives inference.
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_describe.parquet', 'Parquet');

DROP TABLE test_nullable_tuple_describe;

-- Array(Nullable(Tuple)) flattened via import_nested
DROP TABLE IF EXISTS test_nullable_tuple_import_nested;
CREATE TABLE test_nullable_tuple_import_nested (c0 Array(Nullable(Tuple(a UInt32, b String)))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_import_nested VALUES ([(1, 'a'), NULL, (3, 'c')]);

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_import_nested.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_import_nested;

-- Parquet V3 native reader import_nested
-- This works because V3 reader sees the already-flattened column names (c0.a, c0.b), not the Nullable(Tuple(...))
SELECT * FROM file(currentDatabase() || '_04065_import_nested.parquet', 'Parquet', '`c0.a` Array(Nullable(UInt32)), `c0.b` Array(Nullable(String))');

DROP TABLE test_nullable_tuple_import_nested;

-- Array(Nullable(Tuple)) without named elements (not yet supported)
DROP TABLE IF EXISTS test_nullable_tuple_arr_unnamed;
CREATE TABLE test_nullable_tuple_arr_unnamed (c0 Array(Nullable(Tuple(UInt32, String)))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_arr_unnamed VALUES ([(1, 'a'), NULL, (3, 'c')]);

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_arr_unnamed.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_arr_unnamed;

-- Parquet V3 native reader unnamed: Array(Nullable(Tuple)) with an all-REQUIRED tuple subtree. An
-- array ancestor is not an optional struct-group ancestor (array nulls become empty arrays), so
-- each leaf's null map is exactly the per-element tuple null map and the tuple is wrapped losslessly.
SELECT c0 FROM file(currentDatabase() || '_04065_arr_unnamed.parquet', 'Parquet', 'c0 Array(Nullable(Tuple(UInt32, String)))');

DROP TABLE test_nullable_tuple_arr_unnamed;

-- Array(Nullable(Tuple)) with Array element inside: import_nested flattens
DROP TABLE IF EXISTS test_nullable_tuple_arr_nested_elem;
CREATE TABLE test_nullable_tuple_arr_nested_elem (c0 Array(Nullable(Tuple(a UInt32, b Array(UInt32))))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_arr_nested_elem VALUES ([(1, [10, 20]), NULL, (3, [30])]);

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_arr_nested_elem.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_arr_nested_elem;

-- Parquet V3 native reader import_nested
SELECT * FROM file(currentDatabase() || '_04065_arr_nested_elem.parquet', 'Parquet', '`c0.a` Array(Nullable(UInt32)), `c0.b` Array(Array(UInt32))');

DROP TABLE test_nullable_tuple_arr_nested_elem;

-- LowCardinality(Nullable(String)) hint with no physical nulls in the file: the reader must still wrap the column as nullable
DROP TABLE IF EXISTS test_nullable_tuple_lc_string;
CREATE TABLE test_nullable_tuple_lc_string (c0 String) ENGINE = Memory;
INSERT INTO test_nullable_tuple_lc_string VALUES ('hello'), ('world');

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_lc_str.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_lc_string;

-- Parquet V3 native reader: no physical nulls, LowCardinality(Nullable(String)) hint
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_lc_str.parquet', 'Parquet', 'c0 LowCardinality(Nullable(String))');

DROP TABLE test_nullable_tuple_lc_string;

-- REQUIRED inner group under an OPTIONAL outer group, inner subcolumn requested as Nullable(Tuple).
-- The inner group is defined exactly where the outer one is, so reporting the inner tuple as NULL
-- where the outer struct is NULL is the faithful answer rather than a dropped null.
DROP TABLE IF EXISTS test_nullable_tuple_opt_ancestor;
CREATE TABLE test_nullable_tuple_opt_ancestor (c0 Nullable(Tuple(inner Tuple(a UInt32)))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_opt_ancestor VALUES (((1,),)), (NULL), (((3,),));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_opt_ancestor;

SELECT `c0.inner` FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', '`c0.inner` Nullable(Tuple(a UInt32))');

-- Both groups requested as Nullable(Tuple) at once: they share the definition level and the leaf
-- their null maps come from, so each needs its own map. The outer NULL hides the inner group in c0
-- and in c0.inner, so read the inner group out of the struct, where it must still be NULL.
SELECT c0 FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a UInt32))))');
SELECT c0.inner, c0.inner IS NULL FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a UInt32))))');
SELECT assumeNotNull(c0).inner AS inner_group, inner_group IS NULL FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a UInt32))))');
SELECT c0 FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(z UInt32)))');
SELECT `c0.inner` FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', '`c0.inner` Tuple(z UInt32)') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT `c0.inner` FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', '`c0.inner` Tuple(a Nullable(UInt32))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_opt_ancestor.parquet', 'Parquet', 'c0 Tuple(inner Tuple(a Nullable(UInt32)))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

DROP TABLE test_nullable_tuple_opt_ancestor;

-- Physically nullable struct read as Nullable(Tuple) where every requested element is missing: the group null map is read
-- from the definition levels of one of its leaves.
DROP TABLE IF EXISTS test_nullable_tuple_all_missing;
CREATE TABLE test_nullable_tuple_all_missing (c0 Nullable(Tuple(a UInt32, b UInt64))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_all_missing VALUES ((1, 10)), (NULL), ((3, 30));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_all_missing.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_all_missing;

SELECT c0 FROM file(currentDatabase() || '_04065_all_missing.parquet', 'Parquet', 'c0 Nullable(Tuple(z String))') SETTINGS input_format_parquet_allow_missing_columns = 1;
SELECT count() FROM file(currentDatabase() || '_04065_all_missing.parquet', 'Parquet', 'c0 Nullable(Tuple(z String))') WHERE c0 IS NULL;
SELECT c0 FROM file(currentDatabase() || '_04065_all_missing.parquet', 'Parquet', 'c0 Tuple(z String)') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_all_missing.parquet', 'Parquet', 'c0 Tuple(a Nullable(UInt32))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_no_null.parquet', 'Parquet') SELECT CAST(tuple(toUInt32(1)), 'Nullable(Tuple(a UInt32))') AS c0;
SELECT c0 FROM file(currentDatabase() || '_04065_no_null.parquet', 'Parquet', 'c0 Tuple(a Nullable(UInt32))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_no_null.parquet', 'Parquet', 'c0 Tuple(z UInt32)') SETTINGS input_format_null_as_default = 0;
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_all_missing_arr.parquet', 'Parquet') SELECT [CAST((1, 10), 'Nullable(Tuple(a UInt32, b UInt64))'), NULL] AS c0;
SELECT c0 FROM file(currentDatabase() || '_04065_all_missing_arr.parquet', 'Parquet', 'c0 Array(Nullable(Tuple(z String)))');
SELECT c0 FROM file(currentDatabase() || '_04065_all_missing_arr.parquet', 'Parquet', 'c0 Array(Tuple(z String))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }

DROP TABLE test_nullable_tuple_all_missing;

-- A REQUIRED inner group requested as Nullable(Tuple) (case 2) with every element requested inside it
-- missing: its null map is read from one of its leaves (inner.a), so it is NULL where the outer struct is.
DROP TABLE IF EXISTS test_nullable_tuple_req_inner_all_missing;
CREATE TABLE test_nullable_tuple_req_inner_all_missing (c0 Nullable(Tuple(inner Tuple(a UInt32), b UInt32))) ENGINE = Memory;
INSERT INTO test_nullable_tuple_req_inner_all_missing VALUES (((1,), 10)), (NULL), (((3,), 30));

INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_req_inner_all_missing.parquet', 'Parquet') SELECT c0 FROM test_nullable_tuple_req_inner_all_missing;

SELECT c0, assumeNotNull(c0).inner IS NULL FROM file(currentDatabase() || '_04065_req_inner_all_missing.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(z UInt32)), b UInt32))') SETTINGS input_format_parquet_allow_missing_columns = 1;

-- The leaf it is read from holds a NULL that is the element's own, not the group's: with
-- input_format_null_as_default = 0 that leaf is not read as a value, so it does not throw.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_req_inner_all_missing_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(a Nullable(UInt32)), b UInt32))')
    SELECT * FROM values('c0 Nullable(Tuple(inner Tuple(a Nullable(UInt32)), b UInt32))', ((tuple(NULL), 10)), (NULL), ((tuple(3), 30)));
SELECT c0 FROM file(currentDatabase() || '_04065_req_inner_all_missing_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(z UInt32)), b UInt32))') SETTINGS input_format_parquet_allow_missing_columns = 1, input_format_null_as_default = 0;

-- Leaving the inner group as a plain Tuple reads: a REQUIRED group is never null on its own, so
-- nothing is dropped by not reporting it as Nullable, and the outer nulls still come from b.
SELECT c0 FROM file(currentDatabase() || '_04065_req_inner_all_missing.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(z UInt32), b UInt32))') SETTINGS input_format_parquet_allow_missing_columns = 1;

-- Requesting the element that does exist makes the same inner Nullable(Tuple) readable, and it is
-- NULL where the outer struct is (visible only from under assumeNotNull, which the outer map hides).
SELECT c0, assumeNotNull(c0).inner AS inner_group, inner_group IS NULL FROM file(currentDatabase() || '_04065_req_inner_all_missing.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a UInt32)), b UInt32))');

DROP TABLE test_nullable_tuple_req_inner_all_missing;

-- Array as the only element. A struct-NULL row must occupy exactly one level entry, not one per
-- value the nested array holds there; nullIf keeps that array non-empty, which VALUES and CAST of a
-- literal do not (they leave it empty, which hides the difference).
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_arr_only.parquet', 'Parquet', 'c0 Nullable(Tuple(b Array(UInt32)))')
    SELECT nullIf(tuple([toUInt32(number), toUInt32(number + 1)]), tuple([toUInt32(1), toUInt32(2)])) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_arr_only.parquet', 'Parquet', 'c0 Nullable(Tuple(b Array(UInt32)))');

-- Map element: the key_value group is repeated, so the group null map skips its continuations. Two
-- entries per map to have continuations at all, nullIf to keep the map non-empty where the struct is
-- NULL (an empty one adds no level, which hides the difference), and a second read without the clean
-- scalar element, which is otherwise preferred as the leaf the group null map is derived from.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_map.parquet', 'Parquet', 'c0 Nullable(Tuple(a UInt32, m Map(String, UInt32)))')
    SELECT nullIf(tuple(toUInt32(number), map('k', toUInt32(number), 'j', toUInt32(number + 10))), tuple(toUInt32(1), map('k', toUInt32(1), 'j', toUInt32(11)))) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_map.parquet', 'Parquet', 'c0 Nullable(Tuple(a UInt32, m Map(String, UInt32)))');
SELECT c0 FROM file(currentDatabase() || '_04065_map.parquet', 'Parquet', 'c0 Nullable(Tuple(m Map(String, UInt32)))');

-- Requested subset of a group with one REQUIRED and one OPTIONAL element. The null map has to come
-- from a leaf that is actually materialized, so both halves of the subset must read the struct NULL.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_subset.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(UInt32), b UInt32))')
    SELECT if(number = 1, NULL, tuple(toUInt32(number), toUInt32(number + 10))) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_subset.parquet', 'Parquet', 'c0 Nullable(Tuple(b UInt32))');
SELECT c0 FROM file(currentDatabase() || '_04065_subset.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(UInt32)))');

-- LowCardinality(Nullable(...)) element.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_lc_elem.parquet', 'Parquet', 'c0 Nullable(Tuple(a LowCardinality(Nullable(String)), b UInt32))')
    SELECT if(number = 1, NULL, tuple(toString(number), toUInt32(number))) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_lc_elem.parquet', 'Parquet', 'c0 Nullable(Tuple(a LowCardinality(Nullable(String)), b UInt32))');

-- A null a nullable group explains is default-filled, but a null the element itself carries is still
-- refused for a non-Nullable element hint under input_format_null_as_default = 0. Row 1 is a NULL
-- struct, row 2 is a struct whose element a is NULL.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_i2.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))')
    SELECT if(number = 1, NULL, tuple(if(number = 2, NULL, toInt32(number)), toInt32(number))) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_i2.parquet', 'Parquet', 'c0 Nullable(Tuple(a Int32, b Int32))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_i2.parquet', 'Parquet', 'c0 Nullable(Tuple(a Int32, b Int32))');

-- Same hint over a file whose only nulls are the group's: accepted even at null_as_default = 0.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_i2b.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))')
    SELECT if(number = 1, NULL, tuple(toInt32(number), toInt32(number))) FROM numbers(3);

SELECT c0 FROM file(currentDatabase() || '_04065_i2b.parquet', 'Parquet', 'c0 Nullable(Tuple(a Int32, b Int32))') SETTINGS input_format_null_as_default = 0;

-- The same for a nested struct read as a plain Tuple: a NULL of its own is refused at null_as_default = 0,
-- as without the Nullable outer struct, while a NULL of the outer struct is not its own.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a Int32)), b Int32))')
    SELECT CAST(tuple(NULL, 1), 'Nullable(Tuple(inner Nullable(Tuple(a Int32)), b Int32))');
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_outer_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(a Int32)), b Int32))')
    SELECT if(number = 1, NULL, tuple(tuple(toInt32(number)), toInt32(number))) FROM numbers(3);
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_inner_null_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(arr Array(Nullable(Tuple(a Int32)))))')
    SELECT CAST(tuple([tuple(1), NULL]), 'Nullable(Tuple(arr Array(Nullable(Tuple(a Int32)))))');

SELECT c0 FROM file(currentDatabase() || '_04065_inner_null.parquet', 'Parquet', 'c0 Tuple(inner Tuple(a Nullable(Int32)), b Int32)') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(a Nullable(Int32)), b Int32))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(z Nullable(Int32)), b Int32))') SETTINGS input_format_null_as_default = 0, input_format_parquet_allow_missing_columns = 1; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(a Nullable(Int32)), b Int32))');
SELECT c0 FROM file(currentDatabase() || '_04065_outer_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(a Nullable(Int32)), b Int32))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_inner_null_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(arr Array(Tuple(a Nullable(Int32)))))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_inner_null_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(arr Array(Tuple(a Nullable(Int32)))))');

-- A Geometry element holds a NULL of its own, so at null_as_default = 0 its NULL and a NULL of a Nullable
-- struct around it are kept, while a NULL of a struct read as a plain Tuple is refused.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_geo.parquet', 'Parquet', 'c0 Nullable(Tuple(g Nullable(String), b Int32))')
    WITH unhex('010100000000000000000008400000000000001040') AS p
    SELECT arrayJoin(CAST([tuple(p, 0), NULL, tuple(NULL, 2)], 'Array(Nullable(Tuple(g Nullable(String), b Int32)))'));
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_geo_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(g Nullable(String)))))')
    SELECT CAST(tuple(NULL), 'Nullable(Tuple(inner Nullable(Tuple(g Nullable(String)))))');
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_geo_outer_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(g Nullable(String)))))')
    SELECT CAST(NULL, 'Nullable(Tuple(inner Nullable(Tuple(g Nullable(String)))))');
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_geo_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(arr Array(Nullable(Tuple(g Nullable(String))))))')
    WITH unhex('010100000000000000000008400000000000001040') AS p
    SELECT arrayJoin(CAST([tuple([tuple(p), NULL, tuple(NULL)]), NULL, tuple([])], 'Array(Nullable(Tuple(arr Array(Nullable(Tuple(g Nullable(String)))))))'));

SELECT c0 FROM file(currentDatabase() || '_04065_geo.parquet', 'Parquet', 'c0 Nullable(Tuple(g Geometry, b Int32))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_geo_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(g Geometry))))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_geo_inner_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(g Geometry)))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_geo_inner_null.parquet', 'Parquet', 'c0 Tuple(inner Nullable(Tuple(g Geometry)))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_geo_outer_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Nullable(Tuple(g Geometry))))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_geo_outer_null.parquet', 'Parquet', 'c0 Nullable(Tuple(inner Tuple(g Geometry)))') SETTINGS input_format_null_as_default = 0;
SELECT c0 FROM file(currentDatabase() || '_04065_geo_outer_null.parquet', 'Parquet', 'c0 Tuple(inner Nullable(Tuple(g Geometry)))') SETTINGS input_format_null_as_default = 0; -- { serverError CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN }
SELECT c0 FROM file(currentDatabase() || '_04065_geo_arr.parquet', 'Parquet', 'c0 Nullable(Tuple(arr Array(Nullable(Tuple(g Geometry)))))') SETTINGS input_format_null_as_default = 0;

-- A Variant element is an OPTIONAL group of two leaves, so a NULL Variant in a present struct stays distinct
-- from a NULL struct, also when the Variant is the only element.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_variant.parquet', 'Parquet', 'c0 Nullable(Tuple(a Variant(String, UUID), b Int8))')
    VALUES (('x', 1)), (NULL), ((NULL, 2)), (('00000000-0000-0000-0000-000000000003', 3));
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_variant_only.parquet', 'Parquet', 'c0 Nullable(Tuple(a Variant(String, UUID)))')
    VALUES (('x')), (NULL), ((NULL));
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_variant_nested.parquet', 'Parquet', 'arr Array(Nullable(Tuple(a Variant(String, UUID)))), m Map(String, Nullable(Tuple(a Variant(String, UUID))))')
    VALUES ([('x'), NULL, (NULL)], {'x':('x'), 'null':NULL, 'null element':(NULL)}), ([], {});
SELECT c0, c0 IS NULL, variantType(c0.a) FROM file(currentDatabase() || '_04065_variant.parquet', 'Parquet', 'c0 Nullable(Tuple(a Variant(String, UUID), b Int8))');
SELECT c0 FROM file(currentDatabase() || '_04065_variant.parquet', 'Parquet', 'c0 Nullable(Tuple(a Variant(String, UUID), b Int8))') SETTINGS input_format_null_as_default = 0;
SELECT c0, c0 IS NULL FROM file(currentDatabase() || '_04065_variant_only.parquet', 'Parquet', 'c0 Nullable(Tuple(a Variant(String, UUID)))');
SELECT arr, m FROM file(currentDatabase() || '_04065_variant_nested.parquet', 'Parquet', 'arr Array(Nullable(Tuple(a Variant(String, UUID)))), m Map(String, Nullable(Tuple(a Variant(String, UUID))))');
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_variant.parquet', 'Parquet');

-- An array between two nullable groups: the outer group's map is keyed on its own level, so a NULL
-- struct stays distinct from a struct holding an empty array.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_between.parquet', 'Parquet', 'c0 Nullable(Tuple(b Array(Nullable(Tuple(c UInt32)))))')
    SELECT arrayJoin(CAST([tuple([tuple(1), NULL]), NULL, tuple([])], 'Array(Nullable(Tuple(b Array(Nullable(Tuple(c UInt32))))))'));

SELECT c0, c0 IS NULL FROM file(currentDatabase() || '_04065_between.parquet', 'Parquet', 'c0 Nullable(Tuple(b Array(Nullable(Tuple(c UInt32)))))');

-- Multiple row groups and pages, with struct NULLs and element NULLs interleaved: a group null map
-- is accumulated page by page, so the batch and page sizes are set small enough to put several pages
-- in each column chunk; the row group size alone leaves one page per chunk.
-- 334 = multiples of 3 in [0, 1000); 133 = multiples of 5 that are not multiples of 15.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_mrg.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))')
    SELECT if(number % 3 = 0, NULL, tuple(if(number % 5 = 0, NULL, toInt32(number)), toInt32(number))) FROM numbers(1000)
    SETTINGS output_format_parquet_row_group_size = 100, output_format_parquet_batch_size = 16,
             output_format_parquet_data_page_size = 64;

SELECT count(), countIf(c0 IS NULL), countIf(c0 IS NOT NULL AND c0.a IS NULL) FROM file(currentDatabase() || '_04065_mrg.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))');

-- ORC round-trips this shape already, so Parquet must agree with it value for value.
INSERT INTO TABLE FUNCTION file(currentDatabase() || '_04065_orc.orc', 'ORC', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))')
    SELECT if(number = 1, NULL, tuple(toInt32(number), toInt32(number))) FROM numbers(3);

SELECT (SELECT arraySort(groupArray(ifNull(toString(c0), 'NULL'))) FROM file(currentDatabase() || '_04065_orc.orc', 'ORC', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))'))
     = (SELECT arraySort(groupArray(ifNull(toString(c0), 'NULL'))) FROM file(currentDatabase() || '_04065_i2b.parquet', 'Parquet', 'c0 Nullable(Tuple(a Nullable(Int32), b Int32))'));

-- Inference names Nullable(Tuple(...)) for the shapes above too, so a struct NULL survives a read
-- with no type hint.
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_arr.parquet', 'Parquet');
SELECT c0, toTypeName(c0) FROM file(currentDatabase() || '_04065_deep.parquet', 'Parquet');
