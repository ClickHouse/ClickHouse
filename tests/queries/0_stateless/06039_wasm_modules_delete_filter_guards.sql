-- Tags: no-fasttest, no-msan
-- Tag no-fasttest: system.webassembly_modules is attached only when the build has a WebAssembly engine, which needs ENABLE_LIBRARIES (contrib/wasmtime-cmake/CMakeLists.txt).
-- Tag no-msan: contrib/wasmtime-cmake/CMakeLists.txt skips wasmtime under SANITIZE=memory, so the table is not attached at all.

-- Which mutation forms system.webassembly_modules accepts.
-- Expected behaviour source: StorageSystemWasmModules::checkMutationIsPossible --
-- "Only deletion by module name is supported on system.webassembly_modules.
--  The WHERE clause must be `name = 'module_name'` or `name LIKE 'pattern'`."
-- Every other form is rejected with BAD_ARGUMENTS. Only module names private to this
-- test are named, so nothing here depends on, or changes, the set of loaded modules.

-- Two mutation commands in one ALTER: the form carries no single module name.
ALTER TABLE system.webassembly_modules DELETE WHERE name = '06039_a', DELETE WHERE name = '06039_b'; -- { serverError BAD_ARGUMENTS }

-- A mutation command that is not a DELETE.
ALTER TABLE system.webassembly_modules UPDATE name = '06039_b' WHERE name = '06039_a'; -- { serverError BAD_ARGUMENTS }

-- A DELETE narrowed to a partition, and to a list of partitions: modules have no partitions.
ALTER TABLE system.webassembly_modules DELETE IN PARTITION '06039_p' WHERE name = '06039_a'; -- { serverError BAD_ARGUMENTS }
ALTER TABLE system.webassembly_modules DELETE IN PARTITION '06039_p', '06039_q' WHERE name = '06039_a'; -- { serverError BAD_ARGUMENTS }

-- The predicate is not a comparison at all, but the column itself.
DELETE FROM system.webassembly_modules WHERE name; -- { serverError BAD_ARGUMENTS }

-- The predicate is a function of one argument instead of a comparison of two.
DELETE FROM system.webassembly_modules WHERE notEmpty(name); -- { serverError BAD_ARGUMENTS }

-- The compared side is an expression, not a module name known before the mutation runs.
DELETE FROM system.webassembly_modules WHERE name = concat('06039', '_a'); -- { serverError BAD_ARGUMENTS }

-- The compared side is a literal, but not a string, so it names no module.
DELETE FROM system.webassembly_modules WHERE name = 1; -- { serverError BAD_ARGUMENTS }

-- The two documented forms are accepted. Neither module name exists, so both delete nothing.
DELETE FROM system.webassembly_modules WHERE name = '06039_no_such_module';
DELETE FROM system.webassembly_modules WHERE name LIKE '06039\\_no\\_such\\_module%';
SELECT count() FROM system.webassembly_modules WHERE name LIKE '06039\\_no\\_such\\_module%';
