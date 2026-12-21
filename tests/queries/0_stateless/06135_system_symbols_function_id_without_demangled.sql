-- Tags: use-xray
-- Tag use-xray: system.symbols has the columns symbol_demangled and function_id only in a build with XRay.

-- Columns of system.symbols, as documented in docs/reference/system-tables/symbols.mdx: `symbol` is the
-- mangled name, `function_id` is the id in the XRay instrumentation map and is NULL for a function that is
-- not instrumented, `address_begin` and `address_end` are offsets inside the main executable.
-- Reading function_id without symbol_demangled had no test: the table then loads the instrumentation map,
-- looks every symbol up in it, and fills no demangled name.

SET allow_introspection_functions = 1;

-- Every symbol has a name, some functions are in the XRay instrumentation map, most are not,
-- and a symbol ends after it begins.
SELECT count() > 0,
       countIf(function_id IS NOT NULL) > 0,
       countIf(function_id IS NULL) > 0,
       countIf(symbol != '') = count(),
       min(address_begin) < max(address_end)
FROM system.symbols
SETTINGS max_block_size = 65536;
