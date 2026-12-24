-- Tags: no-asan, no-tsan, no-msan, no-ubsan, no-sanitize-coverage, no-llvm-coverage, no-darwin
-- no-darwin: source-line symbolization needs DWARF, which on Mach-O lives in a separate .dSYM bundle
-- that the standard macOS build does not produce (ELF embeds DWARF directly in the binary).

-- The `Release` build type and STRIP_DEBUG_SYMBOLS_AT_LINK strip the debug symbols at link time, without `-g0`.
SELECT '@@SKIP@@: No debug symbols' FROM system.build_options
WHERE (name = 'CXX_FLAGS' AND value LIKE '%-g0%') OR (name = 'LINK_FLAGS' AND value LIKE '%--strip-debug%') LIMIT 1;
SET log_queries = 1;
SET log_query_threads = 1;
SET query_profiler_real_time_period_ns = 100000000;
SELECT sleep(1);
SYSTEM FLUSH LOGS trace_log;

SELECT countIf(arrayExists(x -> x LIKE '%:%:%', lines)) > 1 FROM system.trace_log WHERE event_date >= yesterday() AND event_time >= now() - 600;
