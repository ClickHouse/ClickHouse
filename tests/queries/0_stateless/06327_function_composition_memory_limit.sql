-- Tags: no-asan, no-tsan, no-msan
-- Sanitizers replace malloc and operator new, so the memory tracker does not see these allocations.

-- The copies that the function composition operator `|` makes are checked against max_memory_usage while they are made.
SELECT arrayMap((_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (_1 + _1) | (x -> 1), [1]) SETTINGS max_expanded_ast_elements = 1000000000, max_memory_usage = 100000000; -- { serverError MEMORY_LIMIT_EXCEEDED }
