-- Tags: use-aho-corasick

-- The memory limit cannot stop an allocation inside the Rust build of the automaton, so the build must
-- check the limit before it starts. `currentDatabase` makes the needles unique, so the cache cannot
-- skip the build.

SELECT multiSearchAny(
    materialize('x'),
    arrayMap(i -> concat(currentDatabase(), hex(cityHash64(i))), range(1000))
)
SETTINGS max_memory_usage = 100000000;

SELECT multiSearchAny(
    materialize('x'),
    arrayMap(i -> concat(currentDatabase(), hex(cityHash64(i))), range(62500))
)
SETTINGS max_memory_usage = 100000000; -- { serverError MEMORY_LIMIT_EXCEEDED }
