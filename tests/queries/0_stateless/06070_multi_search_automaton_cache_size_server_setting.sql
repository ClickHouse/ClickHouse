-- Tags: use-aho-corasick

SELECT
    value,
    changeable_without_restart
FROM system.server_settings
WHERE name = 'multi_search_automaton_cache_size';
