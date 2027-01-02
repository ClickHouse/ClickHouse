-- The query plan cache limits are applied on config reload, so `system.server_settings` reports them as changeable without restart.
SELECT name, changeable_without_restart
FROM system.server_settings
WHERE name IN ('query_plan_cache.max_size_in_bytes', 'query_plan_cache.max_entries')
ORDER BY name;
