-- The tables-loader pool sizes are applied on config reload via `AsyncLoader::setMaxThreads`.
SELECT name, changeable_without_restart
FROM system.server_settings
WHERE name IN ('tables_loader_foreground_pool_size', 'tables_loader_background_pool_size')
ORDER BY name;
