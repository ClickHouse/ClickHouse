-- The HTTP connection-pool limits are applied on config reload via `HTTPConnectionPools::setLimits`.
SELECT name, changeable_without_restart
FROM system.server_settings
WHERE name LIKE '%\_connections\_%\_limit'
ORDER BY name;
