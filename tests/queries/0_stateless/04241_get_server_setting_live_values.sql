-- Verify that getServerSetting returns the live value for settings that can change at runtime,
-- matching what system.server_settings reports for the same setting.

-- max_server_memory_usage defaults to 0 in the config but is auto-computed at startup from
-- max_server_memory_usage_to_ram_ratio * total RAM. Before the fix getServerSetting returned the
-- raw config value (0); now it returns the live computed limit, which is non-zero.
-- The exact value is auto-adjusted at runtime, so we only assert it is non-zero here rather than
-- comparing it against system.server_settings (which would race with the runtime adjustment).
SELECT getServerSetting('max_server_memory_usage') > 0
     AS max_server_memory_usage_is_live;

SELECT toUInt64(getServerSetting('max_concurrent_queries'))
     = toUInt64((SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'))
     AS max_concurrent_queries_matches;

SELECT toUInt64(getServerSetting('mark_cache_size'))
     = toUInt64((SELECT value FROM system.server_settings WHERE name = 'mark_cache_size'))
     AS mark_cache_size_matches;

-- Settings without a live override should still work and agree with system.server_settings.
SELECT toString(getServerSetting('mark_cache_policy'))
     = (SELECT value FROM system.server_settings WHERE name = 'mark_cache_policy')
     AS mark_cache_policy_matches;

-- keeper_hosts is not stored in the config; it is derived from the <zookeeper> config at query time.
-- system.server_settings reports the live endpoints; getServerSetting should report the same value.
SELECT toString(getServerSetting('keeper_hosts'))
     = (SELECT value FROM system.server_settings WHERE name = 'keeper_hosts')
     AS keeper_hosts_matches;

-- The client evaluates an INSERT ... VALUES expression itself and has none of the server caches, so it stores 0.
DROP TABLE IF EXISTS t_04241_client_values;
CREATE TABLE t_04241_client_values (v UInt64) ENGINE = Memory;
INSERT INTO t_04241_client_values SETTINGS async_insert = 0, send_table_structure_on_insert_with_inline_data = 1 VALUES (getServerSetting('mark_cache_size'));
SELECT v FROM t_04241_client_values;
DROP TABLE t_04241_client_values;
