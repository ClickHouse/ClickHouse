-- The structure of the `ytsaurus` table function is materialized under `uuid_type_version = 2` also when the call
-- has a `SETTINGS` clause, which does not take a positional slot.

SET enable_ytsaurus_table_function = 1;
SET uuid_type_version = 2;

CREATE VIEW v_without_settings AS SELECT * FROM ytsaurus('http://127.0.0.1:1', '//t', 'token', 'u UUID');
CREATE VIEW v_with_settings AS SELECT * FROM ytsaurus('http://127.0.0.1:1', '//t', 'token', 'u UUID', SETTINGS check_table_schema = 0);

SELECT table, type FROM system.columns WHERE database = currentDatabase() AND table IN ('v_without_settings', 'v_with_settings') ORDER BY table;

DROP VIEW v_without_settings;
DROP VIEW v_with_settings;
