-- The declared schema of a parameterized view is marked in its stored definition by `ENFORCED`:
-- the marker is written at `CREATE` time when `use_declared_schema_for_parameterized_views` is enabled,
-- and only a definition carrying it exposes and enforces its column list.

DROP VIEW IF EXISTS pv_marked;
DROP VIEW IF EXISTS pv_unmarked;

SELECT '-- enabled: the stored definition carries the marker, the schema is exposed';
SET use_declared_schema_for_parameterized_views = 1;
CREATE VIEW pv_marked (n UInt64) AS SELECT number AS n FROM numbers({p:UInt64});
SELECT position(create_table_query, 'ENFORCED') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'pv_marked';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'pv_marked';

SELECT '-- the marker survives reload, whatever the setting is';
SET use_declared_schema_for_parameterized_views = 0;
DETACH TABLE pv_marked;
ATTACH TABLE pv_marked;
SELECT position(create_table_query, 'ENFORCED') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'pv_marked';
SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = 'pv_marked';
SELECT * FROM pv_marked(p = 3);

SELECT '-- disabled: the list is dropped from the stored definition, no marker';
CREATE VIEW pv_unmarked (n UInt64, s String) AS SELECT number AS n FROM numbers({p:UInt64});
SELECT position(create_table_query, 'ENFORCED') > 0, position(create_table_query, 'String') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 'pv_unmarked';
SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = 'pv_unmarked';
SELECT * FROM pv_unmarked(p = 3);

SELECT '-- the marker cannot be written by hand while the feature is disabled';
CREATE VIEW pv_hand (n UInt64) ENFORCED AS SELECT number AS n FROM numbers({p:UInt64}); -- { serverError SUPPORT_IS_DISABLED }

SELECT '-- the marker is only for a parameterized view';
SET use_declared_schema_for_parameterized_views = 1;
CREATE VIEW pv_plain (n UInt64) ENFORCED AS SELECT number AS n FROM numbers(3); -- { serverError BAD_ARGUMENTS }

SELECT '-- formatting round trip';
SELECT formatQuerySingleLine('CREATE VIEW v (n UInt64) ENFORCED AS SELECT number AS n FROM numbers({p:UInt64})');

DROP VIEW pv_marked;
DROP VIEW pv_unmarked;
