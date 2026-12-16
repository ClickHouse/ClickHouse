-- The argument `include` of a dynamic disk adds a section of the substitutions file of the server to the
-- configuration of the disk. It is disabled by default (the setting `dynamic_disk_allow_include`), and the
-- definition is refused before anything of the disk is created.

DROP TABLE IF EXISTS t_include;

CREATE TABLE t_include (a Int32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = local, path = 'disk_06254/', include = 'some_section'); -- { serverError ACCESS_DENIED }

-- In a nested disk as well.
CREATE TABLE t_include (a Int32) ENGINE = MergeTree ORDER BY tuple()
SETTINGS disk = disk(type = cache, path = 'cache_06254/', max_size = '1Mi',
    disk = disk(type = local, path = 'disk_06254/', include = 'some_section')); -- { serverError ACCESS_DENIED }

SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 't_include';
