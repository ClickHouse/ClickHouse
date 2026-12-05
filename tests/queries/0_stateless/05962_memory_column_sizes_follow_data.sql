-- The column sizes of a Memory table are cached for one state of its data, so they must follow every change of it.

DROP TABLE IF EXISTS t_memory_column_sizes;
CREATE TABLE t_memory_column_sizes (a UInt64, b UInt8) ENGINE = Memory;

SELECT 'empty', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;

INSERT INTO t_memory_column_sizes SELECT number, number FROM numbers(1000);
SELECT 'insert', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;
SELECT 'again', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;

INSERT INTO t_memory_column_sizes SELECT number, number FROM numbers(500);
SELECT 'second insert', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;

ALTER TABLE t_memory_column_sizes DELETE WHERE a < 100 SETTINGS mutations_sync = 1;
SELECT 'mutation', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;

TRUNCATE TABLE t_memory_column_sizes;
SELECT 'truncate', name, data_compressed_bytes FROM system.columns WHERE database = currentDatabase() AND table = 't_memory_column_sizes' ORDER BY name;

DROP TABLE t_memory_column_sizes;
