-- A Distributed table may declare a column with another type than the shard table has. With an asynchronous INSERT
-- (insert_distributed_sync = 0) the directory monitor converts the stored block when it sends the batch; the conversion
-- takes the settings of the INSERT and of SYSTEM FLUSH DISTRIBUTED.

DROP TABLE IF EXISTS dist_async_d;
DROP TABLE IF EXISTS dist_async_batch_d;
DROP TABLE IF EXISTS dist_async;

CREATE TABLE dist_async (id UInt64, v IPv4) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_async_d (id UInt64, v String) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_async);
CREATE TABLE dist_async_batch_d (id UInt64, v String) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_async) SETTINGS background_insert_batch = 1;

-- The shard is this server: the blocks go to the directory only with prefer_localhost_replica = 0.
SYSTEM STOP DISTRIBUTED SENDS dist_async_d;
SYSTEM STOP DISTRIBUTED SENDS dist_async_batch_d;
SET prefer_localhost_replica = 0;

-- A String that is not an address: the setting turns it into the default value.
SET cast_ipv4_ipv6_default_on_conversion_error = 1;
INSERT INTO dist_async_d VALUES (1, 'not an address');
SYSTEM FLUSH DISTRIBUTED dist_async_d;
SELECT * FROM dist_async ORDER BY id;

-- The same with the files of the directory sent in one batch.
INSERT INTO dist_async_batch_d VALUES (2, 'not an address');
SYSTEM FLUSH DISTRIBUTED dist_async_batch_d;
SELECT * FROM dist_async ORDER BY id;

-- Without the setting it is an error; the block stays in the directory.
SET cast_ipv4_ipv6_default_on_conversion_error = 0;
INSERT INTO dist_async_d VALUES (3, 'not an address');
SYSTEM FLUSH DISTRIBUTED dist_async_d; -- {serverError 675}

-- The SETTINGS of the flush are the settings of the send too.
SYSTEM FLUSH DISTRIBUTED dist_async_d SETTINGS cast_ipv4_ipv6_default_on_conversion_error = 1;
SELECT * FROM dist_async ORDER BY id;

-- The settings of the flush are applied on top of those of the INSERT.
SET cast_ipv4_ipv6_default_on_conversion_error = 1;
INSERT INTO dist_async_d VALUES (4, 'not an address');
SYSTEM FLUSH DISTRIBUTED dist_async_d SETTINGS cast_ipv4_ipv6_default_on_conversion_error = 0; -- {serverError 675}
SYSTEM FLUSH DISTRIBUTED dist_async_d;
SELECT * FROM dist_async ORDER BY id;

DROP TABLE dist_async_d;
DROP TABLE dist_async_batch_d;
DROP TABLE dist_async;

-- With the default settings the same shows through JSON: a literal path next to the paths under it is valid by default.
DROP TABLE IF EXISTS dist_async_json_d;
DROP TABLE IF EXISTS dist_async_json;

CREATE TABLE dist_async_json (id UInt64, j JSON(max_dynamic_paths = 64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_async_json_d (id UInt64, j JSON) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_async_json);
SYSTEM STOP DISTRIBUTED SENDS dist_async_json_d;

INSERT INTO dist_async_json_d VALUES (1, '{"exception": "x", "exception.message": "y"}');
SYSTEM FLUSH DISTRIBUTED dist_async_json_d;
SELECT * FROM dist_async_json;

DROP TABLE dist_async_json_d;
DROP TABLE dist_async_json;
