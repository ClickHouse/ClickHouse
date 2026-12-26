-- A Distributed table may declare a column with another type than the shard table has. The initiator casts the blocks
-- it receives from the shard to its own header, and the blocks of an INSERT to the structure of the shard. Both casts
-- take the settings of the query, as the cast of a local plan does. The Distributed table points to this server, and
-- prefer_localhost_replica = 0 sends the query over the network.

DROP TABLE IF EXISTS dist_cast_read_d;
DROP TABLE IF EXISTS dist_cast_read;

CREATE TABLE dist_cast_read (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_cast_read_d (id UInt64, v IPv4) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_cast_read);

INSERT INTO dist_cast_read VALUES (1, 'not an address'), (2, '10.0.0.1');

-- A String that is not an address: the setting turns it into the default value.
SELECT * FROM dist_cast_read_d ORDER BY id SETTINGS prefer_localhost_replica = 0, cast_ipv4_ipv6_default_on_conversion_error = 1;
SELECT * FROM dist_cast_read_d ORDER BY id SETTINGS cast_ipv4_ipv6_default_on_conversion_error = 1;

-- Without the setting it is an error, over the network too.
SELECT * FROM dist_cast_read_d ORDER BY id SETTINGS prefer_localhost_replica = 0; -- {serverError 675}
SELECT * FROM dist_cast_read_d ORDER BY id; -- {serverError 675}

DROP TABLE dist_cast_read_d;
DROP TABLE dist_cast_read;

-- The cast of an INSERT through the Distributed table: the shard has IPv4, the Distributed table has String.
DROP TABLE IF EXISTS dist_cast_write_d;
DROP TABLE IF EXISTS dist_cast_write;

CREATE TABLE dist_cast_write (id UInt64, v IPv4) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_cast_write_d (id UInt64, v String) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_cast_write);

-- To the local shard by default, over the network with prefer_localhost_replica = 0.
SET insert_distributed_sync = 1;
SET cast_ipv4_ipv6_default_on_conversion_error = 1;
INSERT INTO dist_cast_write_d VALUES (1, 'not an address');
SET prefer_localhost_replica = 0;
INSERT INTO dist_cast_write_d VALUES (2, 'not an address');
SELECT * FROM dist_cast_write ORDER BY id;

SET cast_ipv4_ipv6_default_on_conversion_error = 0;
INSERT INTO dist_cast_write_d VALUES (3, 'not an address'); -- {serverError 675}

DROP TABLE dist_cast_write_d;
DROP TABLE dist_cast_write;

-- The same with a JSON column, where it shows with the default settings: the declarations differ, and a row with a
-- literal path next to the paths under it is valid by default (type_json_allow_duplicated_key_with_literal_and_nested_object).
SET prefer_localhost_replica = 1;
DROP TABLE IF EXISTS dist_cast_json_d;
DROP TABLE IF EXISTS dist_cast_json;

CREATE TABLE dist_cast_json (id UInt64, j JSON(max_dynamic_paths = 64)) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_cast_json_d (id UInt64, j JSON) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_cast_json);

INSERT INTO dist_cast_json VALUES (1, '{"a": "b"}'), (2, '{"exception": "x", "exception.message": "y", "exception.type": "z"}');

SELECT * FROM dist_cast_json_d ORDER BY id SETTINGS prefer_localhost_replica = 0;

-- The setting of the query reaches the cast.
SELECT * FROM dist_cast_json_d ORDER BY id SETTINGS prefer_localhost_replica = 0, type_json_allow_duplicated_key_with_literal_and_nested_object = 0; -- {serverError 117}

-- A local plan behaves the same.
SELECT * FROM dist_cast_json_d ORDER BY id;
SELECT * FROM dist_cast_json_d ORDER BY id SETTINGS type_json_allow_duplicated_key_with_literal_and_nested_object = 0; -- {serverError 117}

-- An INSERT through the Distributed table: to the local shard by default, over the network with prefer_localhost_replica = 0.
INSERT INTO dist_cast_json_d VALUES (3, '{"exception": "x", "exception.message": "y"}');
SET prefer_localhost_replica = 0;
INSERT INTO dist_cast_json_d VALUES (4, '{"exception": "x", "exception.message": "y"}');
SELECT id, arraySort(JSONAllPaths(j)) FROM dist_cast_json WHERE id IN (3, 4) ORDER BY id;

DROP TABLE dist_cast_json_d;
DROP TABLE dist_cast_json;

-- A JSON column that differs in a typed path of the Map type.
DROP TABLE IF EXISTS dist_cast_json_map_d;
DROP TABLE IF EXISTS dist_cast_json_map;

CREATE TABLE dist_cast_json_map (id UInt64, j JSON) ENGINE = MergeTree ORDER BY id;
CREATE TABLE dist_cast_json_map_d (id UInt64, j JSON(props Map(String, String))) ENGINE = Distributed('test_shard_localhost', currentDatabase(), dist_cast_json_map);

INSERT INTO dist_cast_json_map VALUES (1, '{"props": {"k": "v"}, "exception": "x", "exception.message": "y"}');

SELECT * FROM dist_cast_json_map_d ORDER BY id SETTINGS prefer_localhost_replica = 0;
SELECT * FROM dist_cast_json_map_d ORDER BY id SETTINGS prefer_localhost_replica = 0, type_json_allow_duplicated_key_with_literal_and_nested_object = 0; -- {serverError 117}

DROP TABLE dist_cast_json_map_d;
DROP TABLE dist_cast_json_map;
