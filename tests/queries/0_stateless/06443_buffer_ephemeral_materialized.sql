SET insert_allow_materialized_columns = 0;
SET async_insert = 0;

CREATE TABLE dst
(
    id UInt64,
    e String EPHEMERAL '',
    h UInt64 DEFAULT length(e),
    m UInt64 MATERIALIZED length(e),
    twice UInt64 MATERIALIZED m * 2
) ENGINE = Memory;

CREATE TABLE buf AS dst
ENGINE = Buffer(currentDatabase(), dst, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);

INSERT INTO dst (id, e) VALUES (1, 'hello_world');
INSERT INTO buf (id, e) VALUES (2, 'hello_world'), (3, 'abc');
SELECT id, h, m, twice FROM buf ORDER BY id;

-- The flush drops columns that the destination can recompute.
SET send_logs_level = 'error';
OPTIMIZE TABLE buf;
SELECT id, h, m, twice FROM dst ORDER BY id;

-- A different expression in the buffer must not override the destination's calculation.
CREATE TABLE different (id UInt64, e String EPHEMERAL '', m UInt64 MATERIALIZED length(e) + 1)
ENGINE = Buffer(currentDatabase(), dst, 1, 3600, 7200, 1000000, 2000000, 100000000, 200000000);
INSERT INTO different (id) VALUES (4);
OPTIMIZE TABLE different;
SELECT id, m FROM dst WHERE id = 4;

DROP TABLE different, buf, dst;
