-- Tags: no-fasttest
-- The fasttest build does not include Protobuf.

-- A present default value must remain distinguishable from an absent field.
CREATE TEMPORARY TABLE protobuf_nullable_defaults
(
    id UInt8,
    i32 Nullable(Int32),
    i64 Nullable(Int64),
    s Nullable(String),
    lc LowCardinality(Nullable(String)),
    f Nullable(Float64),
    e Nullable(Enum8('first' = 1, 'second' = 2)),
    n Int32,
    t String
) ENGINE = File(Protobuf);

INSERT INTO protobuf_nullable_defaults VALUES
    (1, 0, 0, '', '', 0, 'first', 0, ''),
    (2, NULL, NULL, NULL, NULL, NULL, NULL, 0, ''),
    (3, -42, 42, 'abc', 'abc', -1.5, 'second', -42, 'xyz'),
    (4, 42, -42, NULL, '', 1.5, NULL, 42, '');

SELECT (id, i32, i64, s, lc, f, e, n, t) FROM protobuf_nullable_defaults ORDER BY id;

DROP TEMPORARY TABLE protobuf_nullable_defaults;

-- The synthetic `oneof` `_fooBar` of the optional field `fooBar` must not claim the real column `_FOObar`
-- as its presence column with `input_format_protobuf_oneof_presence`.
CREATE TEMPORARY TABLE protobuf_presence_collision
(
    fooBar Nullable(Int32),
    _FOObar UInt32
) ENGINE = File(Protobuf) SETTINGS input_format_protobuf_oneof_presence = 1;

INSERT INTO protobuf_presence_collision VALUES (1, 42), (NULL, 99);
SELECT * FROM protobuf_presence_collision;
DROP TEMPORARY TABLE protobuf_presence_collision;

CREATE TEMPORARY TABLE protobuf_presence_collision_string
(
    fooBar Nullable(Int32),
    _FOObar String
) ENGINE = File(Protobuf) SETTINGS input_format_protobuf_oneof_presence = 1;

INSERT INTO protobuf_presence_collision_string VALUES (1, 'a'), (NULL, 'b');
SELECT * FROM protobuf_presence_collision_string;
DROP TEMPORARY TABLE protobuf_presence_collision_string;
