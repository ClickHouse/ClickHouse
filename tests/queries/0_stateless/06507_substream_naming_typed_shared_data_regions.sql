-- The regions of a SHARED typed path name its substreams in the part's naming scheme: under `namespaced` the tuple
-- elements `x.y` and `x` with `y` have different streams, which must not share a region.

DROP TABLE IF EXISTS t_naming_regions;

CREATE TABLE t_naming_regions (j JSON(SHARED a Tuple(x Tuple(y UInt64), `x.y` UInt64)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'namespaced',
    object_typed_shared_data_serialization_version = 'v2';

INSERT INTO t_naming_regions VALUES ('{"a":{"x":{"y":42},"x.y":73}}');

SELECT j.a FROM t_naming_regions;
SELECT j.a.x, tupleElement(j.a, 'x.y') FROM t_naming_regions;
SELECT j FROM t_naming_regions;

DROP TABLE t_naming_regions;

-- A `basic` part names the substreams of its regions as before.
CREATE TABLE t_naming_regions (j JSON(SHARED a Tuple(x Tuple(y UInt64), z UInt64)))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, substream_naming_version = 'basic',
    object_typed_shared_data_serialization_version = 'v2';

INSERT INTO t_naming_regions VALUES ('{"a":{"x":{"y":42},"z":73}}');

SELECT j.a FROM t_naming_regions;
SELECT j.a.x.y, j.a.z FROM t_naming_regions;

DROP TABLE t_naming_regions;
