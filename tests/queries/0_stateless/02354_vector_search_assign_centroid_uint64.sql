-- The dictionary form of assignCentroid returns the cid as UInt64, so ids above the UInt32 range work.
-- The array form keeps returning the position in the array as UInt32.

DROP DICTIONARY IF EXISTS centroids_dict;
DROP TABLE IF EXISTS centroids;

CREATE TABLE centroids (cid UInt64, vec Array(Float32)) ENGINE = MergeTree ORDER BY cid;
INSERT INTO centroids VALUES (5, [0, 0]), (4294967296, [10, 10]), (18446744073709551615, [20, 20]);

CREATE DICTIONARY centroids_dict (cid UInt64, vec Array(Float32))
PRIMARY KEY cid SOURCE(CLICKHOUSE(TABLE 'centroids')) LAYOUT(HASHED()) LIFETIME(0);

SELECT assignCentroid([1., 1.]::Array(Float32), 'centroids_dict') AS c, toTypeName(c);
SELECT assignCentroid([9., 9.]::Array(Float32), 'centroids_dict');
SELECT assignCentroid([21., 21.]::Array(Float32), 'centroids_dict');
SELECT assignCentroid([9., 9.]::Array(Float32), [[0., 0.], [10., 10.]]::Array(Array(Float32))) AS c, toTypeName(c);

DROP DICTIONARY centroids_dict;
DROP TABLE centroids;
