-- The global discriminators of the Geometry Variant are persisted in data, so they must never
-- change. New geo types are only appended. The blob below was produced by a server without the
-- MultiPoint type (version 26.7.1.767, before the seventh variant was added) and must stay
-- readable forever. Do not regenerate it with a current server.
--
-- It is in the RowBinary format. The same rows in the Native format, as written by that server, cannot
-- be read since the GeometryCollection type was added: it is an array of a Variant, which has
-- a prefix in the Native format (the mode of its discriminators), so every Geometry column has
-- eight more bytes there, see 06077_geometry_collection_binary_encoding.

SELECT id, g, variantType(g) FROM format(RowBinary, 'id Int32, g Geometry', unhex('0100000003000000000000f03f0000000000000040020000000002000000000000000000000000000000000000000000001440000000000000144003000000050300000000000000000000000000000000000000000000f03f0000000000000000000000000000f03f000000000000f03f0400000001020200000000000000000000000000000000000000000000f03f000000000000f03f0200000000000000400000000000000040000000000000084000000000000008400500000004010400000000000000000000000000000000000000000000104000000000000000000000000000001040000000000000104000000000000000000000000000000000060000000201010400000000000000000000000000000000000000000000004000000000000000000000000000000040000000000000004000000000000000000000000000000000')) ORDER BY id;
