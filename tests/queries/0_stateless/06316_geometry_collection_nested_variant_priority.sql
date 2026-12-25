-- A `GeometryCollection` alternative of `Geometry` must not change which sibling alternative of a `Variant`
-- is chosen for a text when the `Geometry` is nested in an `Array`, `Map` or `Tuple`.

SELECT variantType(v), v FROM format(TSV, 'v Variant(Map(String, Geometry), Map(String, Array(Array(Array(Point)))))', $${'shape':[[[(0,0),(1,0),(1,1),(0,0)]]]}$$);
SELECT variantType(v), v FROM format(TSV, 'v Variant(Array(Geometry), Array(Array(Array(Array(Point)))))', $$[[[[(0,0),(1,0),(1,1),(0,0)]]]]$$);
SELECT variantType(v), v FROM format(TSV, 'v Variant(Tuple(Geometry, UInt8), Tuple(Array(Array(Array(Point))), UInt8))', $$([[[(0,0),(1,0),(1,1),(0,0)]]],1)$$);
