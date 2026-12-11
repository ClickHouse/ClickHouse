-- Linear arguments (LineString, MultiLineString) of polygonsEqualsCartesian.
-- Expected behaviour: the FunctionDocumentation block of polygonsEqualsCartesian in
-- src/Functions/polygonsEquals.cpp - "Returns 1 if equal, otherwise 0" - with the
-- OGC / Boost.Geometry meaning of `equals`: two geometries are equal when they cover the
-- same point set, independently of vertex order and of how that point set is split into parts.
-- Existing tests of this function pass only areal (Polygon) or MultiPoint arguments, so the
-- linear branch of the relation code was never executed.

-- The same open line, written twice: equal.
SELECT 'identical lines', polygonsEqualsCartesian([(0., 0.), (2., 0.), (2., 2.)]::LineString, [(0., 0.), (2., 0.), (2., 2.)]::LineString);

-- The same point set traversed in the opposite direction: `equals` ignores orientation.
SELECT 'reversed line', polygonsEqualsCartesian([(0., 0.), (2., 0.), (2., 2.)]::LineString, [(2., 2.), (2., 0.), (0., 0.)]::LineString);

-- One segment against the same segment cut into two collinear parts: the point set is the same.
SELECT 'line split into two collinear parts', polygonsEqualsCartesian([(0., 0.), (4., 0.)]::LineString, [[(0., 0.), (2., 0.)], [(2., 0.), (4., 0.)]]::MultiLineString);

-- Two lines that share no point at all.
SELECT 'disjoint lines', polygonsEqualsCartesian([(0., 0.), (1., 0.)]::LineString, [(5., 5.), (6., 5.)]::LineString);

-- Two lines that cross in one interior point: they share that point only.
SELECT 'crossing lines', polygonsEqualsCartesian([(0., 0.), (2., 2.)]::LineString, [(0., 2.), (2., 0.)]::LineString);

-- A line against that same line plus a second, disjoint part: the second part is not covered.
SELECT 'line vs line plus a disjoint part', polygonsEqualsCartesian([(0., 0.), (2., 0.)]::LineString, [[(0., 0.), (2., 0.)], [(5., 5.), (6., 5.)]]::MultiLineString);

-- A line against a strict prefix of itself: the remainder of the longer line is not covered.
SELECT 'line vs a strict sub-line of it', polygonsEqualsCartesian([(0., 0.), (4., 0.)]::LineString, [(0., 0.), (2., 0.)]::LineString);
