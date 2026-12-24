-- The MVT command stream supports deltas of magnitude up to 2^31 - 1.
SELECT MVTEncode('l')((-2147483648., 0.)::Point::Geometry); -- { serverError BAD_ARGUMENTS }
SELECT length(MVTEncode('l')((-2147483647., 0.)::Point::Geometry));

-- Unclipped polygons at the largest extents stay encodable, whatever edge of a ring is the closing one.
SELECT length(MVTEncode('l', 1073741824)(MVTEncodeGeom([[[(-180., 20.), (-180., -20.), (-160., 0.)]], [[(160., 20.), (180., -20.), (180., 20.)]]]::MultiPolygon, 1, 1, 1, 1073741824, 0, false)));
SELECT length(MVTEncode('l')(MVTEncodeGeom([[(0., 0.), (1., -70.), (1., 70.)]]::Polygon, 32, 2147483648, 2147483648, 1, 0, false)));

-- A line clipped to a window of the largest extent and buffer ends on the edges of the window.
SELECT length(MVTEncode('l', 2147481599)(MVTEncodeGeom([(15., 0.), (-15., 0.)]::LineString, 32, 2147483648, 2147483648, 2147481599, 1024)));
SELECT length(MVTEncode('l', 2147482623)(MVTEncodeGeom([(180., 0.), (-179.99999991618103, 0.)]::LineString, 32, 1, 2147483648, 2147482623, 512)));

-- A line outside one side of the window is outside the tile, and a clipped line ends exactly on the edge of the window.
SELECT MVTEncodeGeom([(180., 85.), (-179.99999991618094, 5e-14)]::LineString, 32, 1, 2147483648, 2147480000, 1535, true);
SELECT MVTEncodeGeom([(-180., 0.), (180., 0.)]::LineString, 32, 2147483648, 2147483648, 1000000007, 0);

-- A line that only touches the window has no part with two points in it.
SELECT MVTEncodeGeom([(0., 0.), (-1., 0.)]::LineString, 1, 1, 1, 4096, 0);
