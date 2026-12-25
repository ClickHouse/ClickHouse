-- A segment that is a hundred million times longer than the distance, and a disc of the distance around a point
-- at its far end. The part of the segment inside the disc was found from the difference of two numbers of the size
-- of the fourth power of the length, in which nothing was left of the distance, so the line was reported as covered
-- when its end was four times farther than the distance, or as not covered when it was inside.
-- The answers are the ones of PostGIS.

-- The end of the second line is 0.04 away from the first line.
SELECT
    dFullyWithinCartesian('LINESTRING(0 0,9999999.96 0)', 'LINESTRING(0 0,10000000 0)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,9999999.96 0)', 'LINESTRING(10000000 0,0 0)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,9999999.96 0)', 'POINT(10000000 0)', 0.01),
    round(distanceCartesian('LINESTRING(0 0,9999999.96 0)', 'POINT(10000000 0)'), 6);

-- The end is 0.005 away, along the line and across it; then 0.02 away.
SELECT
    dFullyWithinCartesian('LINESTRING(0 0,10000000 0)', 'LINESTRING(0 0,10000000.005 0)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,10000000 0)', 'LINESTRING(0 0.005,10000000 0.005)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,10000000 0)', 'LINESTRING(0 0.005,10000000.005 0.005)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,10000000 0)', 'LINESTRING(0 0.005,10000000.02 0.005)', 0.01);

-- Lines that are not along an axis.
SELECT
    dFullyWithinCartesian('LINESTRING(1 1,7000001 7000001)', 'LINESTRING(1 1,7000001.02 7000001.02)', 0.01),
    dFullyWithinCartesian('LINESTRING(1 1,7000001 7000001)', 'LINESTRING(1 1,7000001.005 7000001.005)', 0.01),
    dFullyWithinCartesian('LINESTRING(0 0,123456789.5 98765432.25)', 'LINESTRING(0 0,123456789.75 98765432.5)', 0.1),
    dFullyWithinCartesian('LINESTRING(0 0,123456789.5 98765432.25)', 'LINESTRING(0 0,123456789.55 98765432.25)', 0.1);

-- The discs around points, and the border of a polygon.
SELECT
    dFullyWithinCartesian('MULTIPOINT(0 0,5000000 0,10000000 0)', 'LINESTRING(0 0,10000000 0)', 2500001),
    dFullyWithinCartesian('MULTIPOINT(0 0,5000000 0,10000000 0)', 'LINESTRING(0 0,10000000 0)', 2499999),
    dFullyWithinCartesian('MULTIPOINT(0 0,9999999.96 0)', 'LINESTRING(9999999.955 0,10000000 0)', 0.01),
    dFullyWithinCartesian('MULTIPOINT(0 0,9999999.96 0)', 'LINESTRING(9999999.955 0,9999999.969 0)', 0.01),
    dFullyWithinCartesian('POLYGON((0 0,10000000 0,10000000 10,0 10,0 0))', 'LINESTRING(0 -0.005,10000000.02 -0.005)', 0.01),
    dFullyWithinCartesian('POLYGON((0 0,10000000 0,10000000 10,0 10,0 0))', 'LINESTRING(0 -0.005,10000000.005 -0.005)', 0.01);
