-- The sum of the rounded shares of six equal components is slightly less than 1: the fraction 1 must still be the last point.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 1, 1));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 0.5, 1));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 0, 0));
-- A trailing zero-length component.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0),(7 7,7 7))', 1, 1));
SELECT asText(lineSubstringCartesian(materialize('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))'), 1, 1));
-- A very short last component: the bounds of the lines are rounded, and the fraction 1 must be its end point, not the whole of it.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(0 20,1e-17 20))', 1, 1));
-- The sum of the rounded shares of the first components is more than 1: the last component must not be skipped.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0),(6 0,7 0),(7 0,8 0),(8 0,9 0),(0 20,1e-16 20))', 1, 1));
-- A leading zero-length component is the point of the fraction 0.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((7 7,7 7),(0 0,1 0))', 0, 0));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,3 0))', 0.5, 0.5));
-- A very short last component has the bounds 1 and 1 after the rounding: a range that ends at 1 has the whole of it.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(0 20,1e-17 20))', 0, 1));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(0 20,1e-17 20))', 0.5, 1));
