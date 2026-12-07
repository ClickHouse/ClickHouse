-- The sum of the rounded shares of six equal components is slightly less than 1: the fraction 1 must still be the last point.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 1, 1));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 0.5, 1));
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))', 0, 0));
-- A trailing zero-length component.
SELECT asText(lineSubstringCartesian('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0),(7 7,7 7))', 1, 1));
SELECT asText(lineSubstringCartesian(materialize('MULTILINESTRING((0 0,1 0),(1 0,2 0),(2 0,3 0),(3 0,4 0),(4 0,5 0),(5 0,6 0))'), 1, 1));
