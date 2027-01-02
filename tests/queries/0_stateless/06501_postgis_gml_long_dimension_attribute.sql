-- The attribute `srsDimension` (`dimension` in the older documents) of `pos` and `posList` of GML is read as the function
-- `atoi` of C reads a number: whitespace, a sign, digits. The value can be megabytes of whitespace or of zeros before
-- the digit, and it is gone through again after the reader of XML has read it, so this pass looks at the query as well.
-- The values of the attribute are read as before.

SELECT 'pos';
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos>1 2</gml:pos></gml:Point>'));
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="2">1 2</gml:pos></gml:Point>'));
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="3">1 2 3</gml:pos></gml:Point>'));
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos dimension="3">1 2 3</gml:pos></gml:Point>'));
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="2" dimension="3">1 2</gml:pos></gml:Point>'));
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="3">1 2</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="2">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }

SELECT 'whitespace, a sign and zeros before the digit; what follows the digits is not read';
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', value, '">1 2 3</gml:pos></gml:Point>')))
FROM (SELECT arrayJoin(['+3', '03', ' 3', concat(char(9), char(10), char(13), ' 3'), '3 ', '3x', '3.9', '3e1', ' +0003abc']) AS value);
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat(' ', 100000), '+', repeat('0', 100000), '3', repeat('x', 100000), '">1 2 3</gml:pos></gml:Point>')));
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos dimension="', repeat(char(9), 100000), repeat('0', 100000), '2">1 2</gml:pos></gml:Point>')));

SELECT 'values that are not 2 or 3';
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension=" ">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="x">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="0">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="1">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="4">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="23">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="32">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="-3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="- 3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="+ 3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="++3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="x3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension=".3">1 2 3</gml:pos></gml:Point>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat('0', 100000), '12">1 2</gml:pos></gml:Point>'))); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat('9', 100000), '">1 2</gml:pos></gml:Point>'))); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML(concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat(' ', 100000), '-', repeat('0', 100000), '2">1 2</gml:pos></gml:Point>'))); -- { serverError CANNOT_PARSE_TEXT }

SELECT 'posList';
SELECT asText(geometryFromGML('<gml:LineString xmlns:gml="http://www.opengis.net/gml"><gml:posList>1 2 3 4</gml:posList></gml:LineString>'));
SELECT asText(geometryFromGML('<gml:LineString xmlns:gml="http://www.opengis.net/gml"><gml:posList srsDimension="3">1 2 3 4 5 6</gml:posList></gml:LineString>'));
SELECT asText(geometryFromGML(concat('<gml:LineString xmlns:gml="http://www.opengis.net/gml"><gml:posList dimension="', repeat(' ', 100000), repeat('0', 100000), '3">1 2 3 4 5 6</gml:posList></gml:LineString>')));
SELECT asText(geometryFromGML('<gml:LineString xmlns:gml="http://www.opengis.net/gml"><gml:posList srsDimension="3">1 2 3 4</gml:posList></gml:LineString>')); -- { serverError CANNOT_PARSE_TEXT }
SELECT asText(geometryFromGML('<gml:Polygon xmlns:gml="http://www.opengis.net/gml"><gml:exterior><gml:LinearRing><gml:posList srsDimension=" 03">0 0 9 4 0 9 4 4 9 0 0 9</gml:posList></gml:LinearRing></gml:exterior></gml:Polygon>'));

SELECT 'a value of tens of megabytes';
CREATE TABLE gml_dimensions ENGINE = Memory AS
SELECT concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat(repeat('0', 1000), 64000), '2">0 0</gml:pos></gml:Point>') AS zeros,
    concat('<gml:Point xmlns:gml="http://www.opengis.net/gml"><gml:pos srsDimension="', repeat(repeat(' ', 1000), 64000), '2">0 0</gml:pos></gml:Point>') AS spaces;
SELECT asText(geometryFromGML(zeros)), asText(geometryFromGML(spaces)) FROM gml_dimensions;
SELECT asText(geometryFromGML(zeros)) FROM gml_dimensions SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
SELECT asText(geometryFromGML(spaces)) FROM gml_dimensions SETTINGS max_execution_time = 0.01; -- { serverError TIMEOUT_EXCEEDED }
DROP TABLE gml_dimensions;
