-- Tags: zookeeper
-- Tag zookeeper: generateSerialID keeps the counter of a series in a Keeper node.

-- The first argument of `generateSerialID` is the series identifier (`series_identifier`, `const String`
-- in the FunctionDocumentation block of the function). It becomes the name of a Keeper node under the
-- `series_keeper_path` of the server, so an empty identifier addresses no series and is rejected with
-- BAD_ARGUMENTS instead of being used.

SELECT generateSerialID(''); -- { serverError BAD_ARGUMENTS }

-- A start value does not make an empty identifier acceptable.
SELECT generateSerialID('', 100); -- { serverError BAD_ARGUMENTS }

-- A column of identifiers is checked in the same way, not only a constant one.
SELECT generateSerialID(materialize('')); -- { serverError BAD_ARGUMENTS }

-- One empty identifier among several rejects the whole query, in whatever order the names are processed.
SELECT generateSerialID(if(number = 0, '', currentDatabase() || '_empty_name_mixed')) FROM numbers(2); -- { serverError BAD_ARGUMENTS }

-- The rejections leave the function usable: a series created afterwards still starts at 0 and gives
-- consecutive values, one per row.
SELECT min(id), max(id), count(), uniqExact(id)
FROM (SELECT generateSerialID(currentDatabase() || '_empty_name_after') AS id FROM numbers(3));
