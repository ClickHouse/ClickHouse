-- The functions look at one side of the map only. The other side can be of any type, including `Nothing`:
-- such a map is always empty. It used to be a logical error exception.

SELECT mapContainsKeyLike(mapFromArrays(emptyArrayString(), []::Array(Nothing)), 'x%');
SELECT mapExtractKeyLike(mapFromArrays(emptyArrayString(), []::Array(Nothing)), 'x%') AS res, toTypeName(res);
SELECT mapContainsValueLike(mapFromArrays([]::Array(Nothing), emptyArrayString()), 'x%');
SELECT mapExtractValueLike(mapFromArrays([]::Array(Nothing), emptyArrayString()), 'x%') AS res, toTypeName(res);

SELECT mapContainsKeyLike(mapFromArrays(emptyArrayString(), []::Array(Nothing)), materialize('x%')) FROM numbers(2);
SELECT mapExtractKeyLike(materialize(mapFromArrays(emptyArrayString(), []::Array(Nothing))), 'x%') FROM numbers(2);
SELECT mapContainsValueLike(materialize(mapFromArrays([]::Array(Nothing), emptyArrayString())), 'x%') FROM numbers(2);
SELECT mapExtractValueLike(mapFromArrays([]::Array(Nothing), emptyArrayString()), materialize('x%')) FROM numbers(2);

-- The side that the functions look at still has to be a string.
SELECT mapContainsKeyLike(mapFromArrays([]::Array(Nothing), emptyArrayString()), 'x%'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
SELECT mapContainsValueLike(mapFromArrays(emptyArrayString(), []::Array(Nothing)), 'x%'); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

-- The query from the AST fuzzer.
SELECT mapContainsValue(m, p), mapContainsValueLike(m, replaceOne(p, 'k', 'v')), mapRemove(m, p), mapExtractValueLike(m, replaceOne(p, 'kkkk', toLowCardinality('v'))) FROM (SELECT DISTINCT mapFromArrays(arrayMap(i -> concat(toFixedString(255, toFixedString(NULL, -2147483648)), 'v', toFixedString('v', 1), toString(i)), range(moduloLegacy(number, 4))), arrayMap(i -> concat(toLowCardinality(''), toString(i)), range(moduloOrZero(number, 4)))) AS m, concat('k', toString(max2(number, toNullable(3))), '%') AS p FROM numbers(128)) SETTINGS enable_lazy_columns_replication = 1; -- { serverError BAD_ARGUMENTS }
