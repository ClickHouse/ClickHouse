-- A RowBinary value that goes to the shared variant of `Dynamic` must have a type allowed inside `Variant`,
-- as a value that adds a new variant.
SELECT d FROM format(RowBinary, 'd Dynamic(max_types=0)', unhex('2315000131')); -- { serverError BAD_ARGUMENTS }
SELECT d FROM format(RowBinary, 'd Dynamic(max_types=0)', unhex('2a0215010105')); -- { serverError BAD_ARGUMENTS }
SELECT x FROM format(RowBinary, 'x JSON(max_dynamic_types=0)', unhex('0101612315000131')); -- { serverError BAD_ARGUMENTS }
SELECT d, dynamicType(d), isDynamicElementInSharedData(d) FROM format(RowBinary, 'd Dynamic(max_types=0)', unhex('150131'));
SELECT x, dynamicType(x.a), isDynamicElementInSharedData(x.a) FROM format(RowBinary, 'x JSON(max_dynamic_types=0)', unhex('010161150131'));
