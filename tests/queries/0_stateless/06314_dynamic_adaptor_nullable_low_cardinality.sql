SELECT tupleElement(d, 1) AS result, dynamicType(result)
FROM
(
    SELECT arrayJoin([
        CAST(CAST(tuple('x'), 'Tuple(LowCardinality(Nullable(String)))'), 'Dynamic'),
        CAST(NULL, 'Dynamic'),
        CAST(CAST(tuple(NULL), 'Tuple(LowCardinality(Nullable(String)))'), 'Dynamic')
    ]) AS d
);
