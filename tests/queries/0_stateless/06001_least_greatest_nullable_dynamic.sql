-- A masked aggregate state must not make a visible, comparable `JSON` value fail.
SELECT least(a), greatest(a)
FROM
(
    SELECT if(dynamicType(j.x) = 'UInt64', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
);

SELECT least(a, a), greatest(a, a)
FROM
(
    SELECT if(dynamicType(j.x) = 'UInt64', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
);

SELECT least([a], [a]), greatest([a], [a])
FROM
(
    SELECT if(dynamicType(j.x) = 'UInt64', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
);

SELECT least(a, a), greatest(a, a)
FROM
(
    SELECT if(dynamicType(j.x) = 'UInt64', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
)
SETTINGS least_greatest_legacy_null_behavior = 1;

-- Visible aggregate states still have to be rejected.
SELECT least(a), greatest(a)
FROM
(
    SELECT if(dynamicType(j.x) = 'AggregateFunction(sum, UInt64)', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }

SELECT greatest(a)
FROM
(
    SELECT if(dynamicType(j.x) = 'AggregateFunction(sum, UInt64)', j, NULL) AS a
    FROM format(RowBinary, 'j JSON', unhex('01017825000373756d0001040a00000000000000010178040100000000000000'))
); -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
