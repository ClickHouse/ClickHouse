SELECT id, hex(replaceOne(s, ':', '_')), hex(replaceAll(s, ':', '_')), hex(replaceRegexpOne(s, ':', '_'))
FROM values('id UInt8, s String', (0, ''), (1, ':'), (2, 'a:b:c'), (3, '::'), (4, unhex('003AFF3A')))
ORDER BY id;

SELECT id, hex(replaceOne(s, 'ab', 'X')), hex(replaceAll(s, 'ab', 'X'))
FROM values('id UInt8, s String', (0, ''), (1, 'ab'), (2, 'ababab'), (3, 'aabbab'), (4, 'xabyabz'))
ORDER BY id;

SELECT hex(replaceOne(materialize(unhex('00FF00')), unhex('00'), unhex('80'))),
       hex(replaceAll(materialize(unhex('00FF00')), unhex('FF'), unhex('00')));

SELECT hex(replaceOne(materialize('a:b:c'), ':', '')), hex(replaceOne(materialize('a:b:c'), ':', '__')),
       hex(replaceAll(materialize('a:b:c'), ':', '')), hex(replaceAll(materialize('a:b:c'), ':', '__'));

SELECT replaceOne(materialize(concat(repeat('a', 127), ':', repeat('b', 129))), ':', '_')
       = concat(repeat('a', 127), '_', repeat('b', 129));

SELECT isNull(replaceOne(CAST(NULL, 'Nullable(String)'), ':', '_'));
