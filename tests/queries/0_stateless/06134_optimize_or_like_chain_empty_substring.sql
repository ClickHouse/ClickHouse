-- See https://github.com/ClickHouse/ClickHouse/issues/136385

SELECT 'LIKE, empty haystack';
SELECT count()
FROM values('s String', '')
WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%'
SETTINGS optimize_or_like_chain = 1;

SELECT count()
FROM values('s String', '')
WHERE s LIKE '%%' OR s LIKE '%a%' OR s LIKE '%b%' OR s LIKE '%c%'
SETTINGS optimize_or_like_chain = 0;

SELECT 'ILIKE, empty haystack';
SELECT count()
FROM values('s String', '')
WHERE s ILIKE '%%' OR s ILIKE '%a%' OR s ILIKE '%b%' OR s ILIKE '%c%'
SETTINGS optimize_or_like_chain = 1;

SELECT count()
FROM values('s String', '')
WHERE s ILIKE '%%' OR s ILIKE '%a%' OR s ILIKE '%b%' OR s ILIKE '%c%'
SETTINGS optimize_or_like_chain = 0;
