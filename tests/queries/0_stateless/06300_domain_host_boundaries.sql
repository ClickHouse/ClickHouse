-- Move the dot, the end of the host and a restricted character across the first 16 bytes.
WITH repeat('a', number) AS label
SELECT
    number,
    domain(concat('http://', label, '.com')),
    domain(concat('https://a.', label, ':80/path')),
    domain(concat('//', label, '/.hidden/page')),
    domain(concat('https://', label, '%bad.com/')),
    domainWithoutWWW(concat('ftp://', label, '@www.example.com/'))
FROM numbers(13, 5)
ORDER BY number
FORMAT CSV;
