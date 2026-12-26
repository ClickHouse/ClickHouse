SELECT initcapUTF8('ιστορία μήνας σήμα');

SELECT arrayJoin(['µ', 'ι', 'μ', 'ς', 'ϐ', 'ϑ', 'ϕ', 'ϖ', 'ϰ', 'ϱ', 'ϵ', 'ẛ']) AS c, hex(c), initcapUTF8(c) AS u, hex(u);

-- Every code point.
SELECT count() FROM (SELECT decodeHTMLComponent(concat('&#', toString(number), ';')) AS c FROM numbers(1, 0x10FFFF))
WHERE initcapUTF8(initcapUTF8(c)) != initcapUTF8(c);
