-- Tags: no-fasttest
-- no-fasttest: needs simdutf

-- Normalization runs over a whole column, with a fast path for the rows which are already in the requested form.

DROP TABLE IF EXISTS normalize_utf8_column;
CREATE TABLE normalize_utf8_column (id UInt32, value String) ENGINE = MergeTree ORDER BY id;

-- A mix of rows which are already in NFC, rows which are not, and empty rows.
INSERT INTO normalize_utf8_column VALUES
    (1, 'already normalized'),
    (2, 'é'),                      -- U+00E9
    (3, 'é'),                    -- U+0065 U+0301
    (4, ''),
    (5, '①'),                      -- U+2460, decomposes only under NFKC and NFKD
    (6, 'ﬁ'),                      -- U+FB01, the ligature fi
    (7, '본'),                      -- U+BCF8, a precomposed Hangul syllable
    (8, '본'),                   -- U+1107 U+1169 U+11AB, the same syllable as jamo
    (9, 'ẛ̣');                      -- U+1E9B U+0323, where canonical ordering matters

SELECT id, hex(normalizeUTF8NFC(value)), hex(normalizeUTF8NFD(value)), hex(normalizeUTF8NFKC(value)), hex(normalizeUTF8NFKD(value))
FROM normalize_utf8_column ORDER BY id;

-- Canonically equivalent strings normalize to the same value, whichever form they start in.
SELECT normalizeUTF8NFC('é') = normalizeUTF8NFC('é'), normalizeUTF8NFD('é') = normalizeUTF8NFD('é');

-- A column which is entirely ASCII is already in every form, which is established over the whole column at once.
DROP TABLE IF EXISTS normalize_utf8_ascii;
CREATE TABLE normalize_utf8_ascii (id UInt32, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO normalize_utf8_ascii VALUES (1, 'hello'), (2, ''), (3, 'ClickHouse'), (4, 'a');
SELECT id,
    normalizeUTF8NFC(value) = value, normalizeUTF8NFD(value) = value,
    normalizeUTF8NFKC(value) = value, normalizeUTF8NFKD(value) = value
FROM normalize_utf8_ascii ORDER BY id;
DROP TABLE normalize_utf8_ascii;

-- A column which is entirely in the requested form is established to be so over the whole column at once,
-- and is then returned as it is. Adding one row which is not in the form makes it normalize the column.
DROP TABLE IF EXISTS normalize_utf8_nfc;
CREATE TABLE normalize_utf8_nfc (id UInt32, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO normalize_utf8_nfc VALUES (1, 'café'), (2, 'привет'), (3, '本気ですか'), (4, '');
SELECT id, normalizeUTF8NFC(value) = value FROM normalize_utf8_nfc ORDER BY id;
INSERT INTO normalize_utf8_nfc VALUES (5, concat('cafe', char(0xCC, 0x81)));
SELECT id, normalizeUTF8NFC(value) = value, normalizeUTF8NFC(value) = 'café' FROM normalize_utf8_nfc ORDER BY id;
DROP TABLE normalize_utf8_nfc;

-- Values which hold a zero byte of their own, which the row ends of the output are recovered across by
-- matching the zero bytes of the output against those of the input.
DROP TABLE IF EXISTS normalize_utf8_zero_byte;
CREATE TABLE normalize_utf8_zero_byte (id UInt32, value String) ENGINE = MergeTree ORDER BY id;
INSERT INTO normalize_utf8_zero_byte VALUES
    (1, concat('e', char(0xCC, 0x81), char(0), 'x')),
    (2, concat(char(0), 'é')),
    (3, concat('a', char(0), char(0), 'b'));
SELECT id, hex(normalizeUTF8NFC(value)), hex(normalizeUTF8NFD(value)) FROM normalize_utf8_zero_byte ORDER BY id;
DROP TABLE normalize_utf8_zero_byte;

-- Invalid UTF-8 is rejected wherever it is in the column, not only in the first row.
INSERT INTO normalize_utf8_column VALUES (10, char(228));
SELECT normalizeUTF8NFC(value) FROM normalize_utf8_column ORDER BY id; -- { serverError CANNOT_NORMALIZE_STRING }

DROP TABLE normalize_utf8_column;
