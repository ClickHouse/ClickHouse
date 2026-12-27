-- A pattern that is not valid UTF-8 is compiled by re2 in Latin-1 mode, where only the ASCII letters fold.
-- The `|\xFF\xFF` alternative never matches a one-byte haystack; it only makes the pattern invalid UTF-8.
SELECT match('a', '(?i)^\\p{Lu}$|\xFF\xFF');
SELECT match('\xC9', '(?i)^\\p{Lu}$|\xFF\xFF');
SELECT match('\xE9', '(?i)^\\p{Lu}$|\xFF\xFF');
SELECT match('\xD7', '(?i)^\\pL$|\xFF\xFF');
SELECT match('\xD7', '(?i)^\\PL$|\xFF\xFF');
SELECT match('k', '(?i)^\\PL$|\xFF\xFF');
SELECT match('\xB5', '(?i)^[\\pL0-9]$|\xFF\xFF');

-- A case-insensitive Unicode class must not cost one step per code point it contains.
SELECT match('a', concat('(?i)\xFF', repeat('\\p{Any}', 100000)));
