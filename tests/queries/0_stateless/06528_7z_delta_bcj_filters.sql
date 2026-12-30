-- Tags: no-fasttest
-- Tag no-fasttest: depends on libarchive

-- `file('<archive>.7z :: <member>', ...)` reads one member of a 7z archive:
-- docs/reference/functions/table-functions/file.mdx documents `path_to_archive`
-- as "the relative path to a zip/tar/7z archive", so the rows that were stored
-- in the member must come back unchanged.
--
-- A 7z folder may chain a second coder in front of LZMA2. The 7z reader of
-- libarchive turns such a coder into a liblzma filter, and the liblzma
-- compatibility layer of ClickHouse translates it in `convertFilter`
-- (src/IO/LZMA/compat/lzma.cpp): a Delta coder carries its distance in the
-- coder properties, a BCJ coder carries no properties at all.
--
-- Every archive below holds the single member `a.jsonl` with the rows 1, 2, 3
-- and was built with
--   7z a -t7z -mtm=off -mtc=off -mta=off -m0=<coder> -m1=LZMA2 <name>.7z a.jsonl

-- Delta with the smallest distance (1).
INSERT INTO FUNCTION file(currentDatabase() || '_06528_d1.7z', 'RawBLOB', 'x String', 'none') SELECT unhex('377abcaf271c0004030423b11c000000000000004a00000000000000df708d120100177ba73fc118f74c8d71a73fc118f84b8d71a73fc118f94a8d000104060001091c00070b010002212101002103010001000c181800080a01fd9f106d000005011905000000000011110061002e006a0073006f006e006c000000150601002080a4810000') SETTINGS engine_file_truncate_on_insert = 1;
SELECT 'delta 1', * FROM file(currentDatabase() || '_06528_d1.7z :: a.jsonl', 'JSONEachRow', 'a Int64') ORDER BY ALL;

-- Delta with a distance inside the range (4).
INSERT INTO FUNCTION file(currentDatabase() || '_06528_d4.7z', 'RawBLOB', 'x String', 'none') SELECT unhex('377abcaf271c0004b6146a6e1c000000000000004a00000000000000058a63100100177b226122bf0f1ce841f1e418bf101ce841f0e418bf111ce8000104060001091c00070b010002212101002103010301000c181800080a01fd9f106d000005011905000000000011110061002e006a0073006f006e006c000000150601002080a4810000') SETTINGS engine_file_truncate_on_insert = 1;
SELECT 'delta 4', * FROM file(currentDatabase() || '_06528_d4.7z :: a.jsonl', 'JSONEachRow', 'a Int64') ORDER BY ALL;

-- Delta with the largest distance (256).
INSERT INTO FUNCTION file(currentDatabase() || '_06528_d256.7z', 'RawBLOB', 'x String', 'none') SELECT unhex('377abcaf271c0004becad2e01a000000000000004a00000000000000c02c750be0001700125d003d8888223728a4188ea3af21835f1573a000000104060001091a00070b01000221210100210301ff01000c181800080a01fd9f106d000005011905000000000011110061002e006a0073006f006e006c000000150601002080a4810000') SETTINGS engine_file_truncate_on_insert = 1;
SELECT 'delta 256', * FROM file(currentDatabase() || '_06528_d256.7z :: a.jsonl', 'JSONEachRow', 'a Int64') ORDER BY ALL;

-- BCJ for x86, a coder without any properties.
INSERT INTO FUNCTION file(currentDatabase() || '_06528_bcj.7z', 'RawBLOB', 'x String', 'none') SELECT unhex('377abcaf271c0004a65c64751a000000000000004a000000000000001af7b0cee0001700125d003d8888223728a4188ea3af21835f1573a000000104060001091a00070b01000221210100040303010301000c181800080a01fd9f106d0000050119040000000011110061002e006a0073006f006e006c000000150601002080a4810000') SETTINGS engine_file_truncate_on_insert = 1;
SELECT 'bcj x86', * FROM file(currentDatabase() || '_06528_bcj.7z :: a.jsonl', 'JSONEachRow', 'a Int64') ORDER BY ALL;
