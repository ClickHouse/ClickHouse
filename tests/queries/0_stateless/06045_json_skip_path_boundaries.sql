SET json_type_escape_dots_in_keys = 0;
SET input_format_binary_read_json_as_string = 0;
SET output_format_binary_write_json_as_string = 0;

-- `SKIP` drops the path and its descendants, but preserves paths such as `path_1`.
SELECT j1, j2
FROM format(
    RowBinary,
    'j1 JSON(SKIP path, SKIP zzz), j2 JSON(SKIP path)',
    formatRow(
        'RowBinary',
        '{"path_1":"p","path":{"a":"x"},"zzz":"z","other":"o"}'::JSON,
        '{"path_1":"p","path":{"a":"x"},"other":"o"}'::JSON));

SELECT j1, j2
FROM format(
    JSONEachRow,
    'j1 JSON(SKIP path, SKIP zzz), j2 JSON(SKIP path)',
    '{"j1":{"path_1":"p","path":{"a":"x"},"zzz":"z","other":"o"},"j2":{"path_1":"p","path":{"a":"x"},"other":"o"}}');

-- Neither a neighboring path nor a redundant descendant rule can mask `SKIP p`.
WITH '{"p.a":"drop","p.za":"drop","p-bridge":"drop","p_1":"keep"}' AS doc
SELECT j, doc::JSON(SKIP p, SKIP `p-bridge`, SKIP p.z)
FROM format(RowBinary, 'j JSON(SKIP p, SKIP `p-bridge`, SKIP p.z)', formatRow('RowBinary', doc::JSON));

SELECT '{"path_1":"p"}'::JSON(path_1 String, SKIP path);

-- A wide object exhausts the vocabulary, so the sibling key is always generated.
SELECT has(JSONAllPaths(x), 'link'), has(JSONAllPaths(x), 'links')
FROM generateRandom('x JSON(SKIP link)', 45, 1, 1, SETTINGS max_json_depth = 1, max_json_keys_per_object = 1000, null_ratio = 0)
LIMIT 1;

SELECT '{}'::JSON(path String, SKIP path); -- { serverError BAD_ARGUMENTS }
SELECT '{}'::JSON(path.a String, SKIP path); -- { serverError BAD_ARGUMENTS }

-- A dotted key introduces prefixes below an already checked parent.
SELECT '{"outer":{"a.b":1,"ab":2,"a":{"c":3}}}'::JSON(SKIP outer.a);
SELECT '{}'::JSON(outer.a.b UInt32, SKIP outer); -- { serverError BAD_ARGUMENTS }
