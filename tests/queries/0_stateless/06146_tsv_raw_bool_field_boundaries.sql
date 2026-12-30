-- Field boundaries of a Bool value in TabSeparatedRaw input: SerializationBool::deserializeTextRaw.
-- A raw Bool field holds exactly the true or the false representation and it ends at the field
-- delimiter (tab), at the row delimiter (line feed) or at the end of the input. A trailing byte
-- after the representation, and a field that is not there at all, are parse errors.
-- Expected behaviour: docs/reference/formats/TabSeparated/TabSeparatedRaw.md ("When parsing with
-- this format, tabs or line-feeds are not allowed in each field") and
-- docs/reference/data-types/boolean.mdx (the values of Bool are `true` and `false`).

-- Pinned: an absent field must reach the Bool parser instead of being replaced by the default.
SET input_format_tsv_empty_as_default = 0;
-- Pinned: the randomizer flips this, and it moves the field and row boundaries of the input.
SET input_format_parallel_parsing = 0;

-- The first field ends at the tab, the second one at the end of the input.
SELECT * FROM format(TSVRaw, 'a Bool, b Bool', 'true\tfalse');

-- Both values end at the line feed.
SELECT * FROM format(TSVRaw, 'a Bool', 'true\nfalse\n') ORDER BY a;

-- The 'x' after the true representation is not a field end, so the field is not a Bool value.
SELECT * FROM format(TSVRaw, 'a Bool', 'truex'); -- { serverError CANNOT_PARSE_BOOL }

-- The second field is absent: the parser is at the end of the input where a value must begin.
SELECT * FROM format(TSVRaw, 'a Bool, b Bool', 'true\t'); -- { serverError CANNOT_PARSE_BOOL }
