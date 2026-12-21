-- Tags: no-fasttest
-- Tag no-fasttest: the Protobuf format is not built in the Fast test build.

-- `docs/reference/settings/formats/format-schema.mdx` says about `format_schema_source = 'query'`:
-- "The query must return exactly one value: a single row with a single string column."
-- Every schema query below returns a shape that breaks that rule, and each one is refused.
-- The accepted shape is covered by `04094_format_schema_source_query_multirow`.

SET format_schema_source = 'query', format_schema_message_name = 'M';

-- One row per chunk, two chunks: the second chunk arrives after the first one was already accepted.
-- `max_block_size` is pinned inside the schema query because the schema query runs with a copy of the
-- context of the statement that asks for the schema.
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT toString(number) FROM numbers(2) SETTINGS max_block_size = 1'; -- { serverError BAD_ARGUMENTS }

-- Two columns.
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT ''a'', ''b'''; -- { serverError BAD_ARGUMENTS }

-- Two rows in one chunk.
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT arrayJoin([''a'', ''b''])'; -- { serverError BAD_ARGUMENTS }

-- One row, but the column is not a String: a column of numbers ...
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT number FROM numbers(1)'; -- { serverError BAD_ARGUMENTS }

-- ... and a constant number.
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT 42'; -- { serverError BAD_ARGUMENTS }

-- No row at all.
SELECT hex(formatRow('Protobuf', 'a')) SETTINGS format_schema = 'SELECT ''a'' FROM numbers(0)'; -- { serverError BAD_ARGUMENTS }
