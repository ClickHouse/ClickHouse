-- Argument validation of extractKeyValuePairs and extractKeyValuePairsWithEscaping.
-- Expected behaviour: the FunctionDocumentation blocks of the two functions in
-- src/Functions/extractKeyValuePairs.cpp -- `key_value_delimiter`, `pair_delimiters` and
-- `quoting_character` are distinct single-character control arguments, and `\` is the
-- escaping character of extractKeyValuePairsWithEscaping, so it cannot be a delimiter
-- or the quoting character of that function. Every collision is a BAD_ARGUMENTS error.

-- { echoOn }
-- the key-value delimiter must differ from the quoting character
SELECT extractKeyValuePairs('a:1', ':', ' ,;', ':'); -- { serverError BAD_ARGUMENTS }

-- with escaping turned on, `\` is reserved: not as the key-value delimiter,
SELECT extractKeyValuePairsWithEscaping('a:1', '\\'); -- { serverError BAD_ARGUMENTS }

-- not as the quoting character,
SELECT extractKeyValuePairsWithEscaping('a:1', ':', ' ,;', '\\'); -- { serverError BAD_ARGUMENTS }

-- and not inside the pair delimiters.
SELECT extractKeyValuePairsWithEscaping('a:1', ':', '\\'); -- { serverError BAD_ARGUMENTS }

-- without escaping `\` is an ordinary character and may be the key-value delimiter
SELECT extractKeyValuePairs('a\\1 b\\2', '\\');

-- a quoting character that collides with nothing is accepted
SELECT extractKeyValuePairsWithEscaping('a:1', ':', ' ,;', '"');
-- { echoOff }
