-- Base64 input whose whitespace and invalid characters stop the vector block decoder falls back to the
-- character-by-character loop of src/Common/Base64Codec.cpp, which skips a run of whitespace in one step and
-- assembles whole four-character groups there. base64Decode ignores the whitespace characters space, tab,
-- line feed, carriage return and form feed and rejects every other character outside the alphabet
-- (description in src/Functions/base64Decode.cpp).

-- A line break and two whole groups follow the decoded blocks, and a character outside the alphabet ends the
-- input: the two groups are decoded one character at a time, then the input is rejected at that character.
SELECT base64Decode(repeat('QUJD', 8) || '\r\nREVGSElK#'); -- { serverError INCORRECT_DATA }
SELECT length(tryBase64Decode(repeat('QUJD', 8) || '\r\nREVGSElK#'));

-- The same with a run of every whitespace character that is ignored.
SELECT base64Decode(repeat('QUJD', 8) || ' \t\n\r\fREVGSElK#'); -- { serverError INCORRECT_DATA }
SELECT length(tryBase64Decode(repeat('QUJD', 8) || ' \t\n\r\fREVGSElK#'));

-- The same two inputs without the invalid character decode completely.
SELECT base64Decode(repeat('QUJD', 8) || '\r\nREVGSElK');
SELECT base64Decode(repeat('QUJD', 8) || ' \t\n\r\fREVGSElK');
