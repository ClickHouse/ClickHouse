-- extractTextFromHTML on 'script' and 'style' elements whose tag is truncated at the end of the input.
--
-- Expected behaviour: docs/reference/functions/regular-functions/string-functions.mdx, section
-- extractTextFromHTML ("Removal of all HTML/XML tags", "Removal of script and style elements with
-- their content"), detailed by the rule block at src/Functions/extractTextFromHTML.cpp:10-60:
-- rule 3 -- "'script' and 'style' elements are removed with all their content" and "whitespaces are
-- possible after closing tag name: </script >"; rule 4 -- "tag without end will be skipped to the
-- end of input". An element whose tag has no '>' before the end of the input therefore contributes
-- no text, and only the text in front of it is returned.
--
-- A truncated opening tag that carries attributes returns the attribute text instead of dropping it:
-- https://github.com/ClickHouse/ClickHouse/issues/141038 . This test does not assert that behaviour;
-- every input here has a whitespace-only tail, so rule 6 ("whitespaces at beginning and at the end
-- are removed") gives the same expected result before and after a fix of that issue.

-- Opening tag of a raw text element, whitespace after the tag name, no '>' up to the end of input.
SELECT 'open script, space, no gt', extractTextFromHTML('Text<script ');
SELECT 'open style, tab, no gt', extractTextFromHTML('Text<style\t');

-- Closing tag of a raw text element, whitespace after the tag name, no '>' up to the end of input.
SELECT 'close script, space, eof', extractTextFromHTML('Text<script>js</script ');
SELECT 'close style, newline, eof', extractTextFromHTML('Text<style>css</style \n ');

-- The tag name itself is cut off, so this is not a raw text element: skipped as a plain tag (rule 4).
SELECT 'script name truncated', extractTextFromHTML('Text<script');

-- Contrast with a properly closed element: the content is still dropped, but the text that follows
-- the closing tag is returned, separated by the whitespace that rule 6 inserts.
SELECT 'closed script, tail kept', extractTextFromHTML('Text<script>js</script >Tail');
