-- How many columns a dictionary PRIMARY KEY may name depends on the layout.
-- docs/reference/statements/create/dictionary/attributes.mdx: "Numeric key. UInt64. Defined in the
-- <id> tag or using PRIMARY KEY keyword." / "Composite key. Set of values of different types."
-- docs/reference/statements/create/dictionary/layouts/overview.mdx: "Dictionaries without word
-- complex-key* in a layout have a key with UInt64 type, complex-key* dictionaries have a composite
-- key (complex, with arbitrary types)."

DROP DICTIONARY IF EXISTS dict_flat_two_keys;
DROP DICTIONARY IF EXISTS dict_hashed_two_keys;
DROP DICTIONARY IF EXISTS dict_complex_repeated_key;

SELECT 'simple key layout without a composite counterpart';
-- `flat` is the only simple-key layout that has no `complex_key_flat`, so a two-column PRIMARY KEY
-- cannot be turned into a composite one and the definition is rejected.
CREATE DICTIONARY dict_flat_two_keys (a UInt64, b UInt64)
PRIMARY KEY a, b
SOURCE(NULL())
LAYOUT(FLAT())
LIFETIME(0); -- { serverError INCORRECT_DICTIONARY_DEFINITION }

SELECT 'simple key layout with a composite counterpart';
-- The same key on `hashed`: `complex_key_hashed` exists, so the dictionary is created with a
-- composite key of both columns.
CREATE DICTIONARY dict_hashed_two_keys (a UInt64, b UInt64)
PRIMARY KEY a, b
SOURCE(NULL())
LAYOUT(HASHED())
LIFETIME(0);
SELECT count() FROM dict_hashed_two_keys;
SELECT type, key.names, key.types FROM system.dictionaries
WHERE database = currentDatabase() AND name = 'dict_hashed_two_keys';

SELECT 'composite key with more columns than attributes';
-- A composite key may not name more columns than the dictionary has attributes. A repeated name
-- passes the check that every key column exists and is caught by the count check.
CREATE DICTIONARY dict_complex_repeated_key (a String)
PRIMARY KEY a, a
SOURCE(NULL())
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(0); -- { serverError INCORRECT_DICTIONARY_DEFINITION }

DROP DICTIONARY dict_hashed_two_keys;
