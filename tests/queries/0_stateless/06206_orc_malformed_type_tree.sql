-- Tags: no-fasttest
-- Tag no-fasttest: the ORC input format is not built in fasttest.

-- The ORC specification (ORCv1, "Types", https://orc.apache.org/specification/ORCv1/) fixes how many children a
-- type of each kind has: a list has one, a map two, a union from one to 256 (the tag of a union value is a byte),
-- a primitive type none; and the last kind is GEOGRAPHY, number 20. A footer whose type list breaks one of these
-- rules must be rejected instead of being mapped to a ClickHouse type.
--
-- Every argument below is a complete ORC file of zero rows, written by hand so that a single type of the list is
-- its only defect: the header "ORC"; the footer with the types (field 4) and numberOfRows = 0 (field 6); the
-- postscript with footerLength (field 1), compression NONE (field 2) and the magic "ORC" (field 8000); and the
-- length of the postscript in the last byte. The root of every file is a well-formed struct with the one field
-- `x`, and the children of the defective type are themselves well-formed types listed in pre-order, so the type
-- list is accepted by every other check of the reader.

-- First the well-formed siblings of the malformed layouts below: the same footer with a legal number of children
-- is read and the inferred type of the field is the documented mapping of its ORC kind.
DESC format(ORC, unhex('4f52432208080c1201011a01782202080330000810100082f403034f52430b'));
DESC format(ORC, unhex('4f52432208080c1201011a01782205080a1201022202080330000817100082f403034f52430b'));
DESC format(ORC, unhex('4f52432208080c1201011a01782206080b1202020322020803220208033000081c100082f403034f52430b'));
DESC format(ORC, unhex('4f52432208080c1201011a01782205080d1201022202080330000817100082f403034f52430b'));

-- Each malformed file below is read with a given structure. That skips the schema inference, which reports an
-- error of its own instead of the one under test, and it leaves the footer validation as the only thing that can
-- reject the file: with zero rows and a given structure no column of the file is mapped to a ClickHouse type, as
-- these three statements show -- the list, the map and the union of the three files above do not match `x Int32`.
SELECT count() FROM format(ORC, 'x Int32', unhex('4f52432208080c1201011a01782205080a1201022202080330000817100082f403034f52430b'));
SELECT count() FROM format(ORC, 'x Int32', unhex('4f52432208080c1201011a01782206080b1202020322020803220208033000081c100082f403034f52430b'));
SELECT count() FROM format(ORC, 'x Int32', unhex('4f52432208080c1201011a01782205080d1201022202080330000817100082f403034f52430b'));

-- The kind of the field is 21, one more than GEOGRAPHY.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432208080c1201011a01782202081530000810100082f403034f52430b')); -- { serverError UNKNOWN_TYPE }

-- A list with no child.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432208080c1201011a01782202080a30000810100082f403034f52430b')); -- { serverError INCORRECT_DATA }

-- A map with one child instead of two. The child is a well-formed Int32, so only their number is wrong.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432208080c1201011a01782205080b1201022202080330000817100082f403034f52430b')); -- { serverError INCORRECT_DATA }

-- A union with no child.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432208080c1201011a01782202080d30000810100082f403034f52430b')); -- { serverError INCORRECT_DATA }

-- A union with 257 well-formed Int32 children, one more than the 256 tags that fit in a byte. The children are
-- the column ids 2 to 258 in pre-order, each written as a two-byte varint.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432209080c120281001a0178228704080d128204')
    || arrayStringConcat(arrayMap(i -> char((i % 128) + 128, intDiv(i, 128)), range(2, 259)), '')
    || unhex(repeat('22020803', 257) || '3000089b0c100082f403034f52430c')); -- { serverError INCORRECT_DATA }

-- An Int32, a primitive type, with a child.
SELECT count() FROM format(ORC, 'x Int32',
    unhex('4f52432208080c1201011a0178220508031201022202080330000817100082f403034f52430b')); -- { serverError INCORRECT_DATA }
