-- An invalid constant regexp in `match` must be rejected when the mutation is submitted,
-- not left to fail in the background and block the later mutations.

DROP TABLE IF EXISTS invalid_regexp_mutation;

CREATE TABLE invalid_regexp_mutation (s String, fs FixedString(1))
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO invalid_regexp_mutation VALUES ('x', 'x');

ALTER TABLE invalid_regexp_mutation DELETE WHERE match(s, '['); -- { serverError CANNOT_COMPILE_REGEXP }
ALTER TABLE invalid_regexp_mutation UPDATE s = 'y' WHERE match(fs, '['); -- { serverError CANNOT_COMPILE_REGEXP }
DELETE FROM invalid_regexp_mutation WHERE match(s, '('); -- { serverError CANNOT_COMPILE_REGEXP }

SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'invalid_regexp_mutation';

ALTER TABLE invalid_regexp_mutation DELETE WHERE match(s, 'x') SETTINGS mutations_sync = 1;
SELECT count() FROM invalid_regexp_mutation;

DROP TABLE invalid_regexp_mutation;
