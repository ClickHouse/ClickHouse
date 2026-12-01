-- A masking policy `TO NONE` must keep `TO NONE` after format and parse, because a missing `TO` means `TO ALL`.
SELECT formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO NONE');
SELECT formatQuery(formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO NONE'));
SELECT formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1');
SELECT formatQuery('ALTER MASKING POLICY p ON db.t UPDATE x = 1');
SELECT formatQuery('ALTER MASKING POLICY p ON db.t TO NONE');
-- A role named like a keyword of the `TO` clause stays quoted, or it would parse back as that keyword.
SELECT formatQuery(formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO `NONE`'));
SELECT formatQuery(formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO `none`, `ALL`, `CURRENT_USER`, `currentUser`'));
SELECT formatQuery(formatQuery('CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO ALL EXCEPT `NONE`, `EXCEPT`'));
-- In debug builds this used to throw `LOGICAL_ERROR` from the format/parse consistency check.
-- Where masking policies are supported, the query gets past that check and fails on the missing database.
CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO NONE; -- { serverError SUPPORT_IS_DISABLED, UNKNOWN_DATABASE }
