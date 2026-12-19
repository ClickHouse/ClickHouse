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
-- The same for a role named `DEFAULT` after `SET ROLE`, which reads it as the default roles. The bare keyword stays a keyword,
-- and `DEFAULT` is not a keyword in other role lists, so the user `default` is not quoted there.
SELECT formatQuery(formatQuery('SET ROLE `DEFAULT`'));
SELECT formatQuery(formatQuery('SET ROLE `default`, r1'));
SELECT formatQuery(formatQuery('SET DEFAULT ROLE `DEFAULT` TO u'));
SELECT formatQuery('SET ROLE DEFAULT');
-- In debug builds this used to throw `LOGICAL_ERROR` from the format/parse consistency check.
-- Where masking policies are supported, the query gets past that check and fails on the missing database.
CREATE MASKING POLICY p ON db.t UPDATE x = 1 TO NONE; -- { serverError SUPPORT_IS_DISABLED, UNKNOWN_DATABASE }
