-- A child of a masked nested secret map (`extra_credentials(..)`, `headers(..)`) keeps its value
-- visible only when it is a `key = value` pair whose key is whitelisted and whose value is a plain
-- literal or identifier. Every other shape fails closed, because it can hide a nested secret.
-- Contract: isNonSecretMapChild in src/Analyzer/FunctionSecretArgumentsFinderTreeNode.cpp ("Keep the
-- value visible only when it is a plain literal or identifier ... so fail closed") and
-- extra_credentials_visible_keys in src/Storages/ObjectStorage/S3/S3SecretArguments.cpp, where
-- `role_arn` is the one visible key. `url(..)` does not read `extra_credentials(..)`, but it is
-- formatted for logging before validation rejects it, so the mask must hold there too (see the
-- comment in urlSecretArguments, src/Storages/StorageURL.cpp).
--
-- One map below carries every child shape at once. Every value that must be masked is tagged
-- SEKRIT, so the last query can prove that no marker survives while the whitelisted key does.
-- run_passes = 0 keeps the table function unresolved: nothing is opened and no address is contacted,
-- and the unresolved tree still holds the identifier keys and values that a user writes.

-- The visitor that masks a dumped query tree only runs while secrets may not be displayed.
SET format_display_secrets_in_show_and_select = 0;

-- Child shapes, in the order they appear in the dump below:
--   1 'bare_SEKRIT'                      a bare literal, not a `key = value` pair -> hidden whole
--   2 role_arn > 'SEKRIT_GT'             a comparison that is not equals()        -> hidden whole
--   3 equals('role_arn')                 equals() with one argument               -> hidden whole
--   4 role_arn = lower('SEKRIT_FN')      visible key, but the value is a call     -> value hidden
--   5 42 = 'SEKRIT_NUMKEY'               the key is a literal of a non-String type -> value hidden
--   6 'role_arn' = 'visible_arn'         the whitelisted key, written quoted      -> value visible
--   7 lower('role_arn') = 'SEKRIT_FNKEY' the key is a call, not a name            -> value hidden
--   8 role_arn = visible_ident_arn       the whitelisted key as an identifier     -> value visible
EXPLAIN QUERY TREE run_passes = 0
SELECT * FROM url('http://localhost:11111/t', 'TSV', extra_credentials(
    'bare_SEKRIT',
    role_arn > 'SEKRIT_GT',
    equals('role_arn'),
    role_arn = lower('SEKRIT_FN'),
    42 = 'SEKRIT_NUMKEY',
    'role_arn' = 'visible_arn',
    lower('role_arn') = 'SEKRIT_FNKEY',
    role_arn = visible_ident_arn));

-- The masking property of the same dump, independent of the node numbering: not one of the five
-- SEKRIT markers survives, both whitelisted pairs keep their value, and six values are masked
-- (the six shapes above that fail closed; shape 3 carries no marker of its own).
SELECT
    countIf(explain LIKE '%SEKRIT%') AS leaked,
    countIf(explain LIKE '%visible_arn%') AS quoted_key_value_kept,
    countIf(explain LIKE '%visible_ident_arn%') AS identifier_key_value_kept,
    countIf(explain LIKE '%[HIDDEN]%') AS masked_values
FROM (
    EXPLAIN QUERY TREE run_passes = 0
    SELECT * FROM url('http://localhost:11111/t', 'TSV', extra_credentials(
        'bare_SEKRIT',
        role_arn > 'SEKRIT_GT',
        equals('role_arn'),
        role_arn = lower('SEKRIT_FN'),
        42 = 'SEKRIT_NUMKEY',
        'role_arn' = 'visible_arn',
        lower('role_arn') = 'SEKRIT_FNKEY',
        role_arn = visible_ident_arn))
);
