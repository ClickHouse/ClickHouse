-- Round-trip formatting of CREATE/ALTER QUOTA: each optional clause must be printed back
-- exactly when it is present in the statement, and left out when it is not. The formatted
-- text is what ON CLUSTER distribution ships to the replicas, so a clause dropped here
-- silently changes the quota on the other nodes.
-- Expected behaviour source: docs/reference/statements/create/quota.mdx and
-- docs/reference/statements/alter/quota.mdx (the [IF NOT EXISTS | OR REPLACE] / [IF EXISTS],
-- [IN access_storage_type], [RENAME TO new_name], [IPV4_PREFIX_BITS number],
-- [IPV6_PREFIX_BITS number] and [TO {role | ALL | ALL EXCEPT role}] clauses).

-- Existence modifiers: at most one of IF EXISTS / IF NOT EXISTS / OR REPLACE is printed.
SELECT formatQuerySingleLine('CREATE QUOTA q1');
SELECT formatQuerySingleLine('ALTER QUOTA IF EXISTS q1 RENAME TO q2');
SELECT formatQuerySingleLine('CREATE QUOTA IF NOT EXISTS q1');
SELECT formatQuerySingleLine('CREATE QUOTA OR REPLACE q1');

-- IN <access_storage_type> is printed only when a storage was named.
SELECT formatQuerySingleLine('CREATE QUOTA q1 IN memory');
SELECT formatQuerySingleLine('CREATE QUOTA OR REPLACE q1 IN memory');
SELECT formatQuerySingleLine('CREATE QUOTA q1 IN local_directory');

-- RENAME TO is printed only when a new name was given.
SELECT formatQuerySingleLine('ALTER QUOTA q1 RENAME TO q2');

-- IPV4_PREFIX_BITS / IPV6_PREFIX_BITS survive on their own: ALTER may set them without
-- repeating KEYED BY, and either one alone has to be printed back.
SELECT formatQuerySingleLine('ALTER QUOTA q1 IPV4_PREFIX_BITS 16');
SELECT formatQuerySingleLine('ALTER QUOTA q1 IPV6_PREFIX_BITS 48');
SELECT formatQuerySingleLine('ALTER QUOTA q1 IPV4_PREFIX_BITS 16 IPV6_PREFIX_BITS 48');
SELECT formatQuerySingleLine('CREATE QUOTA q1 KEYED BY ip_address IPV4_PREFIX_BITS 24');

-- TO: an empty grantee list is dropped for CREATE, where it is the default and adds nothing,
-- but kept for ALTER, where printing nothing would leave the previous grantees in place
-- instead of revoking them.
SELECT formatQuerySingleLine('CREATE QUOTA q1 TO NONE');
SELECT formatQuerySingleLine('ALTER QUOTA q1 TO NONE');
SELECT formatQuerySingleLine('CREATE QUOTA q1 FOR INTERVAL 1 hour MAX queries = 10 TO r1');
SELECT formatQuerySingleLine('ALTER QUOTA q1 TO ALL EXCEPT r1');
