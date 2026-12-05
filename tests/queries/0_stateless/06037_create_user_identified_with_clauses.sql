-- Each IDENTIFIED WITH authentication type has its own clause, and the clause keyword and its
-- string value are mandatory where the grammar in docs/reference/statements/create/user.mdx
-- ("IDENTIFIED WITH", "There are multiple ways of user identification") says so.
-- The statements are only parsed and printed back by formatQuerySingleLine, so no user is created.

-- A password or a hash needs BY and a string; SALT, when given, needs a string too.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH plaintext_password BY 42$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH sha256_hash BY '0000000000000000000000000000000000000000000000000000000000000000' SALT 42$$); -- { serverError SYNTAX_ERROR }

-- ldap: SERVER 'server_name' is mandatory.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ldap SERVER 'srv'$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ldap$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ldap SERVER 42$$); -- { serverError SYNTAX_ERROR }

-- kerberos: REALM 'realm' is optional, but a given REALM needs a string.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH kerberos$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH kerberos REALM 'r'$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH kerberos REALM 42$$); -- { serverError SYNTAX_ERROR }

-- ssl_certificate: the subject type is CN or SAN, followed by a list of strings.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssl_certificate CN 'a', 'b'$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssl_certificate SAN 'URI:x'$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssl_certificate BY 'x'$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssl_certificate CN 42$$); -- { serverError SYNTAX_ERROR }

-- ssh_key: BY is mandatory, and every key needs both KEY and TYPE.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssh_key BY KEY 'k' TYPE 'ssh-rsa'$$);
-- A key is printed with identifier quoting, and that printed form parses back unchanged.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssh_key BY KEY k TYPE `ssh-rsa`$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssh_key KEY 'k' TYPE 'ssh-rsa'$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH ssh_key BY KEY 'k'$$); -- { serverError SYNTAX_ERROR }

-- http: SERVER 'server_name' is mandatory, SCHEME is optional and needs a string.
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH http SERVER 's' SCHEME 'basic'$$);
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH http 'srv'$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH http SERVER 42$$); -- { serverError SYNTAX_ERROR }
SELECT formatQuerySingleLine($$CREATE USER u1 IDENTIFIED WITH http SERVER 's' SCHEME 42$$); -- { serverError SYNTAX_ERROR }
