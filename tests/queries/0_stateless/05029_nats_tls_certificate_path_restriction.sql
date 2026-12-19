-- Tags: no-fasttest, no-parallel, no-replicated-database
-- Tag justification:
--   no-fasttest: the NATS engine is not available in a build without libraries.
--   no-parallel: creates and drops global named collections; the flaky check runs the same test
--                concurrently, and parallel repetitions collide on them (the first finishing run
--                drops the collection while others still use it).
--   no-replicated-database: named collections are server-global, not database-scoped.

-- The server opens the TLS paths itself, so like `nats_credential_file` they are accepted only from
-- a named collection defined in the server configuration file, whose destination SQL cannot override.
-- The paths below are the server's own certificate and key, so they load: a definition which passes
-- the policy reaches the connection attempt and fails with `CANNOT_CONNECT_NATS` against `127.0.0.1:1`.

-- The path in the `SETTINGS` clause of the query.
CREATE TABLE nats_ca_in_settings (key UInt64) ENGINE = NATS
SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 1, nats_reconnect_wait = 1, nats_secure = 1,
    nats_ca_file = '/etc/clickhouse-server/server.crt'; -- { serverError BAD_ARGUMENTS }

CREATE TABLE nats_client_key_in_settings (key UInt64) ENGINE = NATS
SETTINGS nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 1, nats_reconnect_wait = 1, nats_secure = 1,
    nats_client_cert_file = '/etc/clickhouse-server/server.crt',
    nats_client_key_file = '/etc/clickhouse-server/server.key'; -- { serverError BAD_ARGUMENTS }

-- The path stored in a named collection created by SQL: `CREATE NAMED COLLECTION` does not require
-- the privileges needed to read arbitrary server files, so this source is not trusted either.
DROP NAMED COLLECTION IF EXISTS 05029_nats_sql_collection;
CREATE NAMED COLLECTION 05029_nats_sql_collection AS
    nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 1, nats_reconnect_wait = 1, nats_secure = 1,
    nats_ca_file = '/etc/clickhouse-server/server.crt';

CREATE TABLE nats_ca_in_sql_collection (key UInt64) ENGINE = NATS(05029_nats_sql_collection); -- { serverError BAD_ARGUMENTS }
DROP NAMED COLLECTION 05029_nats_sql_collection;

-- A named collection defined in the server configuration file is operator-controlled, so the paths
-- stored there are accepted: the certificates load and the connection attempt fails.
CREATE TABLE nats_certificates_in_config_collection (key UInt64) ENGINE = NATS(nats_config_certificates); -- { serverError CANNOT_CONNECT_NATS }

-- An override of a configured path comes from SQL again, in either spelling.
CREATE TABLE nats_ca_over_config_collection (key UInt64)
ENGINE = NATS(nats_config_certificates, nats_ca_file = '/etc/clickhouse-server/server.crt'); -- { serverError BAD_ARGUMENTS }

CREATE TABLE nats_ca_in_settings_over_config_collection (key UInt64) ENGINE = NATS(nats_config_certificates)
SETTINGS nats_ca_file = '/etc/clickhouse-server/server.crt'; -- { serverError BAD_ARGUMENTS }

-- Overriding with the empty string carries no path of its own, but it drops the one the operator
-- configured, so it is rejected on provenance rather than on the resulting value.
CREATE TABLE nats_empty_ca_over_config_collection (key UInt64)
ENGINE = NATS(nats_config_certificates, nats_ca_file = ''); -- { serverError BAD_ARGUMENTS }

-- The operator's certificates must stay paired with the operator's destination. Both query
-- spellings of a destination override are rejected before the server attempts to connect.
CREATE TABLE nats_certificates_with_url_override (key UInt64)
ENGINE = NATS(nats_config_certificates, nats_url = 'nats://attacker:4222'); -- { serverError BAD_ARGUMENTS }

CREATE TABLE nats_certificates_with_server_list_override (key UInt64) ENGINE = NATS(nats_config_certificates)
SETTINGS nats_server_list = 'nats://attacker:4222'; -- { serverError BAD_ARGUMENTS }

-- A full-definition `ATTACH` is not supported on a server, so it cannot state the destination override either.
ATTACH TABLE nats_certificates_attach_with_url_override UUID 'c6d2423a-9ab2-4a37-8e56-10e479542001' (key UInt64)
ENGINE = NATS(nats_config_certificates, nats_url = 'nats://attacker:4222'); -- { serverError SUPPORT_IS_DISABLED }
DROP TABLE IF EXISTS nats_certificates_attach_with_url_override;

-- A certificate without its key, and certificates without `nats_secure`, are rejected wherever
-- they come from: neither can produce a working TLS connection.
DROP NAMED COLLECTION IF EXISTS 05029_nats_certificate_without_key;
CREATE NAMED COLLECTION 05029_nats_certificate_without_key AS
    nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 1, nats_reconnect_wait = 1, nats_secure = 1,
    nats_client_cert_file = '/etc/clickhouse-server/server.crt';
CREATE TABLE nats_certificate_without_key (key UInt64) ENGINE = NATS(05029_nats_certificate_without_key); -- { serverError BAD_ARGUMENTS }
DROP NAMED COLLECTION 05029_nats_certificate_without_key;

DROP NAMED COLLECTION IF EXISTS 05029_nats_certificates_without_secure;
CREATE NAMED COLLECTION 05029_nats_certificates_without_secure AS
    nats_url = '127.0.0.1:1', nats_subjects = 'subject', nats_format = 'JSONEachRow',
    nats_startup_connect_tries = 1, nats_reconnect_wait = 1,
    nats_ca_file = '/etc/clickhouse-server/server.crt';
CREATE TABLE nats_certificates_without_secure (key UInt64) ENGINE = NATS(05029_nats_certificates_without_secure); -- { serverError BAD_ARGUMENTS }
DROP NAMED COLLECTION 05029_nats_certificates_without_secure;

-- A certificate the server cannot read is a mistake in the definition, so it is rejected for every
-- fresh definition. A full-definition `ATTACH` of it is not supported on a server.
CREATE TABLE nats_unreadable_certificate (key UInt64) ENGINE = NATS(nats_config_unreadable_certificate); -- { serverError BAD_ARGUMENTS }

ATTACH TABLE nats_unreadable_certificate_attached UUID 'c6d2423a-9ab2-4a37-8e56-10e479542003' (key UInt64)
ENGINE = NATS(nats_config_unreadable_certificate)
SETTINGS nats_num_consumers = 1; -- { serverError SUPPORT_IS_DISABLED }
DROP TABLE IF EXISTS nats_unreadable_certificate_attached;
