-- `current_setting(name)` emulates the read-only PostgreSQL run-time configuration parameters that
-- clients probe during introspection; see its `FunctionDocumentation` in
-- `REGISTER_FUNCTION(PostgresCatalog)` (src/Functions/postgresCatalog.cpp). Every value below is the
-- one PostgreSQL itself reports for the same parameter. The parameters that depend on the session
-- (`timezone`, `search_path`) are covered by 04811 and 04692; these are the constant ones.

-- `server_version` is the build version, the same constant that `version()` reports, so compare the
-- two instead of writing a version number into the reference.
SELECT current_setting('server_version') = version();

-- ClickHouse speaks UTF-8 only, so both encoding parameters report `UTF8`, as a UTF-8 PostgreSQL
-- does; the PostgreSQL wire protocol refuses any other `client_encoding` at startup.
SELECT current_setting('server_encoding');
SELECT current_setting('client_encoding');

-- `standard_conforming_strings` is `on`: a backslash in `'...'` is an ordinary character over the
-- PostgreSQL wire protocol, which is also what the server sends in its `ParameterStatus`.
SELECT current_setting('standard_conforming_strings');
-- `integer_datetimes` is `on` in every PostgreSQL since 10, where it stopped being configurable.
SELECT current_setting('integer_datetimes');

-- PostgreSQL's default `DateStyle`, written here in PostgreSQL's own spelling: a parameter name is
-- case-insensitive, as in PostgreSQL.
SELECT current_setting('DateStyle');
