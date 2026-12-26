-- Tags: no-fasttest
-- Tag no-fasttest: the `DataLakeCatalog` database engine is not in the fast test build

SET allow_database_iceberg = 1;

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_client_id = 'c', onelake_client_secret = 's'; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_client_id = 'c', onelake_client_secret = 's',
    oauth_server_uri = 'http://127.0.0.1:1/t'; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_client_id = 'c', onelake_refresh_token = 'r'; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_client_id = 'c', onelake_refresh_token = 'r',
    oauth_server_uri = 'http://127.0.0.1:1/t'; -- { serverError POCO_EXCEPTION }

CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_tenant_id = '%zz', onelake_client_id = 'c',
    onelake_client_secret = 's'; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_tenant_id = '%zz', onelake_client_id = 'c',
    onelake_client_secret = 's', oauth_server_use_request_body = 0; -- { serverError BAD_ARGUMENTS }
CREATE DATABASE {CLICKHOUSE_DATABASE_1:Identifier} ENGINE = DataLakeCatalog('http://127.0.0.1:1/x')
    SETTINGS catalog_type = 'onelake', warehouse = 'w', onelake_tenant_id = '%zz', onelake_client_id = 'c',
    onelake_client_secret = 's', oauth_server_uri = 'http://127.0.0.1:1/t'; -- { serverError POCO_EXCEPTION }
