# ClickHouse Iceberg catalog

The ClickHouse server can serve the Iceberg REST catalog API.
Any Iceberg client can use it: ClickHouse, Spark, Trino, PyIceberg and others.

> **Warning:** This feature is experimental. Do not use it in production yet.
> The API, the configuration and the data in Keeper can change without notice.

Contents:

- [Concepts](#concepts)
- [Enable the catalog](#enable-the-catalog)
- [Users and access](#users-and-access)
- [Create a warehouse](#create-a-warehouse)
- [Send requests](#send-requests)
- [Discover the endpoints](#discover-the-endpoints)
- [Credential vending](#credential-vending)
- [Table locations](#table-locations)
- [Limits](#limits)

## Concepts

- A **warehouse** is the top level of the catalog. It has a name, a base location in S3 and a storage credential.
- A **namespace** belongs to a warehouse. Namespaces can be nested.
- A **table** belongs to a namespace. Its data and metadata files are in S3, inside the base location of the warehouse.

The catalog stores its state in Keeper: the warehouses, the namespaces and the current metadata file of each table.
Servers that use the same Keeper path serve the same catalog.

Warehouses are specific to ClickHouse. The Iceberg REST specification does not define how to create them.
Namespaces and tables follow the Iceberg REST specification.

## Enable the catalog

Add this to the server config and restart the server:

```xml
<clickhouse>
    <enable_iceberg_rest_catalog>1</enable_iceberg_rest_catalog>
    <iceberg_rest_catalog>
        <port>8182</port>
    </iceberg_rest_catalog>
</clickhouse>
```

The server also needs Keeper, so the config must have a `<zookeeper>` section.

`enable_iceberg_rest_catalog` is a server setting. It turns the feature on.

The `<iceberg_rest_catalog>` section has these keys:

| Key | Description |
|---|---|
| `port` | The HTTP port of the catalog. |
| `secure_port` | The HTTPS port of the catalog. It uses the TLS configuration of the server. |
| `zookeeper_path` | The Keeper path of the catalog state. The default is `/clickhouse/iceberg_rest_catalog`. Write `name:/path` to use the auxiliary Keeper `name`. |
| `server_credentials_allowed_locations` | Only for the credential type `server`. See [Credential type `server`](#credential-type-server). |

All keys are optional. Without `port` and `secure_port`, the server does not listen for external clients.
ClickHouse databases with `catalog_type = 'clickhouse'` work without a port. See [ClickHouse on the same server](#clickhouse-on-the-same-server).

## Users and access

The catalog uses ClickHouse users and passwords. There are no separate catalog users.
An external client sends HTTP Basic authentication with each request.
The examples on this page use the `default` user with an empty password.

The settings of the user limit what the user can do:

- A user with `readonly` can only read. Vended credentials for this user are also read-only.
- A user with `allow_ddl = 0` cannot create, drop, rename or register anything, and cannot change a table schema.

To manage warehouses, a user needs one of these grants:

| Grant | Allows |
|---|---|
| `CREATE ICEBERG WAREHOUSE` | Create a warehouse. |
| `ALTER ICEBERG WAREHOUSE` | Replace the credential of a warehouse. |
| `DROP ICEBERG WAREHOUSE` | Drop a warehouse. |
| `SHOW ICEBERG WAREHOUSES` | List and read warehouses. |
| `ICEBERG WAREHOUSE ADMIN` | All of the above. |

```sql
GRANT ICEBERG WAREHOUSE ADMIN ON *.* TO my_user
```

There are no grants for single namespaces or tables yet. Each user can access every warehouse.

## Create a warehouse

Create a warehouse before you create namespaces and tables.
You can use the management API or SQL.

A warehouse has these fields:

| Field | Description |
|---|---|
| `name` | Letters, digits, `_` and `-`. From 1 to 64 bytes. |
| `base_location` | An `s3://` location. All tables of the warehouse are inside it. |
| `credential` | How the server accesses the storage. The type is `aws_role`, `server` or `static_key`. |

The `credential` field is described in [Credential vending](#credential-vending).

The server checks the warehouse when you create it:

- The credential must give access to the base location.
- The base location must not overlap the base location of another warehouse.

### With the management API

```bash
curl -u default: -X POST http://localhost:8182/management/v1/warehouses -d '{
    "name": "my_warehouse",
    "base_location": "s3://my-bucket/my_warehouse",
    "credential": {
        "type": "aws_role",
        "role_arn": "arn:aws:iam::111122223333:role/warehouse",
        "external_id": "my-external-id",
        "role_session_name": "my-session"
    }
}'
```

The other requests of the management API are in [Management endpoints](#management-endpoints).

### With SQL

```sql
CREATE ICEBERG WAREHOUSE [IF NOT EXISTS] my_warehouse
SETTINGS
    base_location = 's3://my-bucket/my_warehouse',
    role_arn = 'arn:aws:iam::111122223333:role/warehouse',
    external_id = 'my-external-id',
    role_session_name = 'my-session'
```

```sql
DROP ICEBERG WAREHOUSE [IF EXISTS] my_warehouse
```

SQL supports only the credential type `aws_role`. Use the management API for the types `server` and `static_key`.

You can drop a warehouse only when it has no namespaces.

<!-- TODO: add `ALTER ICEBERG WAREHOUSE`, `SHOW CREATE ICEBERG WAREHOUSE` and `system.iceberg_warehouses`
     after https://github.com/ClickHouse/ClickHouse/pull/141814 -->

## Send requests

### REST API

Send requests to `http://<host>:<port>/v1/<warehouse>/...`.
The warehouse name is the prefix of each path.

```bash
# Create a namespace
curl -u default: -X POST http://localhost:8182/v1/my_warehouse/namespaces -d '{"namespace": ["my_namespace"]}'

# List the tables of a namespace
curl -u default: http://localhost:8182/v1/my_warehouse/namespaces/my_namespace/tables

# Load a table
curl -u default: http://localhost:8182/v1/my_warehouse/namespaces/my_namespace/tables/my_table
```

Requests and responses follow the [Iceberg REST specification](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml).
An error response has the `ErrorModel` shape of the specification:

```json
{"error": {"message": "Unknown prefix: my_warehouse", "type": "NotFoundException", "code": 404}}
```

### ClickHouse on the same server

Create a database with `catalog_type = 'clickhouse'`:

```sql
SET allow_database_iceberg = 1;

CREATE DATABASE my_db
ENGINE = DataLakeCatalog
SETTINGS catalog_type = 'clickhouse', warehouse = 'my_warehouse';
```

The engine takes no arguments, because the catalog is this server.
The database uses the same client code as `catalog_type = 'rest'`, but it calls the catalog inside the process.
There is no HTTP request, so the catalog needs no port and the database needs no password.

Then use the tables of the warehouse:

```sql
SHOW TABLES FROM my_db;

CREATE TABLE my_db.`my_namespace.my_table` (id Int64, name String) ENGINE = IcebergS3;

INSERT INTO my_db.`my_namespace.my_table` SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a');

SELECT * FROM my_db.`my_namespace.my_table`;
```

Notes:

- The catalog does not check a user for these requests. The ClickHouse grants on the database decide the access.
- By default, the database gets its storage keys from the catalog (`vended_credentials = 1`).
  To use static keys, set `vended_credentials = 0`, `aws_access_key_id` and `aws_secret_access_key`.
- For an S3-compatible storage, set `storage_endpoint`.

### ClickHouse on another server

Use `catalog_type = 'rest'` and the address of the catalog:

```sql
SET allow_database_iceberg = 1;

CREATE DATABASE my_db
ENGINE = DataLakeCatalog('http://catalog-host:8182/v1')
SETTINGS
    catalog_type = 'rest',
    warehouse = 'my_warehouse',
    auth_header = 'Authorization: Basic <base64 of user:password>';
```

### Other clients

Each client needs the address, the warehouse name and Basic authentication.
For example, PyIceberg:

```python
from pyiceberg.catalog import load_catalog

catalog = load_catalog(
    "clickhouse",
    **{
        "type": "rest",
        "uri": "http://localhost:8182",
        "warehouse": "my_warehouse",
        "auth": {"type": "basic", "basic": {"username": "default", "password": ""}},
    },
)
```

## Discover the endpoints

### With the config endpoint

Each Iceberg client starts with `GET /v1/config`. The `warehouse` parameter is required.

```bash
curl -u default: 'http://localhost:8182/v1/config?warehouse=my_warehouse'
```

```json
{
    "defaults": {},
    "overrides": {"prefix": "my_warehouse"},
    "endpoints": [
        "GET /v1/config",
        "POST /v1/{prefix}/tables/rename",
        "..."
    ]
}
```

- `overrides.prefix` is the prefix for all other paths. It is the warehouse name.
- `endpoints` lists the endpoints of the Iceberg REST specification that the server supports.

The list does not contain the management endpoints, because they are not part of the specification.

### Iceberg endpoints

All paths start with `/v1/{prefix}`, except the config endpoint.

| Method | Path | Operation |
|---|---|---|
| `GET` | `/v1/config` | Get the configuration |
| `GET` | `/namespaces` | List namespaces |
| `POST` | `/namespaces` | Create a namespace |
| `GET` | `/namespaces/{namespace}` | Load a namespace |
| `HEAD` | `/namespaces/{namespace}` | Check that a namespace exists |
| `DELETE` | `/namespaces/{namespace}` | Drop a namespace |
| `POST` | `/namespaces/{namespace}/properties` | Update the properties of a namespace |
| `GET` | `/namespaces/{namespace}/tables` | List tables |
| `POST` | `/namespaces/{namespace}/tables` | Create a table, or stage a create |
| `GET` | `/namespaces/{namespace}/tables/{table}` | Load a table |
| `HEAD` | `/namespaces/{namespace}/tables/{table}` | Check that a table exists |
| `POST` | `/namespaces/{namespace}/tables/{table}` | Commit updates to a table |
| `DELETE` | `/namespaces/{namespace}/tables/{table}` | Drop a table |
| `POST` | `/namespaces/{namespace}/register` | Register a table from a metadata file |
| `POST` | `/namespaces/{namespace}/tables/{table}/unregister` | Remove a table from the catalog and keep its files |
| `POST` | `/namespaces/{namespace}/tables/{table}/metrics` | Report metrics |
| `GET` | `/namespaces/{namespace}/tables/{table}/credentials` | Load vended credentials for a table |
| `POST` | `/tables/rename` | Rename a table |
| `POST` | `/transactions/commit` | Commit updates to several tables |

The server knows the other endpoints of the specification, but it does not support them.
It answers them with 406 `UnsupportedOperationException`. See [Limits](#limits).

### Management endpoints

The management API is on the same port, under `/management/v1`.

| Method | Path | Operation | Grant |
|---|---|---|---|
| `POST` | `/management/v1/warehouses` | Create a warehouse | `CREATE ICEBERG WAREHOUSE` |
| `GET` | `/management/v1/warehouses` | List warehouses | `SHOW ICEBERG WAREHOUSES` |
| `GET` | `/management/v1/warehouses/{warehouse}` | Get a warehouse | `SHOW ICEBERG WAREHOUSES` |
| `PUT` | `/management/v1/warehouses/{warehouse}/credential` | Replace the credential of a warehouse | `ALTER ICEBERG WAREHOUSE` |
| `DELETE` | `/management/v1/warehouses/{warehouse}` | Drop a warehouse | `DROP ICEBERG WAREHOUSE` |

```bash
# List warehouses
curl -u default: http://localhost:8182/management/v1/warehouses

# Get a warehouse
curl -u default: http://localhost:8182/management/v1/warehouses/my_warehouse

# Replace the credential
curl -u default: -X PUT http://localhost:8182/management/v1/warehouses/my_warehouse/credential -d '{
    "credential": {"type": "aws_role", "role_arn": "arn:aws:iam::111122223333:role/new-role"}
}'

# Drop a warehouse
curl -u default: -X DELETE http://localhost:8182/management/v1/warehouses/my_warehouse
```

A response with a warehouse shows `external_id`, `role_session_name` and the fields of a static key as `[HIDDEN]`.

## Credential vending

With credential vending, a client does not need its own storage credentials.
The catalog gives the client temporary S3 credentials for one table.

Only S3 is supported for now.

### How it works

1. Each warehouse has one credential. For vending, it tells the server which IAM role to use for the storage.
2. A client asks for vended credentials, as the Iceberg REST specification defines.
3. The server calls STS for temporary keys of the role and adds a session policy.
4. The session policy limits the keys to the location of one table.
5. The server returns the keys in the response of create table, staged create, register table and load table.

A user with `readonly` gets keys that can only read.

There are three credential types. They differ in the role that the server uses:

| Type | Role | Use it when |
|---|---|---|
| `aws_role` | A role of the warehouse. The server assumes it with its own AWS keys. | Each warehouse has its own role, for example a role in another AWS account. |
| `server` | The role of the server itself, from its web identity. | The server role already has access to the bucket. |
| `static_key` | The server uses an access key. A role is optional and only for credential vending. | The storage is S3-compatible. It can have no STS. |

### Credential type `aws_role`

1. Give the server an AWS identity.

   The server signs the STS call with its own identity.
   It takes the keys from the `<s3>` server config, or from the environment.
   For example, set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

   These keys never reach a client.

   Since version 27.1, the server sends the STS calls to `AWS_ENDPOINT_URL_STS` when it is set, for example to the STS endpoint of an S3-compatible store.

2. Create the IAM role of the warehouse.

   The role needs a trust policy that lets the server identity assume it:

   ```json
   {
       "Version": "2012-10-17",
       "Statement": [
           {
               "Effect": "Allow",
               "Principal": {"AWS": "arn:aws:iam::111122223333:user/clickhouse-server"},
               "Action": "sts:AssumeRole",
               "Condition": {"StringEquals": {"sts:ExternalId": "my-external-id"}}
           }
       ]
   }
   ```

   The role needs these permissions on the bucket of the warehouse:

   - `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` and `s3:AbortMultipartUpload` on the objects.
   - `s3:ListBucket` and `s3:GetBucketLocation` on the bucket.

3. Create the warehouse.

   ```bash
   curl -u default: -X POST http://localhost:8182/management/v1/warehouses -d '{
       "name": "my_warehouse",
       "base_location": "s3://my-bucket/my_warehouse",
       "credential": {
           "type": "aws_role",
           "role_arn": "arn:aws:iam::111122223333:role/warehouse",
           "external_id": "my-external-id",
           "role_session_name": "my-session"
       }
   }'
   ```

   `external_id` and `role_session_name` are optional.
   Use the same external ID as in the trust policy.
   The default session name is `ClickHouseSession`.

### Credential type `server`

With the type `server`, the warehouse has no role of its own.
The server accesses the storage with its own web identity, for example an IAM role for a Kubernetes service account.

1. Set the web identity in the environment of the server:

   - `AWS_ROLE_ARN`: the role of the server. It needs the same permissions on the bucket as a role of the type `aws_role`.
     Its trust policy must allow `sts:AssumeRoleWithWebIdentity`.
   - `AWS_WEB_IDENTITY_TOKEN_FILE`: the path of the file with the token.
   - `AWS_DEFAULT_REGION`: the region of the STS endpoint. The default is the region of the bucket.

2. List the locations where a warehouse can use the identity of the server.
   Without this section, the server refuses the type `server`.

   ```xml
   <clickhouse>
       <iceberg_rest_catalog>
           <server_credentials_allowed_locations>
               <location>s3://my-bucket/iceberg/</location>
           </server_credentials_allowed_locations>
       </iceberg_rest_catalog>
   </clickhouse>
   ```

3. Create the warehouse. Its base location must be inside one of the locations.

   ```bash
   curl -u default: -X POST http://localhost:8182/management/v1/warehouses -d '{
       "name": "my_warehouse",
       "base_location": "s3://my-bucket/iceberg/my_warehouse",
       "credential": {"type": "server"}
   }'
   ```

If the server role cannot access the location, the reason is in the server log, not in the response.

### Credential type `static_key`

With the type `static_key`, the server accesses the storage with an access key of the warehouse. This needs no STS.

```bash
curl -u default: -X POST http://localhost:8182/management/v1/warehouses -d '{
    "name": "my_warehouse",
    "base_location": "s3://my-bucket/my_warehouse",
    "credential": {
        "type": "static_key",
        "access_key_id": "...",
        "secret_access_key": "..."
    }
}'
```

`session_token` is optional. Temporary keys have it. Replace them before they expire, see [Management endpoints](#management-endpoints).

- The key gives access to the whole warehouse, not to one table, so the catalog never gives it to a client.
- For credential vending, add `role_arn` to the credential, and optionally `external_id` and `role_session_name`.
  The server then calls STS `AssumeRole` with the key of the warehouse and gives the client temporary keys for one table.
  The STS must support session policies. Set its endpoint in `AWS_ENDPOINT_URL_STS`.
- Without `role_arn`, a load table response has no keys, even if the client asks for them.
  The client must have its own storage credentials.
  For a `DataLakeCatalog` database, set `vended_credentials = 0`, `aws_access_key_id` and `aws_secret_access_key`.
- Keeper stores the key in plain text, in the definition of the warehouse.
  Limit the access to Keeper and to the table `system.zookeeper`, and use a key that has access only to this warehouse.
- To send `s3://` locations to an S3-compatible store, set `url_scheme_mappers` in the server config.

### Ask for credentials

Send the `X-Iceberg-Access-Delegation` header with the request:

```bash
curl -u default: -H 'X-Iceberg-Access-Delegation: vended-credentials' http://localhost:8182/v1/my_warehouse/namespaces/my_namespace/tables/my_table
```

The response is the normal load table response with two more fields, `config` and `storage-credentials`:

```json
{
    "config": {
        "s3.access-key-id": "...",
        "s3.secret-access-key": "...",
        "s3.session-token": "...",
        "s3.session-token-expires-at-ms": "1796688000000",
        "client.region": "us-east-1"
    },
    "storage-credentials": [
        {
            "prefix": "s3://my-bucket/my_warehouse/__clickhouse_tables/<uuid>",
            "config": {}
        }
    ]
}
```

The `config` inside `storage-credentials` has the same S3 properties as the first `config`.

Without the header, the response has no keys. The client must have its own storage credentials.

## Table locations

All files of a table are inside the base location of its warehouse.

- By default, the catalog assigns the location `<base_location>/__clickhouse_tables/<table uuid>`.
- A namespace can have the `location` property. Then its tables go to `<namespace location>/__clickhouse_tables/<table uuid>`.
- A client can send its own `location` in a create table request.

A location from a client must be inside the base location of the warehouse.
It must not contain the path component `__clickhouse_tables`.
It must not overlap the location of another table.

The table properties `write.data.path` and `write.metadata.path` are not supported.

## Limits

- Only S3 is supported, and only locations with the `s3://` scheme.
- Only Iceberg format version 2 is supported.
- These table updates are not supported: `assign-uuid`, `upgrade-format-version`, `add-spec`, `set-default-spec`,
  `add-sort-order`, `set-default-sort-order`, `set-location`, the statistics updates, `remove-partition-specs`,
  `remove-schemas` and the encryption key updates.
- These endpoints are not supported: views, functions, scan planning, `/v1/oauth/tokens` and `/sign`.
- The list endpoints ignore `pageToken` and `pageSize`. They return the whole list.
- Drop table with `purgeRequested=true` is not supported.
- A request body can have at most 1 MiB.
- STS accepts a session policy of at most 2048 characters. Very long table locations do not fit.

<!-- TODO: remove the format version limit after https://github.com/ClickHouse/ClickHouse/pull/142469 -->
<!-- TODO: remove the partition spec and sort order updates from the list
     after https://github.com/ClickHouse/ClickHouse/pull/142466 -->
