# ClickHouse Iceberg catalog

The ClickHouse server can serve the Iceberg REST catalog API.

> **Warning:** This feature is experimental. Do not use it in production yet.
> The API, the configuration and the data in Keeper can change without notice.

This page shows how to set up credential vending.

## Credential vending

With credential vending, a client does not need its own storage credentials.
The catalog gives the client temporary S3 credentials for one table.

Only S3 is supported for now. Each warehouse has one credential of type `aws_role`.

### How it works

1. Each warehouse has an IAM role. The server uses this role to access the storage.
2. A client asks for vended credentials, as the Iceberg REST specification defines.
3. The server calls STS `AssumeRole` for the same role and adds a session policy.
4. The session policy limits the credentials to the location of one table.
5. The server returns the credentials in the response of create table, staged create and load table.

A user with `readonly` gets credentials that can only read.

### Step 1: Enable the catalog

```xml
<clickhouse>
    <enable_iceberg_rest_catalog>1</enable_iceberg_rest_catalog>
    <iceberg_rest_catalog>
        <port>8182</port>
    </iceberg_rest_catalog>
</clickhouse>
```

### Step 2: Give the server an AWS identity

The server signs the STS call with its own identity.
It takes the keys from the `<s3>` server config, or from the environment.
For example, set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.

These keys never reach a client.

Since version 26.12, the server sends the STS calls to `AWS_ENDPOINT_URL_STS` when it is set, for example to the STS endpoint of an S3-compatible store.

### Step 3: Create the IAM role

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

### Step 4: Create the warehouse

The catalog uses ClickHouse users and passwords. This example uses the `default` user with an empty password.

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

### Step 5: Ask for credentials

Send the `X-Iceberg-Access-Delegation` header with a load table request:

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
            "prefix": "s3://my-bucket/my_warehouse/my_namespace/my_table-<uuid>",
            "config": {}
        }
    ]
}
```

The `config` inside `storage-credentials` is a copy of the first `config`.

### Limits

STS accepts a session policy of at most 2048 characters. Very long namespace and table names do not fit.
