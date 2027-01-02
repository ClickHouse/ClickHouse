#include <TableFunctions/TableFunctionURLCluster.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <Common/Exception.h>
#include <TableFunctions/registerTableFunctions.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}

namespace
{
    void checkURLClusterDoesNotUseIndexPageWildcards(const String & filename, const StorageURL::Configuration & configuration)
    {
        if (configuration.http_method.empty() && urlPathHasListableGlobs(filename))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "`urlCluster` does not support wildcard expansion from HTTP index pages");
    }

    /// A subquery `body(...)` is executed at request time, so on a clustered read every shard would
    /// re-execute the subquery locally. If the subquery depends on shard-local state (`hostName()`,
    /// local tables, settings, ...), the shards would send different payloads and could receive
    /// responses whose schema or format differ from the one inferred on the initiator. A constant
    /// string body is identical everywhere and remains supported. This must run before schema
    /// inference, which would otherwise already send the body-carrying request from the initiator.
    void checkURLClusterDoesNotUseSubqueryBody(const StorageURL::Configuration & configuration)
    {
        if (configuration.body.query)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The urlCluster table function does not support a subquery in the 'body' argument: "
                "every shard would re-execute the subquery locally, so the request body and the response "
                "schema could differ between the shards and the initiator. "
                "Use a constant string in 'body' instead.");
    }
}

ColumnsDescription TableFunctionURLCluster::getActualTableStructure(ContextPtr context, bool is_insert_query) const
{
    checkURLClusterDoesNotUseIndexPageWildcards(filename, configuration);
    checkURLClusterDoesNotUseSubqueryBody(configuration);
    return TableFunctionURL::getActualTableStructure(context, is_insert_query);
}

StoragePtr TableFunctionURLCluster::getStorage(
    const String & /*source*/, const String & /*format_*/, const ColumnsDescription & columns, ContextPtr context,
    const std::string & table_name, const String & /*compression_method_*/, bool is_insert_query, const ColumnsDescription & cached_columns) const
{
    /// The `body(...)` argument only makes sense for reading, where it forms the HTTP request body.
    /// For `INSERT INTO FUNCTION urlCluster(...)` the inserted rows themselves are sent as the request body
    /// (see `IStorageURLBase::write`), so a user-provided `body` would be silently ignored. Reject it
    /// explicitly instead of dropping it, mirroring the same guard in `TableFunctionURL::getStorage`.
    /// This must run before `getActualTableStructure` below, which would otherwise send a body `POST`
    /// for schema inference when the structure is omitted.
    if (is_insert_query && !configuration.body.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The 'body' argument is not supported for INSERT INTO FUNCTION urlCluster(...): "
            "the inserted data is sent as the request body.");

    checkURLClusterDoesNotUseIndexPageWildcards(filename, configuration);
    checkURLClusterDoesNotUseSubqueryBody(configuration);

    if (context->getClientInfo().query_kind == ClientInfo::QueryKind::SECONDARY_QUERY)
    {
        //On worker node this uri won't contain globs
        return std::make_shared<StorageURL>(
            filename,
            StorageID(getDatabaseName(), table_name),
            format,
            std::nullopt /*format settings*/,
            columns,
            ConstraintsDescription{},
            String{},
            context,
            compression_method,
            configuration.headers,
            configuration.body,
            configuration.http_method,
            nullptr,
            /*distributed_processing=*/ true,
            globCaller(),
            /*is_replayed_definition=*/ false,
            /*check_redirect_access=*/ !isTableDefinition(cached_columns));
    }

    checkCallerGrantAppliesOnWorkers(context, cluster_name);

    const bool send_not_overridable = sendNotOverridableAutoToCluster(context, cluster_name);
    return std::make_shared<StorageURLCluster>(
        context,
        cluster_name,
        filename,
        format,
        compression_method,
        StorageID(getDatabaseName(), table_name),
        is_structure_not_overridable && !send_not_overridable ? ColumnsDescription{} : columns,
        ConstraintsDescription{},
        configuration,
        send_not_overridable);
}

void registerTableFunctionURLCluster(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionURLCluster>({.description = R"DOCS_MD(
Allows processing files from URL in parallel from many nodes in a specified cluster. On initiator it creates a connection to all nodes in the cluster, discloses asterisk in URL file path, and dispatches each file dynamically. On the worker node it asks the initiator about the next task to process and processes it. This is repeated until all tasks are finished.

## Syntax {#syntax}

```sql
urlCluster(cluster_name, URL, format, structure [, compression_method] [, headers] [, body])
```

## Arguments {#arguments}

| Argument       | Description                                                                                                                                            |
|----------------|--------------------------------------------------------------------------------------------------------------------------------------------------------|
| `cluster_name` | Name of a cluster that is used to build a set of addresses and connection parameters to remote and local servers.                                      |
| `URL`          | HTTP or HTTPS server address, which can accept `GET` requests (or `POST` requests when `body` is specified). Type: [String](/reference/data-types/string). |
| `format`       | [Format](/reference/formats/index) of the data. Type: [String](/reference/data-types/string).                                                |
| `structure`    | Table structure in `'UserID UInt64, Name String'` format. Determines column names and types. Type: [String](/reference/data-types/string). |
| `compression_method` | Optional. Compression method of the data, e.g. `gzip`, `zstd`, `xz`. By default (`auto`), it is detected from the file extension. Type: [String](/reference/data-types/string). |
| `headers`      | Optional headers in `headers('key1'='value1', 'key2'='value2')` format, sent with every HTTP request.                                         |
| `body`         | Optional request body in `body('content')` form, where `content` is a constant string. Specifying a body promotes the request from `GET` to `POST`, and every node sends the same body. A subquery body, which is supported by [url](/reference/functions/table-functions/url#sending-a-body), is rejected by `urlCluster`, because every node would re-execute the subquery locally. |

## Returned value {#returned-value}

A table with the specified format and structure and with data from the defined `URL`.

## Examples {#examples}

Getting the first 3 lines of a table that contains columns of `String` and [UInt32](/reference/data-types/int-uint) type from HTTP-server which answers in [CSV](/reference/formats/CSV/CSV) format.

1. Create a basic HTTP server using the standard Python 3 tools and start it:

```python
from http.server import BaseHTTPRequestHandler, HTTPServer

class CSVHTTPServer(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header('Content-type', 'text/csv')
        self.end_headers()

        self.wfile.write(bytes('Hello,1\nWorld,2\n', "utf-8"))

if __name__ == "__main__":
    server_address = ('127.0.0.1', 12345)
    HTTPServer(server_address, CSVHTTPServer).serve_forever()
```

```sql
SELECT * FROM urlCluster('cluster_simple','http://127.0.0.1:12345', CSV, 'column1 String, column2 UInt32')
```

## Globs in URL {#globs-in-url}

Patterns in `{ }` are used to generate a set of shards or to specify failover addresses. Supported pattern types and examples see in the description of the [remote](/reference/functions/table-functions/remote#globs-in-addresses) function.
Character `|` inside patterns is used to specify failover addresses. They are iterated in the same order as listed in the pattern. The number of generated addresses is limited by [glob_expansion_max_elements](/reference/settings/session-settings/other#glob_expansion_max_elements) setting.

The addresses are generated one by one as tasks are handed to the nodes of the cluster, so `glob_expansion_max_elements` limits how many addresses a single query may read rather than how large the pattern is, as described for the [url](/reference/functions/table-functions/url#globs-in-url) function. A `_path` or `_file` predicate is applied to each address as it is generated, so the addresses it rejects are generated and counted against the limit as well; only the matching ones are dispatched.

## Related {#related}

-   [HDFS engine](/reference/engines/table-engines/integrations/hdfs)
-   [URL table function](/reference/engines/table-engines/special/url)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, urlSecretArguments(1), {.named_collection_argument = 1});
}

}
