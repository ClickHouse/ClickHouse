#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/Create.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>

#include <algorithm>
#include <string_view>

#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <rapidjson/document.h>

namespace DB::ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

namespace DB::MongoProtocol
{

std::vector<Document> CreateHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    /// The collection to create is the value of the `create` field of the command itself.
    auto collection = getCollectionRef(documents[0].documents[0], "create");

    /// Everything `createCollection` creates is the same plain placeholder table, while most of its
    /// options - `validator`, `collation`, `capped`, `timeseries`, `viewOn`, `clusteredIndex` and so
    /// on - ask for a collection with semantics of its own. Acknowledging them with `ok: 1` would
    /// promise a validation, an ordering or an eviction that never happens, so any option other
    /// than the generic fields every command may carry is rejected.
    {
        static constexpr std::string_view generic_fields[] = {
            "create", "$db", "lsid", "$clusterTime", "$readPreference", "writeConcern", "comment",
            "apiVersion", "apiStrict", "apiDeprecationErrors", "maxTimeMS"};

        auto json = documents[0].documents[0].getRapidJSONRepresentation();
        for (auto option = json.MemberBegin(); option != json.MemberEnd(); ++option)
        {
            std::string_view name(option->name.GetString(), option->name.GetStringLength());
            if (std::find(std::begin(generic_fields), std::end(generic_fields), name) == std::end(generic_fields))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The option '{}' of the 'create' command is not supported", name);
        }

        /// The command runs DDL, which `max_execution_time` does not bound end to end, so a
        /// deadline could not be honoured: a request with one must not run without it.
        rejectMaxTime(json, "create");
    }

    /// Creating a namespace that already exists is an error in Mongo, not a no-op: clients rely
    /// on the duplicate-namespace error to detect that somebody else created the collection first.
    if (objectExists(executor, "TABLE", collection.getQualifiedName()))
    {
        BSON::DocumentBuilder error_doc;

        String message = fmt::format("Collection already exists. NS: {}.{}", collection.database, collection.collection);
        error_doc.addString("errmsg", message);
        error_doc.addInt32("code", 48);
        error_doc.addString("codeName", "NamespaceExists");
        error_doc.addDouble("ok", 0.0);

        std::vector<Document> result;
        result.emplace_back(error_doc.build());
        return result;
    }

    /// The access rights of a `CREATE ... IF NOT EXISTS` are checked before it finds out that there
    /// is nothing to create, so it is only issued for a database that is missing: a collection in
    /// an existing database must need no more than the grant to create a table there.
    if (!objectExists(executor, "DATABASE", backQuoteIfNeed(collection.database)))
        executor->execute(fmt::format("CREATE DATABASE IF NOT EXISTS {}", backQuoteIfNeed(collection.database)));

    /// A collection created explicitly has no documents to infer a schema from, so it starts as
    /// a single `JSON` column. The first `insert` replaces that placeholder with a column per
    /// field of the inserted document, which is what a collection created implicitly by an
    /// `insert` gets right away. No `IF NOT EXISTS`: a collection created concurrently between
    /// the probe above and this statement must surface as an error, not as a false success.
    /// The comment marks the table as that placeholder: the shape of its columns alone is also
    /// the shape of an ordinary table a user may have created, and the rewrite of the first
    /// `insert` must not retype somebody else's table (see `isPlaceholderCollection`).
    executor->execute(fmt::format(
        "CREATE TABLE {} (json JSON) ENGINE = MergeTree ORDER BY tuple() COMMENT {}",
        collection.getQualifiedName(),
        quoteString(PLACEHOLDER_COLLECTION_COMMENT)));

    BSON::DocumentBuilder bson_doc;
    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.emplace_back(bson_doc.build());
    return result;
}

void registerCreateHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<CreateHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
