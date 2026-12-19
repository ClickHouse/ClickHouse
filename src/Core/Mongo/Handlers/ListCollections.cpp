#include <Core/Mongo/Document.h>
#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/ListCollections.h>

#include <functional>

#include <Access/Common/AccessType.h>
#include <Access/ContextAccess.h>
#include <Interpreters/Context.h>
#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <rapidjson/document.h>

namespace DB::ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int BAD_ARGUMENTS;
extern const int LIMIT_EXCEEDED;
}

namespace DB::MongoProtocol
{

namespace
{

struct CollectionEntry
{
    String name;
    /// A view is listed as a view rather than as a collection: it cannot be written to.
    bool is_view = false;
};

/// The tables of the database, as `system.tables` shows them to the user, i.e. filtered by the
/// grants of the user the same way as `SHOW TABLES` does.
std::vector<CollectionEntry> getCollections(const String & database, std::shared_ptr<QueryExecutor> executor)
{
    auto output = executor->execute(fmt::format(
        "SELECT name, engine IN ('View', 'MaterializedView') FROM system.tables WHERE database = {} ORDER BY name "
        "FORMAT JSONCompactEachRow",
        quoteString(database)));

    std::vector<CollectionEntry> entries;
    for (const auto & line : splitByNewline(output))
    {
        if (line.empty())
            continue;
        rapidjson::Document row;
        row.Parse(line.data(), line.size());
        if (row.HasParseError() || !row.IsArray() || row.Size() != 2 || !row[0].IsString() || !row[1].IsUint())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected row in the list of the tables of the database '{}'", database);
        entries.push_back({String(row[0].GetString(), row[0].GetStringLength()), row[1].GetUint() != 0});
    }
    return entries;
}

}

std::vector<Document> ListCollectionsHandler::handle(
    const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    /// `listCollections` names no collection, only the database it applies to.
    String database;
    std::function<bool(const String &)> name_filter;
    bool name_only = false;
    bool authorized_collections = false;
    {
        auto json = documents[0].documents[0].getRapidJSONRepresentation();
        auto database_it = json.FindMember("$db");
        if (database_it == json.MemberEnd() || !database_it->value.IsString())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'listCollections' command does not contain the '$db' database name");
        /// The length is kept, so that a null byte is rejected rather than cutting the name.
        database = String(database_it->value.GetString(), database_it->value.GetStringLength());
        validateMongoDatabaseName(database, "listCollections");
        name_filter = getNameFilter(json, "listCollections");
        name_only = getBoolOption(json, "nameOnly", "listCollections").value_or(false);
        authorized_collections = getBoolOption(json, "authorizedCollections", "listCollections").value_or(false);
    }

    /// Listing the collections of a database needs a grant on the whole database, as the
    /// `listCollections` privilege of Mongo is a privilege on the database. Without it, Mongo
    /// lists only the collections the user has some privilege on, and only when asked for exactly
    /// that, with `authorizedCollections: true` and `nameOnly: true`; the listing of `system.tables`
    /// below is filtered by the grants of the user the same way.
    if (!(authorized_collections && name_only)
        && !executor->getQueryContext()->getAccess()->isGranted(AccessType::SHOW_TABLES, database))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Not authorized to list the collections of the database '{}': it needs the 'SHOW TABLES' grant on the whole database, "
            "or 'authorizedCollections: true' with 'nameOnly: true' to list only the collections the user has a grant on",
            database);

    /// A database that does not exist has no collections, as in Mongo, where listing them
    /// returns an empty cursor rather than an error.
    std::vector<CollectionEntry> collections;
    if (objectExists(executor, "DATABASE", backQuoteIfNeed(database)))
        collections = getCollections(database, executor);

    /// The reply is `{"cursor": {"firstBatch": [...], "id": 0, "ns": "<db>.$cmd.listCollections"}, "ok": 1}`.
    BSON::DocumentBuilder cursor;

    {
        static constexpr std::string_view key_identifier = "firstBatch";
        BSON::DocumentBuilder first_batch;

        size_t index = 0;
        for (const auto & [name, is_view] : collections)
        {
            if (name.empty() || !name_filter(name))
                continue;

            BSON::DocumentBuilder collection_doc;

            collection_doc.addString("name", name);
            collection_doc.addString("type", is_view ? "view" : "collection");

            /// With `nameOnly` a Mongo server answers with the name and the type alone.
            if (!name_only)
            {
                BSON::DocumentBuilder options_doc;
                BSON::DocumentBuilder id_index_doc;
                BSON::DocumentBuilder info;
                info.addBool("readOnly", is_view);

                collection_doc.addDocument("options", options_doc.build());
                collection_doc.addDocument("idIndex", id_index_doc.build());
                collection_doc.addDocument("info", info.build());
            }

            auto key_str = std::to_string(index);
            ++index;
            first_batch.addDocument(key_str, collection_doc.build());

            /// The reply is one BSON document, and a reply larger than the `maxBsonObjectSize`
            /// advertised by `isMaster` must be rejected rather than sent: there is no `getMore`
            /// to split it over. The length of the batch under construction is checked as it grows;
            /// the envelope around it is checked below, once the reply is whole.
            if (first_batch.byteSize() > MAX_BSON_OBJECT_SIZE)
            {
                throw Exception(
                    ErrorCodes::LIMIT_EXCEEDED,
                    "The list of collections is larger than the largest reply that can be sent ({} bytes)",
                    MAX_BSON_OBJECT_SIZE);
            }
        }

        cursor.addArray(key_identifier, first_batch.build());
    }
    cursor.addInt64("id", 0);
    String namespace_name = database + ".$cmd.listCollections";
    cursor.addString("ns", namespace_name);

    BSON::DocumentBuilder result_doc;
    result_doc.addDocument("cursor", cursor.build());
    result_doc.addDouble("ok", 1.0);

    if (result_doc.byteSize() > MAX_BSON_OBJECT_SIZE)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "The list of collections is larger than the largest reply that can be sent ({} bytes)",
            MAX_BSON_OBJECT_SIZE);
    }

    std::vector<Document> result;
    result.emplace_back(result_doc.build());
    return result;
}

void registerListCollectionsHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<ListCollectionsHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
