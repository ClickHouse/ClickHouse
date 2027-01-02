#include <Core/Mongo/Document.h>
#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/ListCollections.h>

#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

#include <rapidjson/document.h>

namespace DB::ErrorCodes
{
extern const int LIMIT_EXCEEDED;
}

namespace DB::MongoProtocol
{

std::vector<Document> ListCollectionsHandler::handle(
    const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    /// `listCollections` names no collection, only the database it applies to.
    String database;
    bool name_only = false;
    std::optional<String> filter_name;
    {
        /// Validated the same way as by the other commands: a zero byte or another character that is
        /// not allowed in a name is refused rather than cut off, which would list another database.
        database = getDatabaseName(documents[0].documents[0], "listCollections");
        auto json = documents[0].documents[0].getRapidJSONRepresentation();

        /** A field that changes what the command answers must be honoured or refused rather than
          * dropped. `nameOnly` is honoured: it asks for the names and types alone, without the
          * options and the index of each collection. A `filter` is honoured as an equality on
          * `name` - which is how a driver probes for one collection - and refused beyond that;
          * `cursor` options are refused, because everything is answered in the first batch.
          * `authorizedCollections` only relaxes which collections the client may list when it
          * lacks the privilege to list them all, and `SHOW TABLES` already lists exactly the
          * tables the authenticated user is allowed to see, so both of its values are that same
          * listing here.
          */
        static const std::unordered_set<String> supported_fields{"filter", "nameOnly", "authorizedCollections", "cursor"};
        rejectUnsupportedCommandFields(json, supported_fields, "listCollections");
        filter_name = getNameEqualityFilter(json, "listCollections");
        rejectNonEmptyDocumentOption(json, "cursor", "listCollections");
        getBoolOption(json, "authorizedCollections", "listCollections");
        name_only = getBoolOption(json, "nameOnly", "listCollections").value_or(false);
    }

    /// A database that does not exist has no collections, as in Mongo, where listing them
    /// returns an empty cursor rather than an error.
    std::vector<std::string> names;
    if (objectExists(executor, "DATABASE", backQuoteIfNeed(database)))
    {
        try
        {
            names = splitByNewline(executor->execute(fmt::format("SHOW TABLES FROM {}", backQuoteIfNeed(database))));
        }
        catch (const Exception & e)
        {
            /// The database was dropped after the probe: it has no collections all the same.
            if (!failedOnMissingDatabase(e, executor, database))
                throw;
        }
    }

    /// The reply is `{"cursor": {"firstBatch": [...], "id": 0, "ns": "<db>.$cmd.listCollections"}, "ok": 1}`.
    BSON::DocumentBuilder cursor;

    {
        static constexpr std::string_view key_identifier = "firstBatch";
        BSON::DocumentBuilder first_batch;

        size_t index = 0;
        for (const auto & name : names)
        {
            if (name.empty() || (filter_name && name != *filter_name))
                continue;

            BSON::DocumentBuilder collection_doc;

            collection_doc.addString("name", name);
            collection_doc.addString("type", "collection");

            /// With `nameOnly` the reply carries the name and the type of each collection and
            /// nothing else; without it, also the options, the id index and the info.
            if (!name_only)
            {
                BSON::DocumentBuilder options_doc;
                BSON::DocumentBuilder id_index_doc;
                BSON::DocumentBuilder info;
                info.addBool("readOnly", false);

                collection_doc.addDocument("options", options_doc.build());
                collection_doc.addDocument("idIndex", id_index_doc.build());
                collection_doc.addDocument("info", info.build());
            }

            auto key_str = std::to_string(index);
            ++index;
            first_batch.addDocument(key_str, collection_doc.build());

            /// The reply is one BSON document, and a reply larger than the `maxBsonObjectSize`
            /// advertised by `isMaster` must be rejected rather than sent: there is no `getMore`
            /// to split it over. The batch is checked as it grows; the envelope around it is checked
            /// below, once the reply is whole.
            if (first_batch.size() > MAX_BSON_OBJECT_SIZE)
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

    if (result_doc.size() > MAX_BSON_OBJECT_SIZE)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "The list of collections is larger than the largest reply that can be sent ({} bytes)",
            MAX_BSON_OBJECT_SIZE);
    }

    std::vector<Document> result;
    result.push_back(Document(result_doc.build()));
    return result;
}

void registerListCollectionsHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<ListCollectionsHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
