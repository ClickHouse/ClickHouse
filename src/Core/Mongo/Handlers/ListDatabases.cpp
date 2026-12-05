#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/ListDatabases.h>

#include <Common/Exception.h>


namespace DB::ErrorCodes
{
extern const int LIMIT_EXCEEDED;
}

namespace DB::MongoProtocol
{

std::vector<Document> ListDatabasesHandler::handle(
    const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    bool name_only = false;
    std::optional<String> filter_name;
    {
        auto json = documents[0].documents[0].getRapidJSONRepresentation();

        /** A field that changes what the command answers must be honoured or refused rather than
          * dropped. `nameOnly` is honoured: it asks for the name of each database alone. A
          * `filter` is honoured as an equality on `name` and refused beyond that.
          * `authorizedDatabases` only relaxes which databases the client may list when it lacks
          * the privilege to list them all, and `SHOW DATABASES` already lists exactly the
          * databases the authenticated user is allowed to see, so both of its values are that
          * same listing here.
          */
        static const std::unordered_set<String> supported_fields{"filter", "nameOnly", "authorizedDatabases"};
        rejectUnsupportedCommandFields(json, supported_fields, "listDatabases");
        filter_name = getNameEqualityFilter(json, "listDatabases");
        getBoolOption(json, "authorizedDatabases", "listDatabases");
        name_only = getBoolOption(json, "nameOnly", "listDatabases").value_or(false);
    }

    auto out = executor->execute("SHOW DATABASES");
    auto names = splitByNewline(out);

    /// A database is `empty` when it holds no collection the user can see. The databases that hold
    /// any are listed in one query rather than one probe per database, and only when the reply
    /// carries `empty` at all.
    std::unordered_set<String> non_empty_databases;
    if (!name_only)
    {
        for (auto & database : splitByNewline(executor->execute("SELECT DISTINCT database FROM system.tables WHERE NOT is_temporary")))
            non_empty_databases.insert(std::move(database));
    }

    BSON::DocumentBuilder bson_doc;

    {
        static constexpr std::string_view key_identifier = "databases";
        BSON::DocumentBuilder databases;

        size_t index = 0;
        for (const auto & name : names)
        {
            if (name.empty() || (filter_name && name != *filter_name))
                continue;

            BSON::DocumentBuilder database_doc;
            database_doc.addString("name", name);
            /// With `nameOnly` the reply carries the name of each database and nothing else.
            if (!name_only)
                database_doc.addBool("empty", !non_empty_databases.contains(name));

            auto key_str = std::to_string(index);
            ++index;
            databases.addDocument(key_str, database_doc.build());

            /// The reply is one BSON document, and a reply larger than the `maxBsonObjectSize`
            /// advertised by `isMaster` must be rejected rather than sent: there is no `getMore`
            /// to split it over. The array is checked as it grows; the envelope around it is checked
            /// below, once the reply is whole.
            if (databases.size() > MAX_BSON_OBJECT_SIZE)
            {
                throw Exception(
                    ErrorCodes::LIMIT_EXCEEDED,
                    "The list of databases is larger than the largest reply that can be sent ({} bytes)",
                    MAX_BSON_OBJECT_SIZE);
            }
        }

        bson_doc.addArray(key_identifier, databases.build());
    }
    bson_doc.addDouble("ok", 1.0);

    if (bson_doc.size() > MAX_BSON_OBJECT_SIZE)
    {
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "The list of databases is larger than the largest reply that can be sent ({} bytes)",
            MAX_BSON_OBJECT_SIZE);
    }

    std::vector<Document> result;
    result.push_back(Document(bson_doc.build()));
    return result;
}

void registerListDatabasesHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<ListDatabasesHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
