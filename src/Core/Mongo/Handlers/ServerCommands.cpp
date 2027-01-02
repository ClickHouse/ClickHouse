#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/ServerCommands.h>

#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/config_version.h>
#include <Common/quoteString.h>

#include <fmt/format.h>

#include <memory>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace DB::MongoProtocol
{

namespace
{

/// The command a document invokes is its first key, the same way the registry dispatches on it.
String commandName(const Document & command)
{
    auto keys = command.getDocumentKeys();
    if (keys.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command document is empty");
    return keys[0];
}


}

std::vector<Document> ServerCommandsHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    auto command = commandName(documents[0].documents[0]);

    BSON::DocumentBuilder bson_doc;

    if (command == "buildInfo" || command == "buildinfo")
    {
        /// A driver reads the version to decide which features it may use. ClickHouse is not a
        /// Mongo server, so the version it reports is its own, and `maxWireVersion` of `isMaster`
        /// is what actually gates the protocol features.
        bson_doc.addString("version", VERSION_STRING);
        bson_doc.addString("gitVersion", VERSION_GITHASH);
        bson_doc.addBool("debug", false);
        bson_doc.addInt32("maxBsonObjectSize", static_cast<int32_t>(MAX_BSON_OBJECT_SIZE));

        BSON::DocumentBuilder version_array;
        for (size_t i = 0; i < 4; ++i)
        {
            const Int32 version[] = {Int32(VERSION_MAJOR), Int32(VERSION_MINOR), Int32(VERSION_PATCH), 0};
            auto key = std::to_string(i);
            version_array.addInt32(key, version[i]);
        }
        bson_doc.addArray("versionArray", version_array.build());
    }
    else if (command == "killCursors")
    {
        /// The whole result of a `find` is returned in the first batch and the cursor is already
        /// exhausted, so every cursor a client asks about is one this server does not know: each
        /// requested id is reported in `cursorsNotFound`. A malformed request is refused rather
        /// than acknowledged, the same way the other commands refuse theirs.
        const Document & request = documents[0].documents[0];
        rejectUnsupportedCommandFields(request.getRapidJSONRepresentation(), {"cursors"}, "killCursors");

        const auto request_view = request.view();
        const auto collection_field = request_view.find("killCursors");
        if (!collection_field || collection_field->type() != BSONType::STRING || collection_field->getString().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'killCursors' command must name a collection as a non-empty string");

        const auto cursors_field = request_view.find("cursors");
        if (!cursors_field || cursors_field->type() != BSONType::ARRAY)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'cursors' field of a 'killCursors' command must be an array of cursor ids");

        std::vector<Int64> requested_ids;
        for (const auto & cursor : cursors_field->getArray())
        {
            if (cursor.type() == BSONType::INT64)
                requested_ids.push_back(cursor.getInt64());
            else if (cursor.type() == BSONType::INT32)
                requested_ids.push_back(cursor.getInt32());
            else
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'cursors' of a 'killCursors' command must be integer cursor ids");
        }

        BSON::DocumentBuilder killed;
        bson_doc.addArray("cursorsKilled", killed.build());

        BSON::DocumentBuilder not_found;
        for (size_t i = 0; i < requested_ids.size(); ++i)
        {
            auto key = std::to_string(i);
            not_found.addInt64(key, requested_ids[i]);
        }
        bson_doc.addArray("cursorsNotFound", not_found.build());

        BSON::DocumentBuilder alive;
        bson_doc.addArray("cursorsAlive", alive.build());

        BSON::DocumentBuilder unknown;
        bson_doc.addArray("cursorsUnknown", unknown.build());
    }
    else if (command == "connectionStatus")
    {
        /// The authenticated principal of this connection: what `saslStart` authenticated the
        /// session as, and the ClickHouse roles of that user. Before a successful `saslStart`
        /// both arrays are empty, which is how Mongo reports an anonymous connection. ClickHouse
        /// users and roles are not scoped by a database, so the database of both is `admin` -
        /// the database Mongo keeps the cluster-wide principals in.
        String user = executor->getAuthenticatedUserName();
        std::vector<String> roles;
        if (!user.empty())
            roles = splitByNewline(executor->execute("SELECT arrayJoin(currentRoles())"));

        BSON::DocumentBuilder authenticated_users;
        BSON::DocumentBuilder authenticated_user_roles;
        BSON::DocumentBuilder authentication_info;

        if (!user.empty())
        {
            BSON::DocumentBuilder user_doc;
            user_doc.addString("user", user);
            user_doc.addString("db", "admin");
            authenticated_users.addDocument("0", user_doc.build());
        }
        authentication_info.addArray("authenticatedUsers", authenticated_users.build());

        size_t index = 0;
        for (const auto & role : roles)
        {
            if (role.empty())
                continue;

            BSON::DocumentBuilder role_doc;
            role_doc.addString("role", role);
            role_doc.addString("db", "admin");

            auto key_str = std::to_string(index);
            ++index;
            authenticated_user_roles.addDocument(key_str, role_doc.build());
        }
        authentication_info.addArray("authenticatedUserRoles", authenticated_user_roles.build());

        bson_doc.addDocument("authInfo", authentication_info.build());
    }

    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.push_back(Document(bson_doc.build()));
    return result;
}

std::vector<Document> DropDatabaseHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    auto database = getDatabaseName(documents[0].documents[0], "dropDatabase");

    /// A field of the command that would change what the drop does or promises - a `maxTimeMS`
    /// bound - must be refused rather than acknowledged and ignored, the same way the read
    /// commands refuse theirs.
    rejectUnsupportedCommandFields(documents[0].documents[0].getRapidJSONRepresentation(), {}, "dropDatabase");

    validateWriteConcern(documents[0].documents[0].getRapidJSONRepresentation(), "dropDatabase");

    /// Mongo answers a `dropDatabase` of a database that does not exist with success, so the drop
    /// has to tolerate it rather than report an error the client does not expect.
    executor->execute(fmt::format("DROP DATABASE IF EXISTS {}", backQuoteIfNeed(database)));

    BSON::DocumentBuilder bson_doc;
    bson_doc.addString("dropped", database);
    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.push_back(Document(bson_doc.build()));
    return result;
}

void registerServerCommandsHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<ServerCommandsHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);

    auto drop_database = std::make_shared<DropDatabaseHandler>();
    for (const auto & identifier : drop_database->getIdentifiers())
        registry->addHandler(identifier, drop_database);
}

}
