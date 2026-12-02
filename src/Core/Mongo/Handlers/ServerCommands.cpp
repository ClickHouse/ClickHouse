#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/ServerCommands.h>

#include <Common/Exception.h>
#include <Common/config_version.h>
#include <Common/quoteString.h>

#include <fmt/format.h>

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

/// The database of a command that applies to the whole database rather than to a collection.
String databaseName(const Document & command, const String & command_name)
{
    auto json = command.getRapidJSONRepresentation();
    auto database_it = json.FindMember("$db");
    if (database_it == json.MemberEnd() || !database_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Mongo command '{}' does not contain the '$db' database name", command_name);

    /// The length is kept, so that a null byte is rejected rather than cutting the name.
    String database(database_it->value.GetString(), database_it->value.GetStringLength());
    validateMongoDatabaseName(database, command_name);
    return database;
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

        BSON::ArrayBuilder version_array;
        for (Int32 part : {Int32(VERSION_MAJOR), Int32(VERSION_MINOR), Int32(VERSION_PATCH), Int32(0)})
            version_array.addInt32(part);
        bson_doc.addArray("versionArray", version_array.build());
    }
    else if (command == "killCursors")
    {
        /// The whole result of a `find` is returned in the first batch and the cursor is already
        /// exhausted, so every cursor a client asks about is one this server does not know.
        for (const char * name : {"cursorsKilled", "cursorsNotFound", "cursorsAlive", "cursorsUnknown"})
            bson_doc.addArray(name, BSON::DocumentView());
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

        BSON::ArrayBuilder authenticated_users;
        BSON::ArrayBuilder authenticated_user_roles;
        BSON::DocumentBuilder authentication_info;

        if (!user.empty())
        {
            BSON::DocumentBuilder user_doc;
            user_doc.addString("user", user);
            user_doc.addString("db", "admin");
            authenticated_users.addDocument(user_doc.build());
        }
        authentication_info.addArray("authenticatedUsers", authenticated_users.build());

        for (const auto & role : roles)
        {
            if (role.empty())
                continue;

            BSON::DocumentBuilder role_doc;
            role_doc.addString("role", role);
            role_doc.addString("db", "admin");
            authenticated_user_roles.addDocument(role_doc.build());
        }
        authentication_info.addArray("authenticatedUserRoles", authenticated_user_roles.build());

        bson_doc.addDocument("authInfo", authentication_info.build());
    }

    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.emplace_back(bson_doc.build());
    return result;
}

std::vector<Document> DropDatabaseHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    auto database = databaseName(documents[0].documents[0], "dropDatabase");

    /// The command runs DDL, which `max_execution_time` does not bound end to end, so a deadline
    /// could not be honoured: a request with one must not wait for a lock past it and then drop.
    rejectMaxTime(documents[0].documents[0].getRapidJSONRepresentation(), "dropDatabase");

    /// Mongo answers a `dropDatabase` of a database that does not exist with success, so the drop
    /// has to tolerate it rather than report an error the client does not expect.
    executor->execute(fmt::format("DROP DATABASE IF EXISTS {}", backQuoteIfNeed(database)));

    BSON::DocumentBuilder bson_doc;
    bson_doc.addString("dropped", database);
    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.emplace_back(bson_doc.build());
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
