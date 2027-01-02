#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/Drop.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>

#include <fmt/format.h>

namespace DB::MongoProtocol
{

std::vector<Document> DropHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    auto collection = getCollectionRef(documents[0].documents[0], "drop");
    String namespace_name = collection.database + "." + collection.collection;

    /// The command runs DDL, which `max_execution_time` does not bound end to end, so a deadline
    /// could not be honoured: a request with one must not wait for a lock past it and then drop.
    rejectMaxTime(documents[0].documents[0].getRapidJSONRepresentation(), "drop");

    BSON::DocumentBuilder bson_doc;

    if (objectExists(executor, "TABLE", collection.getQualifiedName()))
    {
        executor->execute(fmt::format("DROP TABLE {}", collection.getQualifiedName()));

        bson_doc.addInt32("nIndexesWas", 1);
        bson_doc.addString("ns", namespace_name);
        bson_doc.addDouble("ok", 1.0);
    }
    else
    {
        /// This is what a Mongo server answers when the namespace does not exist. Clients
        /// treat it as success, so reporting it faithfully keeps `drop` idempotent for them.
        bson_doc.addString("errmsg", "ns not found");
        bson_doc.addInt32("code", 26);
        bson_doc.addString("codeName", "NamespaceNotFound");
        bson_doc.addDouble("ok", 0.0);
    }

    std::vector<Document> result;
    result.emplace_back(bson_doc.build());
    return result;
}

void registerDropHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<DropHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
