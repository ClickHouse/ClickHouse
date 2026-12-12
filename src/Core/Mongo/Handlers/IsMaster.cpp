#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/IsMaster.h>

namespace DB::MongoProtocol
{

std::vector<Document> IsMasterHandler::handle(const std::vector<OpMessageSection> &, std::shared_ptr<QueryExecutor>)
{
    BSON::DocumentBuilder bson_doc;

    bson_doc.addBool("ismaster", true);
    bson_doc.addBool("isWritablePrimary", true);
    bson_doc.addInt32("maxBsonObjectSize", static_cast<int32_t>(MAX_BSON_OBJECT_SIZE));
    bson_doc.addInt32("maxMessageSizeBytes", static_cast<int32_t>(MAX_MESSAGE_SIZE));
    bson_doc.addInt32("maxWriteBatchSize", static_cast<int32_t>(MAX_WRITE_BATCH_SIZE));
    /// `localTime` is a BSON date rather than a number: a driver reads it as the time of the
    /// server, and an integer of the same milliseconds is a different wire type.
    bson_doc.addDateTime("localTime", static_cast<int64_t>(time(nullptr)) * 1000);
    bson_doc.addInt32("logicalSessionTimeoutMinutes", 30);
    bson_doc.addInt32("minWireVersion", 0);
    bson_doc.addInt32("maxWireVersion", 19);
    bson_doc.addBool("readOnly", false);
    bson_doc.addDouble("ok", 1.0);

    std::vector<Document> result;
    result.push_back(Document(bson_doc.build()));
    return result;
}

void registerIsMasterHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<IsMasterHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
