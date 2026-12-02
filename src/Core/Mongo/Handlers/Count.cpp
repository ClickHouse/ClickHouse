#include <Core/Mongo/DocumentCollectionShape.h>
#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/Count.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#include <Parsers/Mongo/Utils.h>
#include <Parsers/Mongo/parseMongoQuery.h>

#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>

#include <bson/bson.h>
#include <fmt/format.h>
#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
}

namespace DB::MongoProtocol
{

std::vector<Document> CountHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    const auto & document = documents[0].documents[0];
    auto collection = getCollectionRef(document, "count");

    auto json_representation = document.getRapidJSONRepresentation();

    /// A `count` answers the size of the result of a `find`, so it takes the same fields, and a
    /// field it does not implement is refused for the same reason.
    static const std::unordered_set<String> supported_fields{"query", "limit", "skip", "hint"};
    rejectUnsupportedCommandFields(json_representation, supported_fields, "count");
    validateHintOption(json_representation, "count");

    /// `count` is the size of the result of a `find`, so its filter takes exactly the same
    /// path as the filter of a `find` - including the normalization of subdocument paths.
    String serialized_filter = "{}";
    if (auto query_it = json_representation.FindMember("query"); query_it != json_representation.MemberEnd() && !query_it->value.IsNull())
    {
        if (!query_it->value.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'query' of a 'count' command must be a document");

        rapidjson::StringBuffer buffer;
        rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
        query_it->value.Accept(writer);
        serialized_filter = modifyFilter(buffer.GetString());
    }

    /// The count options `limit` and `skip` bound the documents being counted. Mongo reads a
    /// negative `limit` as its absolute value, the same way `find` does.
    auto limit = getWholeNumberOption(json_representation, "limit", "count").value_or(0);
    auto skip = getWholeNumberOption(json_representation, "skip", "count").value_or(0);
    if (skip < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'skip' of a 'count' command must not be negative");

    auto mongo_dialect_query = fmt::format("db.{}.find({})", collection.collection, serialized_filter);
    if (skip != 0)
        mongo_dialect_query += fmt::format(".skip({})", skip);
    if (limit != 0)
        mongo_dialect_query += fmt::format(".limit({})", Mongo::limitMagnitude(limit));

    const auto max_query_size = mongo_dialect_query.size();
    /// The reparse runs under the parser limits of the session, the same ones the Mongo dialect
    /// parses under, so that the wire endpoint accepts exactly what the dialect accepts.
    const auto limits = executor->getParserLimits();
    auto parser = Mongo::ParserMongoQuery(max_query_size, limits.max_parser_depth, limits.max_parser_backtracks);
    auto ast = Mongo::parseMongoQuery(
        parser,
        mongo_dialect_query.data(),
        mongo_dialect_query.data() + mongo_dialect_query.size(),
        "",
        max_query_size,
        limits.max_parser_depth,
        limits.max_parser_backtracks,
        collection.database);

    /// A collection of documents addresses its fields as the paths of the document column.
    adaptQueryToCollectionShape(ast, collection, executor);

    String sql_query;
    {
        WriteBufferFromString sql_buffer(sql_query);
        ast->format(sql_buffer, IAST::FormatSettings(true));
    }

    /// Mongo reads a collection that does not exist as empty rather than raising an error, so
    /// its `count` is 0. The query is translated first, so that a malformed query is still an
    /// error.
    Int64 count = 0;
    if (objectExists(executor, "TABLE", collection.getQualifiedName()))
    {
        try
        {
            auto output = executor->execute(fmt::format("SELECT count() FROM ({}) FORMAT TSV", sql_query));

            /// A ClickHouse table is free to hold more rows than an `int32` can count.
            count = std::stoll(output);
        }
        catch (const Exception & e)
        {
            /// The collection was dropped after the probe: its count is 0 all the same.
            if (!failedOnMissingCollection(e, executor, collection))
                throw;
        }
    }

    /// Owned until the reply is built, so a request refused half-way through does not leak it.
    std::unique_ptr<bson_t, decltype(&bson_destroy)> bson_doc_holder(bson_new(), &bson_destroy);
    bson_t * bson_doc = bson_doc_holder.get();

    if (count <= INT32_MAX)
        BSON_APPEND_INT32(bson_doc, "n", static_cast<int32_t>(count));
    else
        BSON_APPEND_INT64(bson_doc, "n", count);
    BSON_APPEND_DOUBLE(bson_doc, "ok", 1.0);

    std::vector<Document> result;
    bson_t * released = bson_doc_holder.release();
    result.push_back(Document(released));
    return result;
}

void registerCountHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<CountHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
