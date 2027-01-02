#include <Core/Mongo/Document.h>
#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/Distinct.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/MongoProtocol.h>
#include <Parsers/Mongo/ParserMongoQuery.h>
#include <Parsers/Mongo/parseMongoQuery.h>

#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>

#include <rapidjson/document.h>
#include <rapidjson/stringbuffer.h>
#include <rapidjson/writer.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int LIMIT_EXCEEDED;
}

namespace DB::MongoProtocol
{

std::vector<Document> DistinctHandler::handle(const std::vector<OpMessageSection> & documents, std::shared_ptr<QueryExecutor> executor)
{
    const auto & document = documents[0].documents[0];
    auto collection = getCollectionRef(document, "distinct");

    auto json_representation = document.getRapidJSONRepresentation();
    rejectUnsupportedOptions(json_representation, "distinct", {"collation", "hint"});
    auto key_it = json_representation.FindMember("key");
    if (key_it == json_representation.MemberEnd() || !key_it->value.IsString())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'distinct' command must name a field in 'key'");

    /// `distinct` is a `$group` on the field, so it goes through the pipeline translation rather
    /// than building a `SELECT DISTINCT` of its own.
    rapidjson::Document pipeline;
    auto & allocator = pipeline.GetAllocator();
    pipeline.SetArray();

    if (auto query_it = json_representation.FindMember("query"); query_it != json_representation.MemberEnd())
    {
        /// A `query` that is not a document is a malformed request, as it is for a `find` and a
        /// `count`: reading it as no filter at all would answer it with the distinct values of the
        /// whole collection, which is a different - and wider - result than the one asked for.
        if (!query_it->value.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'query' of a 'distinct' command must be a document");

        if (query_it->value.MemberCount() > 0)
        {
            rapidjson::Value match(rapidjson::kObjectType);
            rapidjson::Value filter;
            filter.CopyFrom(query_it->value, allocator);
            match.AddMember("$match", filter, allocator);
            pipeline.PushBack(match, allocator);
        }
    }

    {
        rapidjson::Value path(rapidjson::kStringType);
        path.SetString(("$" + String(key_it->value.GetString(), key_it->value.GetStringLength())).c_str(), allocator);

        rapidjson::Value key(rapidjson::kObjectType);
        key.AddMember("_id", path, allocator);

        rapidjson::Value group(rapidjson::kObjectType);
        group.AddMember("$group", key, allocator);
        pipeline.PushBack(group, allocator);
    }

    /// The `query` of a `distinct` becomes a `$match` stage, whose filter `serializePipeline`
    /// normalizes the same way the filter of a `find` is normalized.
    auto serialized_pipeline = serializePipeline(pipeline);

    auto mongo_dialect_query = fmt::format("{}.aggregate({})", MONGO_DIALECT_PLACEHOLDER_NAMESPACE, serialized_pipeline);

    auto ast = parseMongoDialectCommand(mongo_dialect_query, collection, *executor);

    String sql_query;
    {
        WriteBufferFromString sql_buffer(sql_query);
        ast->format(sql_buffer, IAST::FormatSettings(true));
    }

    /// `distinct` on an array-valued field is element-wise in Mongo: a document whose field
    /// holds `["red", "blue"]` contributes the elements, not the array. `flatten([x])` reads a
    /// scalar as the one-element array and an array as its elements - the same normalization the
    /// filters use for `$eq` and `$in` - so one expression covers both; an array of arrays is
    /// flattened all the way down, the same known limitation those filters have. The grouped
    /// values of the pipeline are unwrapped, deduplicated again (two arrays are free to share
    /// elements) and returned in ascending order, which Mongo promises and a `GROUP BY` alone
    /// does not.
    ///
    /// A `Dynamic` or a `Variant` holds an array in some rows and a scalar in others, and
    /// `flatten([x])` of it is an `Array(Dynamic)` whose element keeps the array in one piece, so
    /// its value is converted to `Array(Dynamic)` row by row instead: the held array itself, or the
    /// array of the one value. Only the expression for the type of the column has to be valid for
    /// it, and its type is the type of the result, so the other one is replaced with
    /// `__mongo_unreachable`, which names no column (see `makeBySingleValueOrArray`): the analyzer
    /// replaces an `if` of a constant condition with the branch it selects when the other one
    /// cannot be analyzed.
    static constexpr auto may_hold_array = "(startsWith(toTypeName(_id), 'Dynamic') OR startsWith(toTypeName(_id), 'Variant('))";
    static constexpr auto dynamic_elements
        = "CAST(if(startsWith(dynamicType(CAST(_id, 'Dynamic')), 'Array('), CAST(_id, 'Dynamic'), "
          "CAST([CAST(_id, 'Dynamic')], 'Dynamic')), 'Array(Dynamic)')";
    sql_query = fmt::format(
        "SELECT DISTINCT arrayJoin(if({0}, if({0}, {1}, __mongo_unreachable), if({0}, __mongo_unreachable, flatten([_id])))) AS _id "
        "FROM ({2}) ORDER BY _id ASC SETTINGS allow_suspicious_types_in_order_by = 1 FORMAT JSON",
        may_hold_array,
        dynamic_elements,
        sql_query);

    /// Mongo reads a collection that does not exist as empty rather than raising an error, so
    /// its distinct values are `[]`, and so are the ones of the placeholder of `createCollection`. The query is translated first, so that a malformed query
    /// is still an error.
    if (!collectionHasSchema(collection, executor))
    {
        BSON::DocumentBuilder empty_reply;

        BSON::DocumentBuilder values;
        static constexpr std::string_view key_identifier = "values";
        empty_reply.addArray(key_identifier, values.build());
        empty_reply.addDouble("ok", 1.0);

        std::vector<Document> result;
        result.emplace_back(empty_reply.build());
        return result;
    }

    auto output = executor->execute(sql_query, {}, getMaxTimeSettings(json_representation, "distinct"));

    rapidjson::Document result_json;
    parseQueryResult(result_json, output);

    auto columns = extractResultColumns(result_json);
    if (columns.size() != 1 || columns[0].first != "_id")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The result of the query has no '_id'");

    auto data_it = result_json.FindMember("data");
    if (data_it == result_json.MemberEnd() || !data_it->value.IsArray())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The result of the query has no rows");

    /// The reply is `{"values": [...], "ok": 1}`, and the values keep the types of the column
    /// (see `appendTypedValue`).
    BSON::DocumentBuilder reply;
    {
        static constexpr std::string_view key_identifier = "values";
        BSON::DocumentBuilder values;
        size_t index = 0;
        for (const auto & row : data_it->value.GetArray())
        {
            /// `meta` promises the column, so every row has it.
            auto value_it = row.FindMember("_id");
            if (value_it != row.MemberEnd())
            {
                appendTypedValue(values, std::to_string(index), value_it->value, columns[0].second);
                ++index;
            }

            /// The running size of the `values` array is exact, so an oversized result is rejected
            /// before the whole reply is built.
            if (values.byteSize() > MAX_BSON_OBJECT_SIZE)
                throw Exception(
                    ErrorCodes::LIMIT_EXCEEDED,
                    "The result is larger than the largest reply that can be sent ({} bytes). "
                    "Ask for less at a time, with a filter in 'query'",
                    MAX_BSON_OBJECT_SIZE);
        }
        reply.addArray(key_identifier, values.build());
        reply.addDouble("ok", 1.0);

        /// The bound holds for the reply document sent on the wire, envelope included.
        if (reply.byteSize() > MAX_BSON_OBJECT_SIZE)
            throw Exception(
                ErrorCodes::LIMIT_EXCEEDED,
                "The result is larger than the largest reply that can be sent ({} bytes). "
                "Ask for less at a time, with a filter in 'query'",
                MAX_BSON_OBJECT_SIZE);
    }

    std::vector<Document> result;
    result.emplace_back(reply.build());
    return result;
}

void registerDistinctHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<DistinctHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
