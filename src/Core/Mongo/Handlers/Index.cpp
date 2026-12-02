#include <Core/Mongo/Handler.h>
#include <Core/Mongo/Handlers/HandlerRegistry.h>
#include <Core/Mongo/Handlers/Index.h>

#include <fmt/format.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>

namespace DB::ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
extern const int UNKNOWN_IDENTIFIER;
}

namespace DB::MongoProtocol
{

namespace
{

/// Whether the collection has a column of that name. A data skipping index is created on a column,
/// while a Mongo application may create an index on a field no document has mentioned yet, which
/// the schema of a ClickHouse table cannot express.
bool fieldIsAColumn(const CollectionRef & collection, const String & field, std::shared_ptr<QueryExecutor> executor)
{
    auto answer = executor->execute(fmt::format(
        "SELECT count() > 0 FROM system.columns WHERE database = {} AND table = {} AND name = {} FORMAT TSV",
        quoteString(collection.database),
        quoteString(collection.collection),
        quoteString(field)));
    return answer.starts_with('1');
}

}

std::vector<Document> IndexHandler::handle(const std::vector<OpMessageSection> & sections, std::shared_ptr<QueryExecutor> executor)
{
    auto collection = getCollectionRef(sections[0].documents[0], "createIndexes");

    auto doc = sections[0].documents[0].getRapidJSONRepresentation();

    /// A field of the command that would change what the write does or promises - a `maxTimeMS`
    /// bound, a `commitQuorum` - must be refused rather than acknowledged and ignored, the same
    /// way the read commands refuse theirs.
    static const std::unordered_set<String> supported_fields{"indexes"};
    rejectUnsupportedCommandFields(doc, supported_fields, "createIndexes");

    validateWriteConcern(doc, "createIndexes");
    auto indexes_it = doc.FindMember("indexes");
    if (indexes_it == doc.MemberEnd() || !indexes_it->value.IsArray())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'createIndexes' command does not contain the 'indexes' array");

    for (const auto & index : indexes_it->value.GetArray())
    {
        if (!index.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "An index of the 'createIndexes' command must be a document");

        /** The only semantics this handler implements is a single-field index that may speed up equality
          * filters (a `bloom_filter` data skipping index). Everything else - uniqueness, compound keys,
          * TTL, special index types - is a contract the server cannot honor, so acknowledging it with
          * `ok: 1` would silently change the behavior the application relies on. Reject anything unknown.
          */
        for (auto option = index.MemberBegin(); option != index.MemberEnd(); ++option)
        {
            String option_name = option->name.GetString();
            if (option_name != "key" && option_name != "name" && option_name != "v")
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "The index option '{}' of the 'createIndexes' command is not supported",
                    option_name);
        }

        auto key_it = index.FindMember("key");
        if (key_it == index.MemberEnd() || !key_it->value.IsObject())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "An index of the 'createIndexes' command has no 'key'");

        if (key_it->value.MemberCount() == 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The 'key' of an index of the 'createIndexes' command is empty");

        if (key_it->value.MemberCount() > 1)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Compound indexes are not supported, create one index per field");

        for (auto column = key_it->value.MemberBegin(); column != key_it->value.MemberEnd(); ++column)
        {
            if (!column->value.IsInt64() || (column->value.GetInt64() != 1 && column->value.GetInt64() != -1))
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "The index on '{}' is not supported: the value of a 'key' field must be 1 or -1",
                    column->name.GetString());

            String column_name = column->name.GetString();

            /** In Mongo an index may be created on a collection that does not exist yet, which
              * creates it, and on a field no document has - a collection has no schema to
              * contradict. Here an index is a data skipping index over a column, so both of those
              * have nothing to index: `db.createCollection("users")` followed by
              * `db.users.createIndex({email: 1})` would otherwise fall through to the
              * `UNKNOWN_TABLE` or `UNKNOWN_IDENTIFIER` of the `ALTER` underneath, which says
              * nothing about what a Mongo client can do instead - insert a document that has the
              * field first.
              */
            auto missing_collection_error = [&]
            {
                return Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Can not create an index on the collection '{}.{}', which does not exist: an index is created on the columns of an "
                    "existing collection, so insert a document first",
                    collection.database,
                    collection.collection);
            };

            auto missing_field_error = [&]
            {
                return Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Can not create an index on the field '{}', which is not a column of the collection '{}.{}': insert a document that "
                    "has the field first",
                    column_name,
                    collection.database,
                    collection.collection);
            };

            if (!objectExists(executor, "TABLE", collection.getQualifiedName()))
                throw missing_collection_error();

            if (!fieldIsAColumn(collection, column_name, executor))
                throw missing_field_error();

            auto sql_query = fmt::format(
                "ALTER TABLE {} ADD INDEX IF NOT EXISTS {} ({}) TYPE bloom_filter(0.02) GRANULARITY 8",
                collection.getQualifiedName(),
                backQuoteIfNeed(column_name),
                backQuoteIfNeed(column_name));

            /// Another session may drop the collection, or the column, between the probes above
            /// and the `ALTER`. The probes are repeated on such an error, so that the command
            /// answers what the probes would have, rather than leak the `UNKNOWN_TABLE` or
            /// `UNKNOWN_IDENTIFIER` of the `ALTER`.
            try
            {
                executor->execute(sql_query);
            }
            catch (const Exception & e)
            {
                if (failedOnMissingCollection(e, executor, collection))
                    throw missing_collection_error();
                if (e.code() == ErrorCodes::UNKNOWN_IDENTIFIER && !fieldIsAColumn(collection, column_name, executor))
                    throw missing_field_error();
                throw;
            }
        }
    }

    bson_t * bson_doc = bson_new();
    BSON_APPEND_DOUBLE(bson_doc, "ok", 1.0);

    std::vector<Document> result;
    result.push_back(Document(bson_doc));
    return result;
}

void registerIndexHandler(HandlerRegitstry * registry)
{
    auto handler = std::make_shared<IndexHandler>();
    for (const auto & identifier : handler->getIdentifiers())
        registry->addHandler(identifier, handler);
}

}
