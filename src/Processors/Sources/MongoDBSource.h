#pragma once

#include "config.h"

#if USE_MONGODB
#include <Common/JSONBuilder.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/MongoDB/BSON.h>
#include <Core/MongoDB/Client.h>
#include <Core/MongoDB/URI.h>
#include <Formats/FormatSettings.h>
#include <Processors/ISource.h>

namespace DB
{

class RemoteHostFilter;

/// Reads the documents of a MongoDB collection that match a query, and converts them to blocks.
/// The connection is made and the query is sent when the first block is requested.
class MongoDBSource final : public ISource
{
public:
    /// The remote host filter, if given, must outlive the source.
    MongoDBSource(
        std::shared_ptr<const MongoDB::URI> uri_,
        const String & collection_name_,
        BSON::Document query_,
        MongoDB::FindOptions options_,
        SharedHeader sample_block_,
        UInt64 max_block_size_,
        const RemoteHostFilter * remote_host_filter = nullptr,
        FormatSettings format_settings_ = {});

    ~MongoDBSource() override;

    String getName() const override { return "MongoDB"; }

private:
    static void insertDefaultValue(IColumn & column, const IColumn & sample_column);
    /// Converts a value to the type and appends it to the column. The name of the column is for the messages of exceptions.
    void insertValue(IColumn & column, const DataTypePtr & type, const String & name, const BSON::Element & value);
    void insertArray(IColumn & column, const DataTypePtr & type, const String & name, const BSON::Element & value);
    void insertTuple(IColumn & column, const DataTypePtr & type, const String & name, const BSON::Element & value);
    void insertMap(IColumn & column, const DataTypePtr & type, const String & name, const BSON::Element & value);
    /// Parses the text as a whole value of the type.
    void insertText(IColumn & column, const DataTypePtr & type, std::string_view text);

    Chunk generate() override;

    const String database;
    const String collection_name;
    const BSON::Document query;
    const MongoDB::FindOptions options;

    /// The cursor refers to the client, so it is declared after it and is destroyed before it.
    MongoDB::Client client;
    std::unique_ptr<MongoDB::Cursor> cursor;

    Block sample_block;
    /// The positions of the columns by the names of the fields of a document.
    UnorderedMapWithMemoryTracking<std::string_view, size_t> column_positions;
    /// Whether a column has got a value from the current document.
    VectorWithMemoryTracking<UInt8> filled;
    /// Default serializations of the types that are parsed from text: a `JSON` type builds a new one on every call.
    UnorderedMapWithMemoryTracking<DataTypePtr, SerializationPtr> serializations;
    const UInt64 max_block_size;
    bool all_read = false;

    const DB::FormatSettings db_json_format_settings;
    const JSONBuilder::FormatSettings json_format_settings;
    /// For the types that are parsed from text.
    FormatSettings format_settings;
};

}
#endif
