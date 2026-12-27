#pragma once

#include <DataTypes/Serializations/SimpleTextSerialization.h>
#include <Columns/ColumnMap.h>

#include <absl/functional/function_ref.h>

namespace DB
{

class SerializationMapSize;
class SerializationMapKeysOrValues;
class SerializationMapKeyValue;

class SerializationMap final : public SimpleTextSerialization
{
private:
    SerializationPtr key_serialization;
    SerializationPtr value_serialization;
    /// Used only for the defaults of null keys and values. Not part of the pool key: the key of the nested serialization
    /// already determines the defaults of these types.
    DataTypePtr key_type;
    DataTypePtr value_type;

    /// 'nested' is an Array(Tuple(key_type, value_type))
    SerializationPtr nested_serialization;
    MergeTreeMapSerializationVersion serialization_version;

    /// Like `key_type`, determined by the nested serialization, so not part of the pool key.
    const bool json_key_is_text;

    /// Version of the on-disk format for the Map buckets info stream.
    /// This stream stores the number of buckets and optional per-column
    /// statistics (average map size, row count) used to choose the bucket count.
    enum class BucketsInfoSerializationVersion
    {
        V1 = 0,
    };

    SerializationMap(
        const SerializationPtr & key_serialization_,
        const SerializationPtr & value_serialization_,
        const DataTypePtr & key_type_,
        const DataTypePtr & value_type_,
        const SerializationPtr & nested_serialization_,
        MergeTreeMapSerializationVersion serialization_version_);

public:
    static UInt128 getHash(const SerializationPtr & nested_, MergeTreeMapSerializationVersion serialization_version_);
    static SerializationPtr create(
        const SerializationPtr & key_serialization_,
        const SerializationPtr & value_serialization_,
        const DataTypePtr & key_type_,
        const DataTypePtr & value_type_,
        const SerializationPtr & nested_serialization_,
        MergeTreeMapSerializationVersion serialization_version_);

    bool supportsPooling() const override { return nested_serialization->supportsPooling(); }

    /// Whether a resolved subcolumn is really the `.keys` / `.values` array, which its name alone
    /// cannot tell. A `Map` exposes them through its nested `Array(Tuple(keys, values))`, so the last
    /// path element alone is not enough either.
    static bool isKeysSubcolumn(const SubstreamPath & path);
    static bool isValuesSubcolumn(const SubstreamPath & path);

    /// Whether a resolved subcolumn is really the value stored under one key (`m.key_<key>`).
    static bool isKeyValueSubcolumn(const SubstreamPath & path);

    /// Whether a resolved subcolumn is really the presence flag of one key (`m.exists_<key>`).
    static bool isKeyExistsSubcolumn(const SubstreamPath & path);
    /// Fast O(1) prefix screen for `exists_<key>` subcolumn names (avoids expensive `IDataType::equals`
    /// or `part_columns` lookups on unrelated subcolumns such as `JSON` typed paths).
    static bool mayBeKeyExistsSubcolumnName(std::string_view subcolumn_name);
    /// Returns true if `subcolumn_name` resolves to a `Map` `exists_<key>` subcolumn in `requested_type`
    /// and `actual_type` differs from `requested_type` (e.g. pending `ALTER MODIFY COLUMN` changing key type).
    static bool hasMismatchedTypeForKeyExistsSubcolumn(
        const IDataType & actual_type, const IDataType & requested_type, std::string_view subcolumn_name);

    void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings & settings) const override;
    void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const override;
    void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const override;
    void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;
    bool tryDeserializeText(IColumn & column, ReadBuffer & istr, const FormatSettings &, bool whole) const override;
    void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t indent) const override;
    void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;
    void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const override;
    void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const override;

    void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    static void readMapSafe(DB::IColumn & column, absl::FunctionRef<void()> read_func);

    SerializationPtr getNestedSerialization() const { return nested_serialization; }
    SerializationPtr getKeySerialization() const { return key_serialization; }
    SerializationPtr getValueSerialization() const { return value_serialization; }
    MergeTreeMapSerializationVersion getMapSerializationVersion() const { return serialization_version; }
    static size_t getBucketForKey(const ColumnPtr & key_column, size_t row, size_t buckets);
    static size_t calculateNumberOfBuckets(const ColumnMap::StatisticsPtr & statistics, size_t max_buckets, MergeTreeMapBucketsStrategy strategy, double coefficient, size_t min_avg_size = 0);

private:
    friend SerializationMapSize;
    friend SerializationMapKeysOrValues;
    friend SerializationMapKeyValue;

    /// State read from the buckets info stream during deserialization prefix.
    /// Contains the bucket count and optional statistics that were written
    /// when the data part was created.
    struct DeserializeBinaryBulkStateBucketsInfo : public DeserializeBinaryBulkState
    {
        /// Number of buckets the Map column was split into during serialization.
        UInt64 buckets;
        /// Per-column statistics (average map size, element count) read from the stream;
        ColumnMap::StatisticsPtr statistics;

        explicit DeserializeBinaryBulkStateBucketsInfo(UInt64 buckets_, const ColumnMap::StatisticsPtr & statistics_)
            : buckets(buckets_), statistics(statistics_)
        {
        }

        DeserializeBinaryBulkStatePtr cloneImpl(ISerialization::DeserializeBinaryBulkStateCloneContext &) const override
        {
            return std::make_shared<DeserializeBinaryBulkStateBucketsInfo>(*this);
        }
    };

    static DeserializeBinaryBulkStatePtr deserializeBucketsInfoStatePrefix(DeserializeBinaryBulkSettings & settings, SubstreamsDeserializeStatesCache * cache);
    static void checkBucketsHaveSameNumberOfRows(const VectorWithMemoryTracking<ColumnPtr> & buckets);

    template <typename KeyWriter, typename ValueWriter>
    void serializeTextImpl(const IColumn & column, size_t row_num, WriteBuffer & ostr, KeyWriter && key_writer, ValueWriter && value_writer) const;

    template <typename ReturnType = void, typename KeyReader, typename ValueReader>
    ReturnType deserializeTextImpl(IColumn & column, ReadBuffer & istr, KeyReader && key_reader, ValueReader && value_reader) const;

    template <typename ReturnType>
    ReturnType deserializeTextJSONImpl(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;

    VectorWithMemoryTracking<ColumnPtr> splitMapToBuckets(const IColumn & map_column, size_t start, size_t end, size_t buckets, IColumn & bucket_index_column) const;
    void collectMapFromBuckets(const VectorWithMemoryTracking<ColumnPtr> & map_buckets, IColumn & map_column) const;
    void collectMapFromBucketsWithOrder(
        const VectorWithMemoryTracking<ColumnPtr> & map_buckets,
        const IColumn & bucket_index_column,
        IColumn & map_column) const;
};

}
