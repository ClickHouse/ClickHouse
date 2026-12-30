#include <Storages/TimeSeries/TimeSeriesDefaultIDCalculator.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/HashTable/Hash.h>
#include <Common/SipHash.h>
#include <Common/SipHashStrings.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <Parsers/IAST.h>
#include <Storages/TimeSeries/TimeSeriesID.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>

#include <algorithm>
#include <bit>


namespace DB
{

namespace
{
    /// A chunk ends after `max_chunk_series` time series, or after the time series that takes it past `max_chunk_bytes`.
    constexpr size_t max_chunk_series = 256;
    constexpr size_t max_chunk_bytes = 64 * 1024;

    /// The type of the hash of all the tags: the type of an identifier or of its second component.
    const DataTypePtr & getTagsHashType(const DataTypePtr & id_type)
    {
        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(id_type.get()))
            return tuple_type->getElement(1);
        return id_type;
    }

    bool is128BitHashType(const IDataType & type)
    {
        if (const auto * fixed_string_type = typeid_cast<const DataTypeFixedString *>(&type))
            return fixed_string_type->getN() == sizeof(UInt128);
        WhichDataType which(type);
        return which.isUUID() || which.isUInt128();
    }
}


bool TimeSeriesDefaultIDCalculator::isSupported(
    const DataTypePtr & id_type, const IAST & id_generator, const IDataType & metric_name_type, const DataTypeMap & tags_type)
{
    /// On big-endian `reinterpretAsUUID` reverses the bytes of the hash.
    if constexpr (std::endian::native != std::endian::little)
        return false;

    auto default_expression = TimeSeriesID::tryGetDefaultExpression(id_type);
    if (!default_expression || default_expression->formatWithSecretsOneLine() != id_generator.formatWithSecretsOneLine())
        return false;

    const auto * tuple_type = typeid_cast<const DataTypeTuple *>(id_type.get());
    if (tuple_type && !isUInt64(tuple_type->getElement(0)))
        return false;

    return is128BitHashType(removeLowCardinality(*getTagsHashType(id_type)))
        && isString(removeLowCardinality(metric_name_type))
        && isString(removeLowCardinality(*tags_type.getKeyType()))
        && isString(removeLowCardinality(*tags_type.getValueType()));
}


void TimeSeriesDefaultIDCalculator::Strings::add(std::string_view str)
{
    chars.insert(str.data(), str.data() + str.size());
    offsets.push_back(chars.size());
}

std::string_view TimeSeriesDefaultIDCalculator::Strings::get(size_t i) const
{
    const UInt64 begin = offsets[static_cast<ssize_t>(i) - 1];
    return {reinterpret_cast<const char *>(chars.data()) + begin, offsets[i] - begin};
}

void TimeSeriesDefaultIDCalculator::Strings::hash(PaddedPODArray<UInt128> & result) const
{
    result.resize(offsets.size());
    sipHash128PaddedStrings(reinterpret_cast<const char *>(chars.data()), offsets.data(), offsets.size(), result.data());
}

void TimeSeriesDefaultIDCalculator::Strings::clear()
{
    chars.clear();
    offsets.clear();
}


TimeSeriesDefaultIDCalculator::TimeSeriesDefaultIDCalculator(DataTypePtr id_type_)
    : id_type(std::move(id_type_))
    , tags_hashes(removeLowCardinality(getTagsHashType(id_type))->createColumn())
{
    if (typeid_cast<const DataTypeTuple *>(id_type.get()))
        metric_name_hashes = ColumnUInt64::create();
}


void TimeSeriesDefaultIDCalculator::add(std::span<const std::pair<std::string_view, std::string_view>> sorted_tags)
{
    const size_t num_series = tags_offsets.size();
    const size_t begin = name_indexes.size();
    const size_t previous_begin = num_series ? tags_offsets[static_cast<ssize_t>(num_series) - 2] : 0;

    for (size_t i = 0; i < sorted_tags.size(); ++i)
    {
        const auto & [name, value] = sorted_tags[i];
        const size_t previous = previous_begin + i;
        UInt32 name_index = static_cast<UInt32>(names.offsets.size());
        if (previous < begin && names.get(name_indexes[previous]) == name)
            name_index = name_indexes[previous];
        else
            names.add(name);
        name_indexes.push_back(name_index);
        values.add(value);
    }
    tags_offsets.push_back(name_indexes.size());

    if (metric_name_hashes)
    {
        const auto it = std::ranges::find(
            sorted_tags, std::string_view{TimeSeriesTagNames::MetricName}, &std::pair<std::string_view, std::string_view>::first);
        chassert(it != sorted_tags.end());
        const std::string_view metric_name = it->second;
        assert_cast<ColumnUInt64 &>(*metric_name_hashes).insertValue(sipHash64(metric_name.data(), metric_name.size()));
    }

    if (tags_offsets.size() >= max_chunk_series || values.chars.size() > max_chunk_bytes)
        flush();
}


void TimeSeriesDefaultIDCalculator::flush()
{
    const size_t num_series = tags_offsets.size();
    const size_t num_tags = name_indexes.size();

    names.hash(name_hashes);
    values.hash(value_hashes);
    tag_hashes.resize(num_tags);
    for (size_t i = 0; i < num_tags; ++i)
        tag_hashes[i] = name_hashes[name_indexes[i]];
    sipHash128Combine(tag_hashes.data(), value_hashes.data(), num_tags);

    /// `sipHash128` starts the hash of an array or a map with this hash of its size, see `IntHash32Impl` in FunctionsHashing.h.
    hashes.resize(num_series);
    for (size_t i = 0; i < num_series; ++i)
        hashes[i] = intHash32<0x75D9543DE018BF45ULL>(tags_offsets[i] - tags_offsets[static_cast<ssize_t>(i) - 1]);
    sipHash128CombineArrays(hashes.data(), tag_hashes.data(), tags_offsets.data(), num_series);

    for (const auto & hash : hashes)
        tags_hashes->insertData(reinterpret_cast<const char *>(&hash), sizeof(hash));

    names.clear();
    values.clear();
    name_indexes.clear();
    tags_offsets.clear();
}


ColumnPtr TimeSeriesDefaultIDCalculator::finish()
{
    flush();

    ColumnPtr result = std::move(tags_hashes);
    const auto & tags_hash_type = getTagsHashType(id_type);
    if (tags_hash_type->lowCardinality())
    {
        auto low_cardinality_column = tags_hash_type->createColumn();
        assert_cast<ColumnLowCardinality &>(*low_cardinality_column).insertRangeFromFullColumn(*result, 0, result->size());
        result = std::move(low_cardinality_column);
    }

    if (metric_name_hashes)
        result = ColumnTuple::create(Columns{std::move(metric_name_hashes), result});
    return result;
}

}
