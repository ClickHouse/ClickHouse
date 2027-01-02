#include <Processors/Formats/Impl/ArrowIPC/RecordBatchDecoder.h>

#if USE_ARROW

#include <Processors/Formats/Impl/ArrowIPC/BufferCompression.h>
#include <IO/NetUtils.h>
#include <IO/ReadBufferFromMemory.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnNothing.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeIPv4andIPv6.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NestedUtils.h>
#include <Core/Block.h>
#include <Interpreters/castColumn.h>
#include <Common/assert_cast.h>
#include <Common/FloatUtils.h>
#include <Common/StringUtils.h>
#include <Common/DateLUTImpl.h>
#include <Common/transformEndianness.h>
#include <Functions/DateTimeTransforms.h>
#include <Core/UUID.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>
#include <boost/algorithm/string/case_conv.hpp>

#include <algorithm>
#include <charconv>
#include <limits>

namespace DB
{
namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TYPE_MISMATCH;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
}
}

namespace DB::ArrowIPC
{

/// The type of a binary leaf that was converted to the raw-byte type its hint requests, or null when `column`
/// is not such a leaf. `reinterpretStringLeaf` converts a variable binary leaf to `IPv6` or a big integer, and
/// the rewrite of dictionary values (`reinterpretRawByteColumns` in `ArrowIPCBlockInputFormat`) also converts
/// a `fixed_size_binary` one, to any of these types or to `UUID`.
static DataTypePtr rawByteLeafType(const IColumn & column)
{
    switch (column.getDataType())
    {
        case TypeIndex::UUID: return make_intrusive<DataTypeUUID>();
        case TypeIndex::IPv6: return make_intrusive<DataTypeIPv6>();
        case TypeIndex::Int128: return make_intrusive<DataTypeInt128>();
        case TypeIndex::UInt128: return make_intrusive<DataTypeUInt128>();
        case TypeIndex::Int256: return make_intrusive<DataTypeInt256>();
        case TypeIndex::UInt256: return make_intrusive<DataTypeUInt256>();
        case TypeIndex::Int512: return make_intrusive<DataTypeInt512>();
        case TypeIndex::UInt512: return make_intrusive<DataTypeUInt512>();
        default: return nullptr;
    }
}

/// Match the declared type to the decoded column, preserving tuple names. Nullable structs retain their
/// null maps until conversion, including when schema inference produces a plain `Tuple`.
/// A binary leaf declared by the schema as `String` or `FixedString` can be decoded as `IPv6`, `UUID` or a big
/// integer, when its type hint asks for it. The hint can come from a header column other than the one the
/// field is read for: a dotted name such as `t.s` also reaches the child `s` of a field `t` read as `String`.
/// So declare the decoded type of the leaf (including the leaves of dictionary values): each requested column
/// taken from this decoded column (the whole column or any of its subcolumns) must see a type that describes it.
DataTypePtr matchColumnNullability(const DataTypePtr & type, const ColumnPtr & column)
{
    const bool is_nullable = column->isNullable();
    const IColumn & nested_column = is_nullable
        ? assert_cast<const ColumnNullable &>(*column).getNestedColumn() : *column;
    DataTypePtr nested_type = removeNullable(type);

    if (const auto * array_type = typeid_cast<const DataTypeArray *>(nested_type.get()))
    {
        const auto & array_column = assert_cast<const ColumnArray &>(nested_column);
        nested_type = make_intrusive<DataTypeArray>(
            matchColumnNullability(array_type->getNestedType(), array_column.getDataPtr()));
    }
    else if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(nested_type.get()))
    {
        const auto & tuple_column = assert_cast<const ColumnTuple &>(nested_column);
        DataTypes elements(tuple_type->getElements().size());
        for (size_t i = 0; i < elements.size(); ++i)
            elements[i] = matchColumnNullability(tuple_type->getElement(i), tuple_column.getColumnPtr(i));
        nested_type = tuple_type->hasExplicitNames()
            ? make_intrusive<DataTypeTuple>(elements, tuple_type->getElementNames())
            : make_intrusive<DataTypeTuple>(elements);
    }
    else if (const auto * map_type = typeid_cast<const DataTypeMap *>(nested_type.get()))
    {
        const auto & entries = assert_cast<const ColumnMap &>(nested_column).getNestedData();
        nested_type = make_intrusive<DataTypeMap>(
            matchColumnNullability(map_type->getKeyType(), entries.getColumnPtr(0)),
            matchColumnNullability(map_type->getValueType(), entries.getColumnPtr(1)));
    }
    else if (const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(nested_type.get()))
    {
        /// A dictionary's values are decoded under the hint of the field that references them.
        if (const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(&nested_column))
        {
            const DataTypePtr & dictionary_type = low_cardinality_type->getDictionaryType();
            if (isStringOrFixedString(removeNullable(dictionary_type)))
                if (DataTypePtr leaf = rawByteLeafType(*low_cardinality_column->getDictionary().getNestedNotNullableColumn()))
                    nested_type = make_intrusive<DataTypeLowCardinality>(dictionary_type->isNullable() ? makeNullable(leaf) : leaf);
        }
    }
    else if (isStringOrFixedString(nested_type))
    {
        if (DataTypePtr raw_type = rawByteLeafType(nested_column))
            nested_type = std::move(raw_type);
        /// Any other column would be read through the serialization of a type that does not describe it.
        else if (nested_column.getDataType() != nested_type->getTypeId())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Arrow IPC leaf declared as {} was decoded into a column of type {}",
                nested_type->getName(), nested_column.getName());
    }

    return is_nullable ? make_intrusive<DataTypeNullable>(nested_type) : nested_type;
}

namespace
{
void declareNullable(ArrowField & copy, const ArrowField & original, const UnorderedSetWithMemoryTracking<const ArrowField *> & fields)
{
    if (fields.contains(&original))
        copy.nullable = true;
    /// Promotion depends on each batch's nulls, and a `Variant` type can't be converted to another one.
    if (original.type.kind == TypeKind::Union)
        return;
    for (size_t i = 0; i < original.type.children.size(); ++i)
        declareNullable(copy.type.children[i], original.type.children[i], fields);
    /// The map entries and keys stay non-nullable, as `parseSchema` requires, so their nulls are rejected.
    if (original.type.kind == TypeKind::Map)
    {
        ArrowField & entries = copy.type.children.at(0);
        entries.nullable = false;
        entries.type.children.at(0).nullable = false;
    }
}

/// Expand an Arrow LSB-first bitmap into one byte per row (0 or 1). With `invert` each output byte is
/// flipped, turning the validity bitmap (1 = valid) into a ClickHouse null map (1 = null). Unpacks 8 bits
/// at a time via SWAR (the same trick as the Parquet decoder), scalar for the trailing < 8 bits.
void expandBitmapToBytes(const uint8_t * bits, size_t rows, UInt8 * out, bool invert)
{
    const UInt64 flip = invert ? 0x0101010101010101ULL : 0;
    size_t i = 0;
    for (; i + 8 <= rows; i += 8)
    {
        UInt64 x = UInt64(bits[i / 8]);
        x = (x | (x << 28)) & 0x0000000f0000000ful;
        x = (x | (x << 14)) & 0x0003000300030003ul;
        x = (x | (x <<  7)) & 0x0101010101010101ul;
        x ^= flip;
        /// `x` holds row i+0 in its least significant byte; store little-endian so that byte lands at out[i]
        /// on both little- and big-endian hosts.
        x = DB::toLittleEndian(x);
        memcpy(out + i, &x, 8);
    }
    for (; i < rows; ++i)
    {
        const UInt8 bit = (bits[i >> 3] >> (i & 7)) & 1;
        out[i] = invert ? (bit ^ 1) : bit;
    }
}

}

static String childPath(const String & path, const String & child_name)
{
    return path.empty() ? child_name : path + "." + child_name;
}

DataTypePtr stripHint(const DataTypePtr & type)
{
    if (!type)
        return nullptr;
    return removeSimpleAggregateFunction(removeLowCardinalityAndNullable(type));
}

DataTypePtr arrayElementHint(const DataTypePtr & hint)
{
    const DataTypePtr stripped = stripHint(hint);
    if (const auto * array = typeid_cast<const DataTypeArray *>(stripped.get()))
        return array->getNestedType();
    return nullptr;
}

DataTypes tupleElementHints(const DataTypePtr & hint, const Strings & field_names, bool by_position, bool case_insensitive)
{
    DataTypes hints(field_names.size());
    /// Keep the stripped type alive: `stripHint` may return a new type that `hint` does not own.
    const DataTypePtr stripped = stripHint(hint);
    const auto * tuple = typeid_cast<const DataTypeTuple *>(stripped.get());
    if (!tuple)
        return hints;
    const auto & elements = tuple->getElements();
    if (by_position || !tuple->hasExplicitNames())
    {
        for (size_t i = 0; i < hints.size() && i < elements.size(); ++i)
            hints[i] = elements[i];
        return hints;
    }
    const auto fields = DataTypeTuple::matchElementsByName(field_names, tuple->getElementNames(), case_insensitive);
    for (size_t i = 0; i < fields.size(); ++i)
        if (fields[i])
            hints[*fields[i]] = elements[i];
    return hints;
}

DataTypePtr mapEntriesHint(const DataTypePtr & hint)
{
    const DataTypePtr stripped = stripHint(hint);
    if (const auto * map = typeid_cast<const DataTypeMap *>(stripped.get()))
        return make_intrusive<DataTypeTuple>(DataTypes{map->getKeyType(), map->getValueType()});
    return nullptr;
}

size_t rawByteWidth(const WhichDataType & which)
{
    if (which.isIPv6() || which.isInt128() || which.isUInt128())
        return 16;
    if (which.isInt256() || which.isUInt256())
        return 32;
    if (which.isInt512() || which.isUInt512())
        return 64;
    return 0;
}

namespace
{

/// The IPv6 / big-integer type a hint requests for a variable binary leaf, or null when it requests
/// none of those. The conversion runs right after the leaf decodes (see the Utf8/Binary and view
/// branches of `decodeInner`), where the invisible-rows mask still exists — hidden bytes under a
/// dropped struct null map or in a masked list range must not force the column into the text-parsed
/// String fallback. The post-decode raw-byte rewrite in `ArrowIPCBlockInputFormat` then only
/// reconciles the declared type.
DataTypePtr rawByteTargetType(const DataTypePtr & hint)
{
    if (!hint)
        return nullptr;
    DataTypePtr stripped = stripHint(hint);
    if (rawByteWidth(WhichDataType(stripped)) != 0)
        return stripped;
    return nullptr;
}

/// Whether the requested column `name` is a subcolumn below the field at the dotted `path`. The paths of
/// map entries already use the names of the exposed subcolumns `keys` / `values` (see `structFieldPath`).
bool isRequestedBelow(std::string_view path, std::string_view name)
{
    return name.size() > path.size() + 1 && name.starts_with(path) && name[path.size()] == '.';
}

/// Whether the requested column `name` is a dynamic subcolumn `key_<serialized key>` of the map at the dotted
/// `map_path` (or a subcolumn of one, e.g. `t.key_1.s`): it is extracted from the keys and the values of the map.
/// The serialized key can be empty: `t.key_` looks up the empty string in a map with `String` keys.
bool isMapKeyLookup(std::string_view map_path, std::string_view name)
{
    constexpr std::string_view key_lookup = ".key_";
    return name.size() >= map_path.size() + key_lookup.size() && name.starts_with(map_path)
        && name.substr(map_path.size()).starts_with(key_lookup);
}

/// Whether the field at the dotted `path` is decoded for more than one requested column: its own name, those
/// of the enclosing fields (`t` and `t.s` for the field `t.s`), and the dynamic key lookups of an enclosing map
/// (`t` and `t.key_1` for the field `t.values`). A name requested several times with different types
/// (`RequestedType::shared`) counts as several requests.
bool isDecodedForSeveralRequests(const String & path, const RequestedTypes * types)
{
    if (!types || path.empty())
        return false;
    size_t requests = 0;
    auto count = [&](const String & name)
    {
        if (auto it = types->find(name); it != types->end())
            requests += it->second.shared ? 2 : 1;
    };
    count(path);
    for (size_t pos = path.find('.'); pos != String::npos && requests < 2; pos = path.find('.', pos + 1))
    {
        const String prefix = path.substr(0, pos);
        count(prefix);
        /// The paths of map entries use the names `keys` / `values` (see `structFieldPath`).
        const std::string_view component = std::string_view(path).substr(pos + 1, path.find('.', pos + 1) - pos - 1);
        if (component == "keys" || component == "values")
            for (const auto & [name, requested] : *types)
                if (isMapKeyLookup(prefix, name))
                    ++requests;
    }
    return requests >= 2;
}

/// Whether `type` has a leaf whose raw bytes are reinterpreted, either while decoding (`rawByteTargetType`:
/// `IPv6` or a big integer) or by the post-decode rewrite (`reinterpretRawByteColumns`, which also covers
/// `UUID`, and is applied to the shared values of a dictionary when it is registered).
bool hasRawByteLeaf(const DataTypePtr & type)
{
    const DataTypePtr stripped = stripHint(type);
    const WhichDataType which(stripped);
    if (which.isUUID() || rawByteWidth(which) != 0)
        return true;
    if (const auto * array = typeid_cast<const DataTypeArray *>(stripped.get()))
        return hasRawByteLeaf(array->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(stripped.get()))
        return std::ranges::any_of(tuple->getElements(), hasRawByteLeaf);
    if (const auto * map = typeid_cast<const DataTypeMap *>(stripped.get()))
        return hasRawByteLeaf(map->getKeyType()) || hasRawByteLeaf(map->getValueType());
    return false;
}

/// A name requested several times with different types (see `isDecodedForSeveralRequests`) counts as asking
/// for a raw-byte conversion: its columns can read the same bytes differently.
bool asksForRawBytes(const RequestedType & requested)
{
    return requested.shared || hasRawByteLeaf(requested.type);
}

/// Whether the field at the dotted `path` carries a requested subcolumn below it together with a requested
/// column that encloses that subcolumn (e.g. `t` and `t.s` for the struct `t`, or `t.u` and `t.u.s` for the
/// struct `t`, where `t` itself is not requested, or `t.values.s` and the key lookup `t.key_1` for the values
/// of the map `t`), or a subcolumn below it requested several times with
/// different types (`t.s String` and `T.S IPv6`), and one of these columns asks for a raw-byte conversion.
/// Each such column is taken from the one decoded column, whose leaves then keep their bytes (see
/// `RecordBatchDecoder::rawByteTarget`) and are converted after decoding.
bool carriesNestedRequests(const String & path, const RequestedTypes * types)
{
    if (!types || path.empty())
        return false;
    for (const auto & [name, requested] : *types)
    {
        if (!isRequestedBelow(path, name))
            continue;
        /// A name requested several times with different types (`t.s String` and `T.S IPv6`) is taken by
        /// several columns from the one decoded field, as a subcolumn and its enclosing column are.
        bool enclosed = requested.shared;
        bool converts = asksForRawBytes(requested);
        for (size_t pos = name.find('.'); pos != String::npos; pos = name.find('.', pos + 1))
        {
            const String prefix = name.substr(0, pos);
            if (auto it = types->find(prefix); it != types->end())
            {
                enclosed = true;
                converts = converts || asksForRawBytes(it->second);
            }
            /// A dynamic key lookup of an enclosing map (`t.key_1` for `t.values.s`) is taken from the entries
            /// of the map too (see `isDecodedForSeveralRequests`).
            const std::string_view component = std::string_view(name).substr(pos + 1, name.find('.', pos + 1) - pos - 1);
            if (component == "keys" || component == "values")
            {
                for (const auto & [other_name, other] : *types)
                {
                    if (isMapKeyLookup(prefix, other_name))
                    {
                        enclosed = true;
                        converts = converts || asksForRawBytes(other);
                    }
                }
            }
        }
        if (enclosed && converts)
            return true;
    }
    return false;
}

/// Whether the field at the dotted `path` is decoded for several requested columns (see
/// `isDecodedForSeveralRequests`), and one of the columns taken from it asks for a raw-byte conversion: the
/// field's own name, an enclosing field, a dynamic key lookup of an enclosing map, or a subcolumn below it.
/// Its leaves then keep their bytes and are converted after decoding, which needs the rows hidden by the
/// nulls of the field (see `RecordBatchDecoder::wrapsInNullable`).
bool isSharedWithRawByteRequest(const String & path, const RequestedTypes * types)
{
    if (!isDecodedForSeveralRequests(path, types))
        return false;
    for (const auto & [name, requested] : *types)
    {
        if (!asksForRawBytes(requested))
            continue;
        if (name == path || isRequestedBelow(path, name) || isRequestedBelow(name, path))
            return true;
        for (size_t pos = path.find('.'); pos != String::npos; pos = path.find('.', pos + 1))
            if (isMapKeyLookup(std::string_view(path).substr(0, pos), name))
                return true;
    }
    return false;
}

/// How much decoding a field depends on a requested type, to choose the type kept for a field that
/// several header columns with different types read (see `RequestedType::shared`), where
/// `mergeDecodingRequirements` cannot merge the types. A `Tuple` keeps the null map of a struct and the hints
/// of its fields, another composite the hints of its elements, a date or time type and a number decide how a
/// `date32` is read, and `Nullable` keeps the null map of a struct. The remaining types (`String`, `IPv6`) only
/// ask for raw-byte conversions, which are deferred for a shared field anyway.
int decodingRequirementRank(const DataTypePtr & type)
{
    const DataTypePtr stripped = stripHint(type);
    int rank = 0;
    if (isTuple(stripped))
        rank = 4;
    else if (isArray(stripped) || isMap(stripped))
        rank = 3;
    else if (isDateOrDate32(stripped) || isDateTimeOrDateTime64(stripped))
        rank = 2;
    else if (isNumber(stripped) || isDecimal(stripped))
        rank = 1;
    return rank * 2 + (type->isNullable() || type->isLowCardinalityNullable() ? 1 : 0);
}

/// The type kept for a field requested with the types `kept` and `other` (see `RecordBatchDecoder::bindRequestedTypes`). The
/// requirements of both are retained recursively: the elements of two named tuples are merged by name (the
/// elements only one of them has are kept as well), those of two unnamed tuples of the same size by position,
/// and the elements of two arrays and the keys and values of two maps likewise. So `Tuple(d String)` and
/// `Tuple(d Int32)` keep `Tuple(d Int32)`, which reads a `date32` as the day number. Elsewhere, the type that
/// decoding depends on more is kept (see `decodingRequirementRank`).
DataTypePtr mergeDecodingRequirements(const DataTypePtr & kept, const DataTypePtr & other, bool case_insensitive)
{
    if (kept->equals(*other))
        return kept;

    const DataTypePtr kept_stripped = stripHint(kept);
    const DataTypePtr other_stripped = stripHint(other);
    DataTypePtr merged;
    if (const auto * kept_array = typeid_cast<const DataTypeArray *>(kept_stripped.get()))
    {
        if (const auto * other_array = typeid_cast<const DataTypeArray *>(other_stripped.get()))
            merged = make_intrusive<DataTypeArray>(
                mergeDecodingRequirements(kept_array->getNestedType(), other_array->getNestedType(), case_insensitive));
    }
    else if (const auto * kept_map = typeid_cast<const DataTypeMap *>(kept_stripped.get()))
    {
        if (const auto * other_map = typeid_cast<const DataTypeMap *>(other_stripped.get()))
            merged = make_intrusive<DataTypeMap>(
                mergeDecodingRequirements(kept_map->getKeyType(), other_map->getKeyType(), case_insensitive),
                mergeDecodingRequirements(kept_map->getValueType(), other_map->getValueType(), case_insensitive));
    }
    else if (const auto * kept_tuple = typeid_cast<const DataTypeTuple *>(kept_stripped.get()))
    {
        const auto * other_tuple = typeid_cast<const DataTypeTuple *>(other_stripped.get());
        if (other_tuple && kept_tuple->hasExplicitNames() && other_tuple->hasExplicitNames())
        {
            DataTypes elements = kept_tuple->getElements();
            Strings names = kept_tuple->getElementNames();
            for (size_t i = 0; i < other_tuple->getElements().size(); ++i)
            {
                const auto & other_element = other_tuple->getElement(i);
                const auto & other_name = other_tuple->getElementNames()[i];
                if (const auto position = kept_tuple->tryGetPositionByName(other_name, case_insensitive))
                {
                    elements[*position] = mergeDecodingRequirements(elements[*position], other_element, case_insensitive);
                }
                else
                {
                    elements.push_back(other_element);
                    names.push_back(other_name);
                }
            }
            merged = make_intrusive<DataTypeTuple>(std::move(elements), std::move(names));
        }
        else if (other_tuple && !kept_tuple->hasExplicitNames() && !other_tuple->hasExplicitNames()
            && kept_tuple->getElements().size() == other_tuple->getElements().size())
        {
            DataTypes elements(kept_tuple->getElements().size());
            for (size_t i = 0; i < elements.size(); ++i)
                elements[i] = mergeDecodingRequirements(kept_tuple->getElement(i), other_tuple->getElement(i), case_insensitive);
            merged = make_intrusive<DataTypeTuple>(std::move(elements));
        }
        /// A `Nullable` tuple keeps the null map of the struct.
        if (merged && (kept->isNullable() || other->isNullable()))
            merged = make_intrusive<DataTypeNullable>(merged);
    }

    if (merged)
        return merged;
    return decodingRequirementRank(other) > decodingRequirementRank(kept) ? other : kept;
}

/// `hint`, a requested type of `field`, with each unnamed `Tuple` of a struct with named fields given the names
/// of the fields it is matched with by position, each named `Tuple` of such a struct given the exact names of
/// the fields it is matched with by name, and each named `Tuple` of a struct with positional fields
/// stripped of its names, recursively. The decoder matches the elements of a `Tuple` with the fields of a struct
/// in the same way (see `RecordBatchDecoder::structFieldHint`), so `mergeDecodingRequirements` can then merge
/// a named and an unnamed `Tuple` element by element.
DataTypePtr nameTuplesAsDecoded(const DataTypePtr & hint, const ArrowField & field, bool case_insensitive)
{
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(hint.get()))
        return make_intrusive<DataTypeNullable>(nameTuplesAsDecoded(nullable->getNestedType(), field, case_insensitive));

    const ArrowType & type = field.type;
    switch (type.kind)
    {
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::FixedSizeList:
        case TypeKind::ListView:
        case TypeKind::LargeListView:
            if (const auto * array = typeid_cast<const DataTypeArray *>(hint.get()))
                return make_intrusive<DataTypeArray>(nameTuplesAsDecoded(array->getNestedType(), type.children.at(0), case_insensitive));
            return hint;
        case TypeKind::Map:
        {
            const auto * map = typeid_cast<const DataTypeMap *>(hint.get());
            const auto & entries = type.children.at(0).type.children;
            if (!map || entries.size() != 2)
                return hint;
            return make_intrusive<DataTypeMap>(
                nameTuplesAsDecoded(map->getKeyType(), entries[0], case_insensitive),
                nameTuplesAsDecoded(map->getValueType(), entries[1], case_insensitive));
        }
        case TypeKind::RunEndEncoded:
            return nameTuplesAsDecoded(hint, type.children.at(1), case_insensitive);
        case TypeKind::Struct:
        {
            const auto * tuple = typeid_cast<const DataTypeTuple *>(hint.get());
            if (!tuple)
                return hint;
            const auto & children = type.children;
            if (type.positional_fields || type.map_entries)
            {
                DataTypes elements = tuple->getElements();
                for (size_t i = 0; i < elements.size() && i < children.size(); ++i)
                    elements[i] = nameTuplesAsDecoded(elements[i], children[i], case_insensitive);
                return make_intrusive<DataTypeTuple>(std::move(elements));
            }
            if (tuple->hasExplicitNames())
            {
                /// Each element takes the exact name of the field the decoder matches it with (an exact name wins
                /// over a case-insensitive one, see `tupleElementHints`). The requests of two distinct fields
                /// `d` and `D` are then merged by the identity of the field, instead of being folded into one.
                /// An ambiguous name is matched with no field here: the decoder reports it.
                Strings field_names;
                field_names.reserve(children.size());
                for (const auto & child : children)
                    field_names.push_back(child.name);
                bool ambiguous = false;
                const auto fields = DataTypeTuple::matchElementsByName(field_names, tuple->getElementNames(), case_insensitive, &ambiguous);
                DataTypes elements = tuple->getElements();
                Strings names = tuple->getElementNames();
                for (size_t i = 0; i < fields.size(); ++i)
                {
                    if (!fields[i])
                        continue;
                    elements[i] = nameTuplesAsDecoded(elements[i], children[*fields[i]], case_insensitive);
                    names[i] = field_names[*fields[i]];
                }
                return make_intrusive<DataTypeTuple>(std::move(elements), std::move(names));
            }
            /// The elements past the fields of the struct are matched with none, and do not affect decoding.
            const size_t size = std::min(tuple->getElements().size(), children.size());
            if (size == 0)
                return hint;
            DataTypes elements;
            Strings names;
            for (size_t i = 0; i < size; ++i)
            {
                elements.push_back(nameTuplesAsDecoded(tuple->getElement(i), children[i], case_insensitive));
                names.push_back(children[i].name);
            }
            return make_intrusive<DataTypeTuple>(std::move(elements), std::move(names));
        }
        default:
            return hint;
    }
}

/// The same for a requested type of a field `list_depth` lists below the top level, which has an `Array` per list
/// (see `resolveHint`).
DataTypePtr nameTuplesBelowListsAsDecoded(const DataTypePtr & type, const ArrowField & field, size_t list_depth, bool case_insensitive)
{
    if (list_depth == 0)
        return nameTuplesAsDecoded(type, field, case_insensitive);
    const auto * array = typeid_cast<const DataTypeArray *>(type.get());
    if (!array)
        return type;
    return make_intrusive<DataTypeArray>(nameTuplesBelowListsAsDecoded(array->getNestedType(), field, list_depth - 1, case_insensitive));
}

String hintName(const DataTypePtr & hint)
{
    return hint ? hint->getName() : String{};
}

}

bool DictionaryUse::operator==(const DictionaryUse & other) const
{
    return position == other.position && hintName(hint) == hintName(other.hint) && keep_raw_bytes == other.keep_raw_bytes;
}

String DictionaryRegistry::useKey(const DictionaryUse & use)
{
    /// A type name can contain any character, so its length delimits it from the path.
    const String hint_name = hintName(use.hint);
    return fmt::format(
        "{}/{}/{}/{}/{}", use.position.list_depth, use.position.below_union, hint_name.size(), hint_name, use.position.path);
}

void DictionaryRegistry::set(Int64 id, const DictionaryUse & use, Values values, bool is_delta)
{
    if (!is_delta)
    {
        Dictionary dictionary;
        dictionary.offsets.push_back(values.column->size());
        dictionary.segments.push_back(std::move(values));
        dictionaries[id][useKey(use)] = std::move(dictionary);
        return;
    }

    auto it = dictionaries.find(id);
    if (it == dictionaries.end())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC delta dictionary batch for unknown dictionary id {}", id);
    auto use_it = it->second.find(useKey(use));
    if (use_it == it->second.end())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Arrow IPC dictionary {} has no base values decoded for the field at {}", id, use.position.path);
    Dictionary & dictionary = use_it->second;
    const IColumn * base_column = dictionary.segments.front().column.get();
    const IColumn * delta_column = values.column.get();
    if (const auto * constant = typeid_cast<const ColumnConst *>(base_column))
        base_column = &constant->getDataColumn();
    if (const auto * constant = typeid_cast<const ColumnConst *>(delta_column))
        delta_column = &constant->getDataColumn();

    /// Requested raw-byte conversions can produce different layouts in separate dictionary batches.
    /// Every batch must share a layout so its referenced values can be gathered into one column.
    if (!base_column->structureEquals(*delta_column))
        throw Exception(
            ErrorCodes::TYPE_MISMATCH,
            "Arrow IPC delta dictionary batch for dictionary {} decodes to {} under the requested type, but the "
            "dictionary's earlier values decoded to {}",
            id, delta_column->getName(), base_column->getName());

    size_t total_rows = 0;
    if (__builtin_add_overflow(dictionary.size(), values.column->size(), &total_rows))
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC dictionary {} length overflows", id);
    Values & last = dictionary.segments.back();
    if (!isColumnConst(*last.column) && !isColumnConst(*values.column))
    {
        const size_t previous_rows = last.column->size();
        const size_t added_rows = values.column->size();
        auto merged = IColumn::mutate(std::move(last.column));
        merged->insertRangeFrom(*values.column, 0, added_rows);
        last.column = std::move(merged);
        if (last.null_map || values.null_map)
        {
            MutableColumnPtr null_map;
            if (last.null_map)
                null_map = IColumn::mutate(std::move(last.null_map));
            else
                null_map = ColumnUInt8::create(previous_rows, UInt8{0});
            if (values.null_map)
                null_map->insertRangeFrom(*values.null_map, 0, added_rows);
            else
                null_map->insertManyDefaults(added_rows);
            last.null_map = std::move(null_map);
        }
        dictionary.offsets.back() = total_rows;
    }
    else
    {
        dictionary.offsets.push_back(total_rows);
        dictionary.segments.push_back(std::move(values));
    }
}

const DictionaryRegistry::Dictionary & DictionaryRegistry::get(Int64 id, const DictionaryUse & use) const
{
    auto it = dictionaries.find(id);
    if (it == dictionaries.end())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch references unknown dictionary id {}", id);
    auto use_it = it->second.find(useKey(use));
    if (use_it == it->second.end())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Arrow IPC dictionary {} has no values decoded for the field at {}", id, use.position.path);
    return use_it->second;
}

namespace
{

/// Big integers are stored as their little-endian bytes in binary fields, whatever the byte order of the file.
void convertBigIntegersFromLittleEndian(IColumn & column)
{
    if constexpr (std::endian::native == std::endian::big)
    {
        auto convert = [&]<typename T>()
        {
            for (auto & value : assert_cast<ColumnVector<T> &>(column).getData())
                transformEndianness<std::endian::native, std::endian::little>(value);
        };
        switch (column.getDataType())
        {
            case TypeIndex::Int128: convert.template operator()<Int128>(); break;
            case TypeIndex::UInt128: convert.template operator()<UInt128>(); break;
            case TypeIndex::Int256: convert.template operator()<Int256>(); break;
            case TypeIndex::UInt256: convert.template operator()<UInt256>(); break;
            case TypeIndex::Int512: convert.template operator()<Int512>(); break;
            case TypeIndex::UInt512: convert.template operator()<UInt512>(); break;
            default: break;
        }
    }
}

}

MutableColumnPtr reinterpretStringLeaf(const ColumnString & str, const std::optional<NullMapView> & null_map, const DataTypePtr & to_no_null)
{
    const size_t width = rawByteWidth(WhichDataType(to_no_null));
    if (width == 0)
        return nullptr;

    const size_t rows = str.size();
    for (size_t i = 0; i < rows; ++i)
    {
        if (null_map && (*null_map)[i])
            continue;
        if (str.getDataAt(i).size() != width)
            return nullptr;
    }

    auto out = to_no_null->createColumn();
    out->reserve(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        if (null_map && (*null_map)[i])
        {
            out->insertDefault();
            continue;
        }
        const auto ref = str.getDataAt(i);
        out->insertData(ref.data(), ref.size());
    }
    convertBigIntegersFromLittleEndian(*out);
    return out;
}

MutableColumnPtr reinterpretFixedStringLeaf(const ColumnFixedString & fixed, const DataTypePtr & to_no_null)
{
    const WhichDataType which(to_no_null);
    const size_t n = fixed.getN();
    const size_t rows = fixed.size();

    auto require = [&](size_t width)
    {
        if (n != width)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow fixed_size_binary of width {} cannot be read as {} (expected {})",
                n, to_no_null->getName(), width);
    };

    if (which.isUUID())
    {
        require(16);
        auto out = ColumnVector<UUID>::create(rows);
        for (size_t i = 0; i < rows; ++i)
        {
            const auto * src = &fixed.getChars()[i * 16];
            UUID & value = out->getData()[i];
            UUIDHelpers::getHighBytes(value) = unalignedLoadBigEndian<UInt64>(src);
            UUIDHelpers::getLowBytes(value) = unalignedLoadBigEndian<UInt64>(src + 8);
        }
        return out;
    }

    const size_t width = ArrowIPC::rawByteWidth(which);
    if (width == 0)
        return nullptr;

    require(width);
    auto out = to_no_null->createColumn();
    auto copy = [&](auto & data) { data.resize(rows); if (rows) memcpy(data.data(), fixed.getChars().data(), rows * width); };
    switch (which.idx)
    {
        case TypeIndex::IPv6: copy(assert_cast<ColumnVector<IPv6> &>(*out).getData()); break;
        case TypeIndex::Int128: copy(assert_cast<ColumnVector<Int128> &>(*out).getData()); break;
        case TypeIndex::UInt128: copy(assert_cast<ColumnVector<UInt128> &>(*out).getData()); break;
        case TypeIndex::Int256: copy(assert_cast<ColumnVector<Int256> &>(*out).getData()); break;
        case TypeIndex::Int512: copy(assert_cast<ColumnVector<Int512> &>(*out).getData()); break;
        case TypeIndex::UInt512: copy(assert_cast<ColumnVector<UInt512> &>(*out).getData()); break;
        default: copy(assert_cast<ColumnVector<UInt256> &>(*out).getData()); break;
    }
    convertBigIntegersFromLittleEndian(*out);
    return out;
}

namespace
{

/// A tag of an older version can spell the type as `getStoredDataType` reads it, also outside the `Nullable` of
/// the column: `SimpleAggregateFunction(f, T)` of a `Nullable(SimpleAggregateFunction(f, T))` column names `T`.
bool opaqueTagNamesType(std::string_view tag, const IDataType & type)
{
    if (tag == type.getName())
        return true;
    if (!tag.contains("SimpleAggregateFunction"))
        return false;
    const auto names_type = [&](const String & spelling)
    {
        const DataTypePtr stored = tryGetStoredDataType(spelling);
        return stored && removeLowCardinalityAndNullable(stored)->getName() == type.getName();
    };
    return names_type(String(tag)) || names_type(fmt::format("Nullable({})", tag));
}

}

/// Only the binary encoding needs this. The text one lands in a `Utf8` field, and the `String` -> type cast
/// the caller applies afterwards parses it, that cast being the text route.
MutableColumnPtr deserializeOpaqueBinaryLeaf(
    const ColumnString & str,
    const std::optional<NullMapView> & null_map,
    const DataTypePtr & to_no_null,
    const ArrowField & field,
    const FormatSettings & format_settings)
{
    if (!to_no_null || !opaqueTagNamesType(opaqueFieldTypeName(field), *to_no_null))
        return nullptr;

    const auto serialization = to_no_null->getDefaultSerialization();
    auto out = to_no_null->createColumn();
    const size_t rows = str.size();
    out->reserve(rows);

    for (size_t i = 0; i < rows; ++i)
    {
        if (null_map && (*null_map)[i])
        {
            out->insertDefault();
            continue;
        }

        ReadBufferFromMemory rb(str.getDataAt(i));
        serialization->deserializeBinary(*out, rb, format_settings);
        /// The value occupies its whole slot, so anything left over is a payload that does not match the
        /// type the tag claims - a forged stream, or one written by a different encoding.
        if (!rb.eof())
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC column is tagged as {} but row {} has {} trailing byte(s) after deserialization",
                to_no_null->getName(), i, rb.available());
    }
    return out;
}

void RecordBatchDecoder::setBatchNodes(const flatbuf::RecordBatch * batch)
{
    if (!batch)
    {
        current_nodes = nullptr;
        current_num_nodes = 0;
        current_length = 0;
        return;
    }
    const auto * nodes = batch->nodes();
    /// The nodes are a vector of structs, stored contiguously (and aligned, see `isFlatBuffersVectorAligned8`).
    current_nodes = nodes ? reinterpret_cast<const flatbuf::FieldNode *>(nodes->Data()) : nullptr;
    current_num_nodes = nodes ? nodes->size() : 0;
    current_length = batch->length();
}

const flatbuf::FieldNode & RecordBatchDecoder::nextNode()
{
    if (node_index >= current_num_nodes)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has fewer field nodes than the schema requires");
    const flatbuf::FieldNode & node = current_nodes[node_index];
    ++node_index;
    return node;
}

const flatbuf::FieldNode & RecordBatchDecoder::peekNode(size_t offset) const
{
    if (node_index + offset >= current_num_nodes)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has fewer field nodes than the schema requires");
    return current_nodes[node_index + offset];
}

Int64 RecordBatchDecoder::peekNextNodeLength() const
{
    return peekNode(0).length();
}

void RecordBatchDecoder::expectNextNodeLength(size_t expected, const String & what) const
{
    const Int64 declared = peekNextNodeLength();
    if (declared < 0 || static_cast<size_t>(declared) != expected)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC {} declares {} rows, expected {}", what, declared, expected);
}

void RecordBatchDecoder::expectNextNodeLengthAtLeast(size_t minimum, const String & what) const
{
    const Int64 declared = peekNextNodeLength();
    if (declared < 0 || static_cast<size_t>(declared) < minimum)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC {} declares {} rows, fewer than the {} its parent references", what, declared, minimum);
}

void RecordBatchDecoder::checkRowCountWithinBody(size_t rows, const String & what) const
{
    if (rows / 8 + (rows % 8 != 0) > total_buffer_bytes)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC {} declares {} rows, more than the {}-byte message body can hold", what, rows, total_buffer_bytes);
}

size_t RecordBatchDecoder::peekNodeRows() const
{
    return static_cast<size_t>(std::max<Int64>(peekNextNodeLength(), 0));
}

namespace
{

/// Whether row `i` is invisible under an optional mask; a null mask means nothing is invisible.
bool isInvisible(const std::optional<NullMapView> & mask, size_t i)
{
    return mask && (*mask)[i];
}

std::optional<NullMapView> maskView(const std::optional<InvisibleRowsMask> & mask)
{
    if (mask)
        return *mask;
    return std::nullopt;
}

/// Dictionary values reflect the referencing field's nullability. A non-nullable field removes any
/// `Nullable` wrapper and cannot reference null entries. `null_entries` preserves that restriction for
/// value types such as `Array`, `Map`, and plain `Tuple` whose decoded columns have no outer null map.
struct FieldDictionaryValues
{
    ColumnPtr column;
    DataTypePtr type;
    const IColumn * null_entries = nullptr;
};

FieldDictionaryValues dictionaryValuesFor(const ArrowField & field, const DictionaryRegistry::Values & registered)
{
    if (field.nullable)
        return {registered.column, registered.type, nullptr};

    ColumnPtr column;
    if (const auto * constant = typeid_cast<const ColumnConst *>(registered.column.get()))
        column = ColumnConst::create(removeNullable(constant->getDataColumnPtr()), constant->size());
    else
        column = removeNullable(registered.column);
    return {std::move(column), removeNullable(registered.type), registered.null_map.get()};
}

}

/// The requested type hint of a field at dotted name `path`, `list_depth` lists below the top level. A
/// hint derived from the parent (Array element, Tuple element, Map key/value) wins: it already reflects
/// this exact node. Otherwise the dotted name is looked up in `types` (null: nothing to look up), which
/// resolves a `date32` addressed as a subcolumn (e.g. `t.d`). The looked-up type describes the flattened
/// column, one Array layer per List/Map level crossed on the way here (`Nested(d Int32)` requests
/// `n.d Array(Int32)` while this field's own type is the element); those layers are peeled so the hint
/// matches this field, exactly as the parent-derived chain unwraps one Array per list. A type with fewer
/// layers does not describe this field: no hint.
DataTypePtr resolveHint(
    const DataTypePtr & parent_hint, const String & path, size_t list_depth,
    const RequestedTypes * types)
{
    if (parent_hint)
        return parent_hint;
    if (!types)
        return nullptr;
    auto it = types->find(path);
    if (it == types->end())
        return nullptr;
    DataTypePtr hint = it->second.type;
    for (size_t i = 0; i < list_depth && hint; ++i)
        hint = arrayElementHint(hint);
    return hint;
}

namespace
{

/// A `Null` field has no buffers. A struct or fixed-size-list tree of such fields needs only optional
/// validity buffers, so its logical row count can be independent of the message body size.
bool isBufferlessSubtree(const ArrowField & field)
{
    if (field.dictionary)
        return false;
    switch (field.type.kind)
    {
        case TypeKind::Null:
            return true;
        case TypeKind::Struct:
            return std::ranges::all_of(field.type.children, isBufferlessSubtree);
        case TypeKind::FixedSizeList:
            return isBufferlessSubtree(field.type.children.at(0));
        default:
            return false;
    }
}

/// Whether a field's row count is backed by its buffers, so that it can be checked against the message body. The rows of a
/// `RunEndEncoded` field come from its run ends: a few physical runs can describe many rows. Its run ends and values are
/// checked when it is decoded (see `decodeRunEndEncoded`). A struct or fixed-size-list wrapper is backed when one of its
/// children with buffers is: otherwise its only buffers are optional validity bitmaps, and a present bitmap satisfies the
/// bound anyway. Bufferless children (`Null` subtrees) back nothing, so they are ignored unless all children are bufferless;
/// such a wrapper stays checked, as before.
bool hasRowsBackedByBuffers(const ArrowField & field)
{
    if (field.dictionary)
        return true;
    auto has_backed_children = [](const auto & children)
    {
        bool has_children_with_buffers = false;
        for (const ArrowField & child : children)
        {
            if (isBufferlessSubtree(child))
                continue;
            if (hasRowsBackedByBuffers(child))
                return true;
            has_children_with_buffers = true;
        }
        return !has_children_with_buffers;
    };
    switch (field.type.kind)
    {
        case TypeKind::RunEndEncoded:
            return false;
        case TypeKind::Struct:
            return has_backed_children(field.type.children);
        case TypeKind::FixedSizeList:
            return field.type.list_size == 0 || has_backed_children(field.type.children);
        default:
            return true;
    }
}

/// An invisible Array/Map row decodes as the type default — the empty range — the same way the native
/// Parquet reader materializes a null list slot (its definition levels reference no child values at
/// all). Keeping the spec-undefined range would resurface it as a value whenever the slot's null map
/// is dropped, which is always: Array/Map cannot be inside Nullable in ClickHouse. Rewrites `offs`
/// (ClickHouse cumulative lengths) in place to empty every invisible slot's range and returns the number
/// of child rows the visible slots still reference, i.e. the size the child has once the emptied ranges
/// are dropped. The offsets buffer itself stays structurally validated; only the decoded ranges change.
size_t emptyInvisibleSlotRanges(ColumnUInt64::Container & offs, const std::optional<NullMapView> & invisible_rows)
{
    if (!invisible_rows)
        return offs.empty() ? 0 : offs.back();

    UInt64 kept = 0;
    UInt64 begin = 0;
    for (size_t i = 0; i < offs.size(); ++i)
    {
        const UInt64 end = offs[i];
        if (!(*invisible_rows)[i])
            kept += end - begin;
        begin = end;
        offs[i] = kept;
    }
    return kept;
}

/// `emptyInvisibleSlotRanges` for a decoded child of `child_rows` rows (the last entry of `offs`): also
/// returns the filter selecting the child rows the visible slots still reference, or std::nullopt when no
/// invisible slot references any row — the child then needs no filtering and `offs` stays untouched.
std::optional<IColumn::Filter> emptyInvisibleSlots(
    ColumnUInt64::Container & offs, size_t child_rows, const std::optional<NullMapView> & invisible_rows)
{
    if (!invisible_rows)
        return std::nullopt;

    bool any_referencing_invisible = false;
    UInt64 begin = 0;
    for (size_t i = 0; i < offs.size(); ++i)
    {
        if ((*invisible_rows)[i] && offs[i] > begin)
        {
            any_referencing_invisible = true;
            break;
        }
        begin = offs[i];
    }
    if (!any_referencing_invisible)
        return std::nullopt;

    IColumn::Filter filt(child_rows, 0);
    begin = 0;
    for (size_t i = 0; i < offs.size(); ++i)
    {
        const UInt64 end = offs[i];
        if (!(*invisible_rows)[i] && end > begin)
            memset(filt.data() + begin, 1, end - begin);
        begin = end;
    }
    emptyInvisibleSlotRanges(offs, invisible_rows);
    return filt;
}

}

std::optional<InvisibleRowsMask> RecordBatchDecoder::buildOffsetsChildInvisibleMask(
    size_t rows, Int64 base, Int64 prev, PaddedSpan<const UInt64> offsets, const std::optional<NullMapView> & invisible_rows) const
{
    const size_t child_rows = peekNodeRows();
    const bool has_unreferenced_rows = static_cast<size_t>(base) > 0 || static_cast<size_t>(prev) < child_rows;
    if (!invisible_rows && !has_unreferenced_rows)
        return std::nullopt;

    /// Start all-invisible and clear each visible slot's range: rows of invisible slots and rows no
    /// slot references then stay marked without being enumerated.
    InvisibleRowsMask mask;
    mask.resize_fill(child_rows, 1);
    for (size_t i = 0; i < rows; ++i)
    {
        if (isInvisible(invisible_rows, i))
            continue;

        const size_t range_begin = std::min<size_t>(static_cast<size_t>(base) + (i == 0 ? 0 : offsets[static_cast<ssize_t>(i) - 1]), child_rows);
        const size_t range_end = std::min<size_t>(static_cast<size_t>(base) + offsets[i], child_rows);
        if (range_begin < range_end)
            memset(mask.data() + range_begin, 0, range_end - range_begin);
    }
    return mask;
}

RecordBatchDecoder::Slice RecordBatchDecoder::nextBuffer()
{
    if (buffer_index >= buffer_slices.size())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has fewer buffers than the schema requires");
    const Slice slice = buffer_slices[buffer_index];
    ++buffer_index;
    return slice;
}

namespace
{

void checkBufferSize(const RecordBatchDecoder::Slice & slice, size_t required, const char * what)
{
    if (static_cast<size_t>(slice.length) < required)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC {} buffer is too small: have {} bytes, need {}",
            what, slice.length, required);
}

/// Overflow-safe `count * elem_size` for buffer-size validation. An untrusted Arrow file can declare a
/// row count near 2^62; multiplying it by the element size would wrap modulo 2^64 to a small value,
/// letting an undersized buffer pass `checkBufferSize` and then driving an oversized column allocation
/// (resize/reserve). Reject the overflow as corrupt data before any allocation, mirroring the checked
/// arithmetic the Apache Arrow library based reader uses.
size_t requiredBytes(size_t count, size_t elem_size)
{
    size_t bytes = 0;
    if (__builtin_mul_overflow(count, elem_size, &bytes))
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC buffer size overflows: {} elements of {} bytes each", count, elem_size);
    return bytes;
}

/// How `convertBuffersToNativeEndian` turns the elements of a buffer in the other byte order into the
/// layout the decoder reads.
enum class ByteSwap
{
    /// Bytes rather than numbers: fixed-size binary values.
    None,
    /// Each element is one integer or floating-point value; decimals are reversed whole as well.
    Elements,
    /// Each element is a sequence of 32-bit integers: day-time intervals.
    Int32Elements,
    /// A 32-bit month count, a 32-bit day count and a 64-bit nanosecond count.
    MonthDayNano,
    /// A 32-bit length, then either up to 12 inline bytes or a 4-byte prefix, a 32-bit buffer index and a
    /// 32-bit offset.
    BinaryView,
};

void reverseBytes(char * value, size_t size)
{
    std::reverse(value, value + size);
}

/// Byte-swaps every complete `width`-byte element of `slice` in place. The buffers of a batch to convert live in
/// the decoder's `decompressed_body` (see `prepareBuffers`), so the slice is writable.
void swapBytes(const RecordBatchDecoder::Slice & slice, size_t width, ByteSwap swap)
{
    if (swap == ByteSwap::None || width <= 1 || slice.length <= 0)
        return;
    char * data = const_cast<char *>(slice.ptr);
    const size_t size = static_cast<size_t>(slice.length) / width * width;
    for (size_t pos = 0; pos < size; pos += width)
    {
        char * value = data + pos;
        switch (swap)
        {
            case ByteSwap::None:
                break;
            case ByteSwap::Elements:
                reverseBytes(value, width);
                break;
            case ByteSwap::Int32Elements:
                for (size_t part = 0; part + sizeof(Int32) <= width; part += sizeof(Int32))
                    reverseBytes(value + part, sizeof(Int32));
                break;
            case ByteSwap::MonthDayNano:
                reverseBytes(value, sizeof(Int32));
                reverseBytes(value + 4, sizeof(Int32));
                reverseBytes(value + 8, sizeof(Int64));
                break;
            case ByteSwap::BinaryView:
                reverseBytes(value, sizeof(Int32));
                /// Longer values are stored out of line: the prefix stays as bytes, the buffer index and
                /// the offset are integers.
                if (unalignedLoad<Int32>(value) > 12)
                {
                    reverseBytes(value + 8, sizeof(Int32));
                    reverseBytes(value + 12, sizeof(Int32));
                }
                break;
        }
    }
}

size_t dictionaryIndexByteWidth(int bits)
{
    if (bits != 8 && bits != 16 && bits != 32 && bits != 64)
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Arrow IPC dictionary index bit width {} is not supported (must be 8, 16, 32, or 64)", bits);
    return static_cast<size_t>(bits) / 8;
}

/// The number of child rows a fixed-size list of `rows` rows holds. `list_size` is untrusted IPC metadata:
/// a negative value would wrap to a huge `size_t`, and a zero would make the child length independent of
/// `rows`, leaving a forged parent row count unbounded. Reject a non-positive size, and multiply with the
/// overflow check of `requiredBytes` so `rows * list_size` cannot wrap to disguise a forged `rows`.
size_t fixedSizeListChildRows(const ArrowType & type, size_t rows)
{
    if (type.list_size <= 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC fixed-size-list has a non-positive list size {}", type.list_size);
    return requiredBytes(rows, static_cast<size_t>(type.list_size));
}

/// Zeroes the value slots of the invisible rows of a fixed-width column, whose values sit at
/// `value_size` byte strides in `data`. Their bytes are undefined per the Arrow spec, so they must not
/// surface as values: dropping an ancestor null map (a struct read as a plain `Tuple`) turns such a row
/// into a visible one. All-zero bytes are the default of every fixed-width type the decoder builds.
void defaultInvisibleFixed(char * data, size_t value_size, size_t rows, const std::optional<NullMapView> & invisible_rows)
{
    if (!invisible_rows)
        return;
    for (size_t i = 0; i < rows; ++i)
        if ((*invisible_rows)[i])
            memset(data + i * value_size, 0, value_size);
}

/// Copies fixed-width values into a `ColumnVector` or `ColumnDecimal`. The source buffer has
/// `arrow_value_size` bytes per row; narrower ClickHouse decimals keep each value's low bytes.
template <typename Col>
void fillFixed(
    IColumn & column, size_t rows, const RecordBatchDecoder::Slice & values, size_t arrow_value_size,
    const std::optional<NullMapView> & invisible_rows)
{
    using V = typename Col::ValueType;
    auto & data = assert_cast<Col &>(column).getData();
    data.resize(rows);
    if (rows == 0)
        return;
    if (arrow_value_size == sizeof(V))
    {
        memcpy(data.data(), values.ptr, rows * sizeof(V));
    }
    else
    {
        /// Decimal stored wider in Arrow than in ClickHouse: take the low bytes of each value.
        chassert(arrow_value_size > sizeof(V));
        const size_t low_bytes_offset = std::endian::native == std::endian::big ? arrow_value_size - sizeof(V) : 0;
        auto * dst = reinterpret_cast<char *>(data.data());
        for (size_t i = 0; i < rows; ++i)
            memcpy(dst + i * sizeof(V), values.ptr + i * arrow_value_size + low_bytes_offset, sizeof(V));
    }
    defaultInvisibleFixed(reinterpret_cast<char *>(data.data()), sizeof(V), rows, invisible_rows);
}

/// Clears the null bits of the last row of a column that has just received `insertDefault`, through `Nullable`
/// wrappers and `Tuple` elements, so the row is the non-null default an invisible row of an unencoded field decodes
/// to. A `Nullable(Nothing)` (the `Null` type) stays null. Arrays and maps default to empty, so they have nothing to
/// clear. Returns whether the last row is null.
bool clearLastDefaultNulls(IColumn & column)
{
    if (auto * nullable = typeid_cast<ColumnNullable *>(&column))
    {
        const bool is_null = typeid_cast<const ColumnNothing *>(&nullable->getNestedColumn()) != nullptr;
        if (!is_null)
            clearLastDefaultNulls(nullable->getNestedColumn());
        nullable->getNullMapData().back() = is_null;
        return is_null;
    }
    if (auto * tuple = typeid_cast<ColumnTuple *>(&column))
    {
        for (size_t i = 0; i < tuple->tupleSize(); ++i)
            clearLastDefaultNulls(tuple->getColumn(i));
    }
    return false;
}

}

ColumnUInt8::Ptr RecordBatchDecoder::buildNullMap(const Slice & validity, size_t rows, Int64 null_count) const
{
    auto null_map = ColumnUInt8::create(rows);
    auto & data = null_map->getData();
    if (null_count == 0)
        memset(data.data(), 0, rows);
    else
    {
        /// Arrow validity uses 1 for valid rows; a ClickHouse null map uses 1 for null rows.
        const auto * bits = reinterpret_cast<const uint8_t *>(validity.ptr);
        expandBitmapToBytes(bits, rows, data.data(), /*invert=*/true);
    }
    return null_map;
}

void readDate32Values(
    std::span<const Int32> src, std::span<Int32> dst, const DataTypePtr & stripped_hint,
    const FormatSettings & settings, const std::optional<NullMapView> & invisible_rows)
{
    const bool date32_as_date = stripped_hint && isDate(*stripped_hint);
    const bool date32_as_datetime = stripped_hint && isDateTime(*stripped_hint);
    const auto * dt64_hint
        = stripped_hint ? typeid_cast<const DataTypeDateTime64 *>(stripped_hint.get()) : nullptr;
    const auto [dt64_min_day, dt64_max_day] = dt64_hint
        ? getDateTime64DayNumRange(
              DecimalUtils::scaleMultiplier<DateTime64::NativeType>(dt64_hint->getScale()), dt64_hint->getTimeZone())
        : std::pair<Int32, Int32>{DATE_LUT_MIN_EXTEND_DAY_NUM, DATE_LUT_MAX_EXTEND_DAY_NUM};
    const Int32 min_day = (date32_as_date || date32_as_datetime) ? 0
        : dt64_hint ? dt64_min_day
        : DATE_LUT_MIN_EXTEND_DAY_NUM;
    const Int32 max_day = date32_as_date ? DATE_LUT_MAX_DAY_NUM
        : date32_as_datetime ? static_cast<Int32>(MAX_DATETIME_DAY_NUM)
        : dt64_hint ? dt64_max_day
        : DATE_LUT_MAX_EXTEND_DAY_NUM;
    const String target_type_name = date32_as_date ? "Date"
        : date32_as_datetime ? "DateTime"
        : dt64_hint ? stripped_hint->getName()
        : "Date32";
    const bool saturate = settings.date_time_overflow_behavior == FormatSettings::DateTimeOverflowBehavior::Saturate;
    for (size_t i = 0; i < src.size(); ++i)
    {
        if (isInvisible(invisible_rows, i))
        {
            dst[i] = 0;
            continue;
        }
        Int32 days = src[i];
        if (days > max_day || days < min_day)
        {
            if (saturate)
                days = days < min_day ? min_day : max_day;
            else
                throw Exception(
                    ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
                    "Arrow IPC date32 value {} is out of the allowed {} range [{}, {}]",
                    days, target_type_name, min_day, max_day);
        }
        dst[i] = days;
    }
}

ColumnPtr RecordBatchDecoder::decodeInner(
    const ArrowField & field, size_t rows, const DataTypePtr & target_hint, const String & path,
    size_t list_depth, const std::optional<NullMapView> & invisible_rows)
{
    const ArrowType & type = field.type;
    DataTypePtr inner_type = fieldToCHType(field, settings, /*make_nullable=*/false, /*allow_null_type=*/true);
    auto column = inner_type->createColumn();

    /// This field's requested ClickHouse type (parent-derived hint, or a dotted-name lookup), used only to
    /// decide whether a `date32` maps to a numeric target and is read raw; and to derive child hints below.
    /// Decimal targets take the raw read too: no `Date32` -> Decimal cast exists, so the raw day number is
    /// the only value the request can mean (the post-decode rewrite re-declares the column as `Int32` for
    /// the Int -> Decimal cast).
    const DataTypePtr effective_hint = resolveTargetHint(target_hint, path, list_depth);
    const DataTypePtr stripped_effective_hint = stripHint(effective_hint);
    const bool date32_as_number = stripped_effective_hint && (isNumber(stripped_effective_hint) || isDecimal(stripped_effective_hint));

    switch (type.kind)
    {
        case TypeKind::Int:
        {
            const Slice values = nextBuffer();
            if (type.is_signed)
            {
                switch (type.bit_width)
                {
                    case 8: fillFixed<ColumnInt8>(*column, rows, values, 1, invisible_rows); break;
                    case 16: fillFixed<ColumnInt16>(*column, rows, values, 2, invisible_rows); break;
                    case 32: fillFixed<ColumnInt32>(*column, rows, values, 4, invisible_rows); break;
                    case 64: fillFixed<ColumnInt64>(*column, rows, values, 8, invisible_rows); break;
                    default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow int bit width {}", type.bit_width);
                }
            }
            else
            {
                switch (type.bit_width)
                {
                    case 8: fillFixed<ColumnUInt8>(*column, rows, values, 1, invisible_rows); break;
                    case 16: fillFixed<ColumnUInt16>(*column, rows, values, 2, invisible_rows); break;
                    case 32: fillFixed<ColumnUInt32>(*column, rows, values, 4, invisible_rows); break;
                    case 64: fillFixed<ColumnUInt64>(*column, rows, values, 8, invisible_rows); break;
                    default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported Arrow int bit width {}", type.bit_width);
                }
            }
            break;
        }
        case TypeKind::FloatingPoint:
        {
            const Slice values = nextBuffer();
            if (type.float_precision == flatbuf::Precision_DOUBLE)
                fillFixed<ColumnFloat64>(*column, rows, values, 8, invisible_rows);
            else if (type.float_precision == flatbuf::Precision_SINGLE)
                fillFixed<ColumnFloat32>(*column, rows, values, 4, invisible_rows);
            else
            {
                /// half-float -> Float32
                auto & data = assert_cast<ColumnFloat32 &>(*column).getData();
                data.resize(rows);
                const auto * src = reinterpret_cast<const UInt16 *>(values.ptr);
                for (size_t i = 0; i < rows; ++i)
                    data[i] = isInvisible(invisible_rows, i) ? 0 : convertFloat16ToFloat32(src[i]);
            }
            break;
        }
        case TypeKind::Bool:
        {
            const Slice values = nextBuffer();
            auto & data = assert_cast<ColumnUInt8 &>(*column).getData();
            data.resize(rows);
            const auto * bits = reinterpret_cast<const uint8_t *>(values.ptr);
            expandBitmapToBytes(bits, rows, data.data(), /*invert=*/false);
            defaultInvisibleFixed(reinterpret_cast<char *>(data.data()), sizeof(UInt8), rows, invisible_rows);
            break;
        }
        case TypeKind::Decimal:
        {
            const Slice values = nextBuffer();
            const size_t arrow_value_size = static_cast<size_t>(type.decimal_bit_width) / 8;
            /// `fillFixed` copies the low `sizeof(V)` bytes of each value and trusts the buffer to hold at
            /// least `arrow_value_size` bytes per row. An untrusted Arrow file can declare a `bitWidth`
            /// narrower than the ClickHouse decimal selected from `precision` (e.g. `bitWidth = 32` with
            /// `precision = 18` -> `Decimal64`); reading `sizeof(V)` bytes from a smaller stride would read
            /// out of bounds. Reject any decimal whose Arrow storage is narrower than the target value.
            auto fill_decimal = [&]<typename Decimal>(size_t ch_value_size)
            {
                if (arrow_value_size < ch_value_size)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Arrow decimal bit width {} is too small for the {}-byte ClickHouse decimal",
                        type.decimal_bit_width, ch_value_size);
                fillFixed<ColumnDecimal<Decimal>>(*column, rows, values, arrow_value_size, invisible_rows);
            };
            switch (column->getDataType())
            {
                case TypeIndex::Decimal32: fill_decimal.template operator()<Decimal32>(sizeof(Decimal32)); break;
                case TypeIndex::Decimal64: fill_decimal.template operator()<Decimal64>(sizeof(Decimal64)); break;
                case TypeIndex::Decimal128: fill_decimal.template operator()<Decimal128>(sizeof(Decimal128)); break;
                case TypeIndex::Decimal256: fill_decimal.template operator()<Decimal256>(sizeof(Decimal256)); break;
                default: throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected decimal column type");
            }
            break;
        }
        case TypeKind::Date:
        {
            const Slice values = nextBuffer();
            if (type.unit == flatbuf::DateUnit_DAY)
            {
                /// date32: days since the epoch, maps to Date32 (Int32). When the requested header type is
                /// numeric, read the raw day number without the range check (matching the Apache Arrow
                /// library reader's numeric type-hint behavior); `buildChunk` then casts it to the number.
                if (date32_as_number)
                {
                    /// The raw read skips the range check; `fillFixed` still defaults the invisible
                    /// slots, whose bytes must not surface as values (a dropped struct null map turns
                    /// such rows into visible ones), exactly as the checked branch below does.
                    fillFixed<ColumnInt32>(*column, rows, values, sizeof(Int32), invisible_rows);
                    break;
                }
                /// Otherwise enforce the same range/overflow contract as the library reader
                /// (`readColumnWithDate32Data`): a day number outside ClickHouse's allowed Date32 range is
                /// saturated or rejected according to `date_time_overflow_behavior` (its default `Ignore`,
                /// like `Throw`, rejects — preserving the pre-`date_time_overflow_behavior` behavior)
                /// instead of leaving an invalid Date32 in the result. When the requested header type is
                /// `Date`, enforce the narrower Date range [0, 65535] instead: `buildChunk` later casts the
                /// intermediate Date32 column to `Date` without checks, narrowing the day number to UInt16,
                /// so an unchecked extended Date32 value would wrap into an unrelated in-range `Date`.
                /// Similarly, when the requested header type is `DateTime`, enforce the
                /// [0, MAX_DATETIME_DAY_NUM] window that `ToDateTimeImpl` uses: the later context-less cast
                /// ignores `date_time_overflow_behavior` and wraps day numbers whose midnight does not fit.
                /// A `DateTime64` header type needs the same treatment, but its window is scale-dependent: the
                /// context-less cast clamps whole seconds the target scale cannot represent, and a scale-9
                /// `DateTime64` stops at `2262-04-11`, far below the Date32 upper bound.
                auto & data = assert_cast<ColumnInt32 &>(*column).getData();
                data.resize(rows);
                readDate32Values({reinterpret_cast<const Int32 *>(values.ptr), rows}, data, stripped_effective_hint, settings, invisible_rows);
            }
            else
            {
                /// date64: milliseconds since the epoch, maps to DateTime (UInt32 seconds).
                auto & data = assert_cast<ColumnUInt32 &>(*column).getData();
                data.resize(rows);
                const auto * src = reinterpret_cast<const Int64 *>(values.ptr);
                for (size_t i = 0; i < rows; ++i)
                    data[i] = isInvisible(invisible_rows, i) ? 0 : static_cast<UInt32>(src[i] / 1000);
            }
            break;
        }
        case TypeKind::Timestamp:
        {
            /// Maps to DateTime64(unit*3); the raw int64 value is exactly the underlying value at that scale.
            const Slice values = nextBuffer();
            fillFixed<ColumnDecimal<DateTime64>>(*column, rows, values, 8, invisible_rows);
            break;
        }
        case TypeKind::Time:
        {
            /// Maps to Time64(unit*3); the raw value is exactly the underlying value at that scale, matching
            /// the library reader (`readColumnWithTimeData`). `time32[s|ms]` stores 4-byte values;
            /// `time64[us|ns]` stores 8-byte values.
            const Slice values = nextBuffer();
            if (type.time_bit_width == 32)
            {
                auto & data = assert_cast<ColumnDecimal<Time64> &>(*column).getData();
                data.resize(rows);
                const auto * src = reinterpret_cast<const Int32 *>(values.ptr);
                for (size_t i = 0; i < rows; ++i)
                    data[i] = isInvisible(invisible_rows, i) ? Time64(0) : Time64(src[i]);
                break;
            }
            fillFixed<ColumnDecimal<Time64>>(*column, rows, values, 8, invisible_rows);
            break;
        }
        case TypeKind::Duration:
        {
            /// Maps to Interval (stored as Int64); the raw int64 count in the duration's unit.
            const Slice values = nextBuffer();
            fillFixed<ColumnInt64>(*column, rows, values, 8, invisible_rows);
            break;
        }
        case TypeKind::Interval:
        {
            /// Each value is one count (YEAR_MONTH: Int32 months) or a packed struct of counts (DAY_TIME: Int32
            /// days, Int32 milliseconds; MONTH_DAY_NANO: Int32 months, Int32 days, Int64 nanoseconds), read into
            /// the Int64 interval columns of the type from `fieldToCHType`. Invisible slots are zero.
            const Slice values = nextBuffer();
            auto fill_count = [&](IColumn & dst, size_t value_width, size_t offset, bool is_int64)
            {
                auto & data = assert_cast<ColumnInt64 &>(dst).getData();
                data.resize(rows);
                for (size_t i = 0; i < rows; ++i)
                {
                    if (isInvisible(invisible_rows, i))
                    {
                        data[i] = 0;
                        continue;
                    }
                    const char * src = values.ptr + i * value_width + offset;
                    if (is_int64)
                    {
                        Int64 count = 0;
                        memcpy(&count, src, sizeof(count));
                        data[i] = count;
                    }
                    else
                    {
                        Int32 count = 0;
                        memcpy(&count, src, sizeof(count));
                        data[i] = count;
                    }
                }
            };
            if (type.unit == flatbuf::IntervalUnit_YEAR_MONTH)
            {
                fill_count(*column, 4, 0, false);
            }
            else if (type.unit == flatbuf::IntervalUnit_DAY_TIME)
            {
                auto & tuple = assert_cast<ColumnTuple &>(*column);
                fill_count(tuple.getColumn(0), 8, 0, false);
                fill_count(tuple.getColumn(1), 8, 4, false);
            }
            else
            {
                auto & tuple = assert_cast<ColumnTuple &>(*column);
                fill_count(tuple.getColumn(0), 16, 0, false);
                fill_count(tuple.getColumn(1), 16, 4, false);
                fill_count(tuple.getColumn(2), 16, 8, true);
            }
            break;
        }
        case TypeKind::Utf8:
        case TypeKind::Binary:
        case TypeKind::LargeUtf8:
        case TypeKind::LargeBinary:
        {
            const bool large = type.kind == TypeKind::LargeUtf8 || type.kind == TypeKind::LargeBinary;
            const Slice offsets_slice = nextBuffer();
            const Slice data_slice = nextBuffer();
            auto & string_column = assert_cast<ColumnString &>(*column);
            /// A zero-row column may omit its offsets buffer entirely; nothing to decode.
            if (rows == 0)
                break;

            string_column.reserve(rows);
            string_column.getChars().reserve(static_cast<size_t>(data_slice.length) + rows);

            auto read_offset = [&](size_t i) -> Int64
            {
                if (large)
                    return reinterpret_cast<const Int64 *>(offsets_slice.ptr)[i];
                return reinterpret_cast<const Int32 *>(offsets_slice.ptr)[i];
            };

            /// A sliced Arrow string array can begin at a non-negative first offset; the value bytes are
            /// read directly from `data[offset[i], offset[i + 1])`, so any base offset works as long as the
            /// offsets stay monotonic and within the data buffer (matching the Apache Arrow library reader).
            Int64 prev = read_offset(0);
            if (prev < 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC string column has a negative first offset {}", prev);
            for (size_t i = 0; i < rows; ++i)
            {
                const Int64 end = read_offset(i + 1);
                if (end < prev || end > data_slice.length)
                    throw Exception(
                        ErrorCodes::INCORRECT_DATA,
                        "Arrow IPC string column has a corrupted offset (prev {}, end {}, data size {})",
                        prev, end, data_slice.length);
                /// A valid all-empty string array has a zero-length (hence `nullptr`) data buffer; forming
                /// `data_slice.ptr + prev` would be undefined pointer arithmetic on null even though no bytes
                /// are read. Insert the empty value without touching the data pointer. An invisible slot's
                /// bytes are undefined, so they are not copied either (the offsets themselves stay validated
                /// above: monotonicity and the data bound are structural, not value-level, properties).
                if (end == prev || isInvisible(invisible_rows, i))
                    string_column.insertData("", 0);
                else
                    string_column.insertData(data_slice.ptr + prev, static_cast<size_t>(end - prev));
                prev = end;
            }
            /// A type hint can request the raw bytes as an IPv6 or big integer (how the ClickHouse
            /// writer stores those types); convert here, where the invisible-rows mask still exempts
            /// hidden bytes from the width sniff (see `rawByteTargetType`).
            if (const DataTypePtr raw_target = rawByteTarget(target_hint, path, list_depth))
                if (MutableColumnPtr typed = reinterpretStringLeaf(string_column, invisible_rows, raw_target))
                    return typed;
            break;
        }
        case TypeKind::BinaryView:
        case TypeKind::Utf8View:
        {
            /// Layout: validity (consumed), a 16-byte-per-row views buffer, then `variadic_counts` data
            /// buffers. Each view is {int32 length; if length<=12 inline 12 bytes; else int32 prefix,
            /// int32 buffer_index, int32 offset into that data buffer}.
            const Slice views = nextBuffer();
            const Int64 num_data = variadic_index < variadic_counts.size() ? variadic_counts[variadic_index] : 0;
            ++variadic_index;
            VectorWithMemoryTracking<Slice> data_buffers;
            data_buffers.reserve(static_cast<size_t>(num_data));
            for (Int64 i = 0; i < num_data; ++i)
                data_buffers.push_back(nextBuffer());

            auto & string_column = assert_cast<ColumnString &>(*column);
            string_column.reserve(rows);
            for (size_t i = 0; i < rows; ++i)
            {
                if (isInvisible(invisible_rows, i))
                {
                    string_column.insertDefault();
                    continue;
                }
                const char * v = views.ptr + i * 16;
                Int32 length = 0;
                memcpy(&length, v, sizeof(Int32));
                if (length < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Negative Arrow view length {}", length);
                if (length <= 12)
                {
                    string_column.insertData(v + 4, static_cast<size_t>(length));
                }
                else
                {
                    Int32 data_buffer_index = 0;
                    Int32 offset = 0;
                    memcpy(&data_buffer_index, v + 8, sizeof(Int32));
                    memcpy(&offset, v + 12, sizeof(Int32));
                    if (data_buffer_index < 0 || static_cast<size_t>(data_buffer_index) >= data_buffers.size())
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow view references invalid data buffer {}", data_buffer_index);
                    const Slice & data = data_buffers[data_buffer_index];
                    if (offset < 0 || static_cast<Int64>(offset) + length > data.length)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow view references out-of-range data");
                    string_column.insertData(data.ptr + offset, static_cast<size_t>(length));
                }
            }
            /// Same raw-byte type-hint conversion as the Utf8/Binary branch above.
            if (const DataTypePtr raw_target = rawByteTarget(target_hint, path, list_depth))
                if (MutableColumnPtr typed = reinterpretStringLeaf(string_column, invisible_rows, raw_target))
                    return typed;
            break;
        }
        case TypeKind::FixedSizeBinary:
        {
            const Slice values = nextBuffer();
            const size_t n = static_cast<size_t>(type.byte_width);
            if (isUUIDField(field))
            {
                /// 16 bytes per value, in the order of the text form (matches the writer).
                auto & data = assert_cast<ColumnVector<UUID> &>(*column).getData();
                data.resize(rows);
                for (size_t i = 0; i < rows; ++i)
                {
                    /// The bytes of an invisible slot are undefined; a self-describing `uuid` extension
                    /// field decodes straight into `UUID` here, with no later rewrite that could default
                    /// them, so they must not be copied at all.
                    if (isInvisible(invisible_rows, i))
                    {
                        data[i] = UUID{};
                        continue;
                    }
                    const char * src = values.ptr + i * 16;
                    UUIDHelpers::getHighBytes(data[i]) = unalignedLoadBigEndian<UInt64>(src);
                    UUIDHelpers::getLowBytes(data[i]) = unalignedLoadBigEndian<UInt64>(src + 8);
                }
                break;
            }
            auto & fixed_column = assert_cast<ColumnFixedString &>(*column);
            auto & chars = fixed_column.getChars();
            chars.resize(rows * n);
            if (rows)
                memcpy(chars.data(), values.ptr, rows * n);
            /// A `UUID` / `IPv6` / big-integer type hint reinterprets these raw bytes verbatim
            /// (`reinterpretFixedStringLeaf`), so defaulting the invisible slots here is what keeps their
            /// undefined bytes out of those targets as well.
            defaultInvisibleFixed(reinterpret_cast<char *>(chars.data()), n, rows, invisible_rows);
            break;
        }
        case TypeKind::List:
        case TypeKind::LargeList:
            return readOffsetsAndChild(
                field, rows, /*large=*/type.kind == TypeKind::LargeList, arrayElementHint(effective_hint), path,
                list_depth, invisible_rows);
        case TypeKind::ListView:
        case TypeKind::LargeListView:
            return readListViewAndChild(
                field, rows, /*large=*/type.kind == TypeKind::LargeListView, arrayElementHint(effective_hint), path,
                list_depth, invisible_rows);
        case TypeKind::FixedSizeList:
        {
            /// Each row owns `list_size` child elements; the layout pass validates their total count.
            const size_t list_size = static_cast<size_t>(type.list_size);
            const size_t expected_child = rows * list_size;
            const ArrowField & child_field = type.children.at(0);

            /// Children with physical data remain subject to the message-body row bound. Children
            /// determined by their size alone are materialized only for visible slots below.
            const bool size_determined_child = isSizeDeterminedSubtree(child_field);
            if (!size_determined_child && hasRowsBackedByBuffers(child_field))
                checkRowCountWithinBody(expected_child, "fixed-size-list child");

            auto offsets_col = ColumnUInt64::create(rows);
            auto & offs = offsets_col->getData();
            for (size_t i = 0; i < rows; ++i)
                offs[i] = (i + 1) * list_size;

            /// A child determined by its size alone is built for the visible slots only: the elements of
            /// invisible slots are never materialized, however large `list_size` makes them (see
            /// `buildSizeDeterminedColumn`).
            if (size_determined_child)
            {
                const size_t kept = emptyInvisibleSlotRanges(offs, invisible_rows);
                ColumnPtr child = buildSizeDeterminedColumn(child_field, kept, arrayElementHint(effective_hint), path, list_depth + 1);
                return ColumnArray::create(child, std::move(offsets_col));
            }

            /// Every child row belongs to the slot at `j / list_size`; a child row of an invisible slot is
            /// itself invisible.
            const std::optional<InvisibleRowsMask> child_invisible = [&]() -> std::optional<InvisibleRowsMask>
            {
                if (!invisible_rows)
                    return std::nullopt;
                InvisibleRowsMask mask;
                mask.resize(expected_child);
                for (size_t j = 0; j < expected_child; ++j)
                    mask[j] = (*invisible_rows)[j / list_size];
                return mask;
            }();
            ColumnPtr child = decodeField(
                child_field, /*allow_low_cardinality=*/false, arrayElementHint(effective_hint), path, list_depth + 1,
                maskView(child_invisible));
            if (const auto filt = emptyInvisibleSlots(offs, child->size(), invisible_rows))
                child = child->filter(*filt, -1);
            return ColumnArray::create(child, std::move(offsets_col));
        }
        case TypeKind::Struct:
        {
            if (type.children.empty())
                return ColumnTuple::create(rows); /// empty Tuple() has no element columns
            Columns elements;
            elements.reserve(type.children.size());
            const DataTypes hints = structFieldHints(effective_hint, type, settings.arrow.case_insensitive_column_matching);
            for (size_t i = 0; i < type.children.size(); ++i)
            {
                const ArrowField & child = type.children[i];
                /// Struct children are row-aligned with the parent, so the invisible-rows mask (which
                /// already includes this struct's own nulls, composed in `decodeField`) passes through
                /// unchanged: the bytes of a child slot under a null struct row are undefined per the
                /// Arrow spec even when the child's own validity marks the slot valid.
                ColumnPtr element = decodeField(
                    child, /*allow_low_cardinality=*/false, hints[i],
                    structFieldPath(path, type, i), list_depth, invisible_rows);
                elements.push_back(std::move(element));
            }
            return ColumnTuple::create(elements);
        }
        case TypeKind::Map:
        {
            /// Map is List<Struct<key, value>>: read the list offsets, then the entries struct.
            Int64 base = 0;
            Int64 prev = 0;
            auto offsets_col = decodeListOffsets(rows, /*large=*/false, "map", base, prev);
            auto & offs = offsets_col->getData();
            const ArrowField & entries_field = type.children.at(0);

            /// A sliced map can retain unreferenced entries. Its declared entry count must cover every
            /// referenced entry and stay within the message-body row bound.
            expectNextNodeLengthAtLeast(static_cast<size_t>(prev), "map entries");
            if (hasRowsBackedByBuffers(entries_field))
                checkRowCountWithinBody(peekNodeRows(), "map entries");

            /// Entry rows that only invisible map slots reference — or that no slot references — hold
            /// undefined bytes and must not be value-validated; see `buildOffsetsChildInvisibleMask`.
            const std::optional<InvisibleRowsMask> entries_invisible
                = buildOffsetsChildInvisibleMask(rows, base, prev, offs, invisible_rows);

            /// The entries struct's (key, value) get their hints from a synthetic Tuple(keyType, valueType)
            /// built from the Map hint; the struct recursion then matches them by position.
            ColumnPtr entries = decodeField(
                entries_field, /*allow_low_cardinality=*/false, mapEntriesHint(effective_hint), path, list_depth + 1,
                maskView(entries_invisible));
            const auto * entries_tuple_ptr = typeid_cast<const ColumnTuple *>(entries.get());
            if (!entries_tuple_ptr || entries_tuple_ptr->tupleSize() != 2)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC map entries must be a struct of (key, value)");
            const auto & entries_tuple = *entries_tuple_ptr;
            /// A sliced Arrow map can begin at a non-zero first offset; only entries[base, prev) are
            /// referenced. Slice the key/value columns to that range so their size matches the base-relative
            /// offsets (matching the Apache Arrow library reader).
            const size_t referenced = static_cast<size_t>(prev - base);
            ColumnPtr keys = entries_tuple.getColumnPtr(0);
            ColumnPtr values = entries_tuple.getColumnPtr(1);
            if (!(base == 0 && referenced == entries_tuple.size()))
            {
                keys = keys->cut(static_cast<size_t>(base), referenced);
                values = values->cut(static_cast<size_t>(base), referenced);
            }
            if (const auto filt = emptyInvisibleSlots(offs, keys->size(), invisible_rows))
            {
                keys = keys->filter(*filt, -1);
                values = values->filter(*filt, -1);
            }
            /// Map keys are never nullable, but a key column can still come out as `Nullable`: the values of a
            /// `RunEndEncoded` key carry their own nullability. Its referenced keys must not be null.
            if (const auto * nullable_keys = typeid_cast<const ColumnNullable *>(keys.get()))
            {
                auto keys_null_map = nullable_keys->tryGetNullMapData();
                if (keys_null_map && std::ranges::find(*keys_null_map, UInt8{1}) != keys_null_map->end())
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC map field '{}' has null keys", field.name);
                keys = nullable_keys->getNestedColumnPtr();
            }
            return ColumnMap::create(keys, values, std::move(offsets_col));
        }
        default:
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Native Arrow IPC reader does not support decoding this type yet (field '{}')",
                field.name);
    }

    return column;
}

ColumnUInt64::MutablePtr RecordBatchDecoder::decodeListOffsets(
    size_t rows, bool large, const char * what, Int64 & base, Int64 & prev)
{
    const Slice offsets_slice = nextBuffer();
    auto read_offset = [&](size_t i) -> Int64
    {
        if (large)
            return reinterpret_cast<const Int64 *>(offsets_slice.ptr)[i];
        return reinterpret_cast<const Int32 *>(offsets_slice.ptr)[i];
    };

    auto offsets_col = ColumnUInt64::create(rows);
    auto & offs = offsets_col->getData();
    base = 0;
    prev = 0;
    /// A zero-row list may omit its offsets buffer, so no offset is read for an empty column.
    if (rows > 0)
    {
        base = read_offset(0);
        /// The first offset must be non-negative; the per-row offsets below are stored relative to it.
        if (base < 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC {} has a negative first offset {}", what, base);
        /// Offsets must be monotonic non-decreasing: compare each with the previous one, not only `base`.
        prev = base;
        for (size_t i = 0; i < rows; ++i)
        {
            const Int64 end = read_offset(i + 1);
            if (end < prev)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC {} has non-monotonic offsets", what);
            offs[i] = static_cast<UInt64>(end - base);
            prev = end;
        }
    }
    return offsets_col;
}

ColumnPtr RecordBatchDecoder::readOffsetsAndChild(
    const ArrowField & field, size_t rows, bool large, const DataTypePtr & target_hint, const String & path,
    size_t list_depth, const std::optional<NullMapView> & invisible_rows)
{
    Int64 base = 0;
    Int64 prev = 0;
    auto offsets_col = decodeListOffsets(rows, large, "list", base, prev);
    auto & offs = offsets_col->getData();
    const ArrowField & child_field = field.type.children.at(0);

    /// The child must cover the rows the offsets reference; it may declare more, as a sliced Arrow list
    /// keeps the full child.
    expectNextNodeLengthAtLeast(static_cast<size_t>(prev), "list child");

    /// A child determined by its size alone is built for the rows the visible slots reference only: the
    /// ranges under invisible slots and the unreferenced head and tail of a sliced list are never
    /// materialized, however large the offsets make them (see `buildSizeDeterminedColumn`). Either way the
    /// child gets this list's element hint and dotted name as its requested-type position: a list does not
    /// extend the dotted path, but does add an Array layer to the flattened dotted-name types, hence
    /// `list_depth + 1`.
    if (isSizeDeterminedSubtree(child_field))
    {
        const size_t kept = emptyInvisibleSlotRanges(offs, invisible_rows);
        ColumnPtr child = buildSizeDeterminedColumn(child_field, kept, target_hint, path, list_depth + 1);
        return ColumnArray::create(child, std::move(offsets_col));
    }

    /// Children with physical data are decoded at their full declared length, which must stay within
    /// the message-body row bound even when some rows are unreferenced.
    if (hasRowsBackedByBuffers(child_field))
        checkRowCountWithinBody(peekNodeRows(), "list child");

    /// Rows of the child that only invisible slots reference — or that no slot references — hold
    /// undefined bytes and must not be value-validated; see `buildOffsetsChildInvisibleMask`.
    const std::optional<InvisibleRowsMask> child_invisible = buildOffsetsChildInvisibleMask(rows, base, prev, offs, invisible_rows);

    ColumnPtr child = decodeField(
        child_field, /*allow_low_cardinality=*/false, target_hint, path, list_depth + 1, maskView(child_invisible));
    /// A sliced Arrow list can begin at a non-zero first offset; only child[base, prev) is referenced.
    /// Slice the child to that range so its size matches the base-relative offsets — mirroring the Apache
    /// Arrow library reader's Flatten/slice of a slice.
    const size_t referenced = static_cast<size_t>(prev - base);
    ColumnPtr child_slice
        = (base == 0 && referenced == child->size()) ? child : child->cut(static_cast<size_t>(base), referenced);
    if (const auto filt = emptyInvisibleSlots(offs, child_slice->size(), invisible_rows))
        child_slice = child_slice->filter(*filt, -1);
    return ColumnArray::create(child_slice, std::move(offsets_col));
}

ColumnPtr RecordBatchDecoder::readListViewAndChild(
    const ArrowField & field, size_t rows, bool large, const DataTypePtr & target_hint, const String & path,
    size_t list_depth, const std::optional<NullMapView> & invisible_rows)
{
    const Slice offsets_slice = nextBuffer();
    const Slice sizes_slice = nextBuffer();
    auto read_value = [&](const Slice & slice, size_t i) -> Int64
    {
        if (large)
            return reinterpret_cast<const Int64 *>(slice.ptr)[i];
        return reinterpret_cast<const Int32 *>(slice.ptr)[i];
    };

    const ArrowField & child_field = field.type.children.at(0);
    const size_t child_rows = peekNodeRows();

    /// Read the range of every visible row and build the ClickHouse array offsets (cumulative sizes). The
    /// offset and size of an invisible row are undefined, so it is an empty array.
    auto offsets_col = ColumnUInt64::create(rows);
    auto & offs = offsets_col->getData();
    PaddedPODArray<UInt64> starts(rows);
    UInt64 total = 0;
    /// Whether the ranges are laid out like a List (each one starting where the previous one ended), so that
    /// the child can be used as is instead of gathering the ranges.
    bool contiguous = true;
    std::optional<UInt64> first_start;
    for (size_t i = 0; i < rows; ++i)
    {
        UInt64 size = 0;
        if (!isInvisible(invisible_rows, i))
        {
            const Int64 offset = read_value(offsets_slice, i);
            const Int64 view_size = read_value(sizes_slice, i);
            if (offset < 0 || view_size < 0 || static_cast<UInt64>(view_size) > child_rows
                || static_cast<UInt64>(offset) > child_rows - static_cast<UInt64>(view_size))
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC list view field '{}' row {} references child rows from {} of size {}, but the child has {} rows",
                    field.name, i, offset, view_size, child_rows);
            starts[i] = static_cast<UInt64>(offset);
            size = static_cast<UInt64>(view_size);
            if (size != 0)
            {
                if (!first_start)
                    first_start = starts[i];
                else if (starts[i] != *first_start + total)
                    contiguous = false;
            }
        }
        if (__builtin_add_overflow(total, size, &total))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC list view of field '{}' references too many child rows", field.name);
        offs[i] = total;
    }

    /// A child determined by its size alone is built for the referenced rows only (see `readOffsetsAndChild`).
    if (isSizeDeterminedSubtree(child_field))
    {
        ColumnPtr child = buildSizeDeterminedColumn(child_field, total, target_hint, path, list_depth + 1);
        return ColumnArray::create(child, std::move(offsets_col));
    }

    if (hasRowsBackedByBuffers(child_field))
        checkRowCountWithinBody(child_rows, "list view child");

    /// Child rows that no visible row references hold undefined bytes and must not be value-validated. Contiguous
    /// ranges cover exactly `total` rows from `first_start`; otherwise the coverage of the (possibly overlapping)
    /// ranges is counted with a difference array.
    std::optional<InvisibleRowsMask> child_invisible;
    if (contiguous)
    {
        const UInt64 begin = first_start.value_or(0);
        if (!(begin == 0 && total == child_rows))
        {
            InvisibleRowsMask mask;
            mask.resize_fill(child_rows, 1);
            if (total)
                memset(mask.data() + begin, 0, total);
            child_invisible = std::move(mask);
        }
    }
    else
    {
        PaddedPODArray<Int64> coverage(child_rows + 1, 0);
        for (size_t i = 0; i < rows; ++i)
        {
            const UInt64 size = offs[i] - (i == 0 ? 0 : offs[i - 1]);
            if (size == 0)
                continue;
            ++coverage[starts[i]];
            --coverage[starts[i] + size];
        }
        InvisibleRowsMask mask(child_rows);
        Int64 covered = 0;
        bool any_invisible = false;
        for (size_t row = 0; row < child_rows; ++row)
        {
            covered += coverage[row];
            mask[row] = covered == 0;
            any_invisible |= covered == 0;
        }
        if (any_invisible)
            child_invisible = std::move(mask);
    }

    ColumnPtr child = decodeField(
        child_field, /*allow_low_cardinality=*/false, target_hint, path, list_depth + 1, maskView(child_invisible));

    if (contiguous)
    {
        const size_t begin = first_start.value_or(0);
        if (!(begin == 0 && total == child->size()))
            child = child->cut(begin, total);
        return ColumnArray::create(child, std::move(offsets_col));
    }

    /// Copy each row's range directly: an index column would take 8 bytes per copied element on top of the copy.
    auto gathered = child->cloneEmpty();
    gathered->reserve(total);
    for (size_t i = 0; i < rows; ++i)
    {
        const UInt64 size = offs[i] - (i == 0 ? 0 : offs[i - 1]);
        if (size)
            gathered->insertRangeFrom(*child, starts[i], size);
    }
    return ColumnArray::create(std::move(gathered), std::move(offsets_col));
}

bool RecordBatchDecoder::isSizeDeterminedSubtree(const ArrowField & field) const
{
    size_t node_offset = 0;
    return isBufferlessSubtree(field) && !bufferlessSubtreeDeclaresNulls(field, node_offset);
}

bool RecordBatchDecoder::bufferlessSubtreeDeclaresNulls(const ArrowField & field, size_t & node_offset) const
{
    const flatbuf::FieldNode & node = peekNode(node_offset);
    ++node_offset;
    /// A `null` array reports every row as null: that is its content, not validity data.
    if (field.type.kind == TypeKind::Null)
        return false;
    if (node.null_count() != 0)
        return true;
    for (const ArrowField & child : field.type.children)
        if (bufferlessSubtreeDeclaresNulls(child, node_offset))
            return true;
    return false;
}

ColumnPtr RecordBatchDecoder::buildSizeDeterminedColumn(
    const ArrowField & field, size_t rows, const DataTypePtr & target_hint, const String & path, size_t list_depth)
{
    /// No buffer bounds `rows`: keep its 8-byte offsets an octave below the allocator's ceiling, as for the decompressed body.
    if (requiredBytes(rows, sizeof(UInt64)) >= 1ULL << 62)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC field '{}' declares {} rows, too many to allocate", field.name, rows);

    /// The caller has validated the node's length and that it declares no nulls; the length only fixes what
    /// the children must declare.
    const size_t declared_rows = static_cast<size_t>(nextNode().length());
    const ArrowType & type = field.type;
    if (type.kind == TypeKind::Null)
        return ColumnNullable::create(ColumnNothing::create(rows), ColumnUInt8::create(rows, UInt8{1}));

    /// Constant roots bypass the layout pass, so this traversal validates child lengths while
    /// consuming each struct or fixed-size-list node's validity slot and children.
    nextBuffer();
    const DataTypePtr effective_hint = resolveTargetHint(target_hint, path, list_depth);
    ColumnPtr inner;
    if (type.kind == TypeKind::FixedSizeList)
    {
        const size_t declared_child = fixedSizeListChildRows(type, declared_rows);
        const size_t list_size = static_cast<size_t>(type.list_size);
        expectNextNodeLength(declared_child, "fixed-size-list child");
        ColumnPtr child = buildSizeDeterminedColumn(
            type.children.at(0), fixedSizeListChildRows(type, rows), arrayElementHint(effective_hint), path, list_depth + 1);
        auto offsets_col = ColumnUInt64::create(rows);
        auto & offs = offsets_col->getData();
        for (size_t i = 0; i < rows; ++i)
            offs[i] = (i + 1) * list_size;
        inner = ColumnArray::create(child, std::move(offsets_col));
    }
    else
    {
        Columns elements;
        elements.reserve(type.children.size());
        const DataTypes hints = structFieldHints(effective_hint, type, settings.arrow.case_insensitive_column_matching);
        for (size_t i = 0; i < type.children.size(); ++i)
        {
            const ArrowField & child = type.children[i];
            expectNextNodeLength(declared_rows, fmt::format("struct field '{}'", child.name));
            elements.push_back(buildSizeDeterminedColumn(
                child, rows, hints[i], structFieldPath(path, type, i), list_depth));
        }
        inner = type.children.empty() ? ColumnTuple::create(rows) : ColumnTuple::create(elements);
    }
    /// Every row is valid: the same wrapper decision as `decodeField`, with an all-zero null map.
    if (wrapsInNullable(field, *inner, effective_hint, path))
        return ColumnNullable::create(inner, ColumnUInt8::create(rows, UInt8{0}));
    return inner;
}

ColumnPtr RecordBatchDecoder::decodeDictionary(
    const ArrowField & field, size_t rows, bool allow_low_cardinality, const std::optional<NullMapView> & invisible_rows,
    const DictionaryUse & use)
{
    const Slice indices_slice = nextBuffer();
    const DictionaryRegistry::Dictionary & dictionary = registry.get(field.dictionary->id, use);
    const size_t dictionary_size = dictionary.size();

    const int bits = field.dictionary->index_bit_width;
    const bool index_is_signed = field.dictionary->index_is_signed;

    VectorWithMemoryTracking<FieldDictionaryValues> segments;
    segments.reserve(dictionary.segments.size());
    for (const auto & segment : dictionary.segments)
        segments.push_back(dictionaryValuesFor(field, segment));

    const DataTypePtr & value_type = segments.front().type;
    const IColumn * first_column = segments.front().column.get();
    if (const auto * constant = typeid_cast<const ColumnConst *>(first_column))
        first_column = &constant->getDataColumn();
    MutableColumnPtr keys = first_column->cloneEmpty();
    VectorWithMemoryTracking<size_t> key_starts;
    key_starts.reserve(segments.size());
    bool has_constant_segments = false;
    for (const auto & segment : segments)
    {
        key_starts.push_back(keys->size());
        const IColumn * values = segment.column.get();
        if (const auto * constant = typeid_cast<const ColumnConst *>(values))
        {
            values = &constant->getDataColumn();
            has_constant_segments = true;
        }
        keys->insertRangeFrom(*values, 0, values->size());
    }
    const size_t default_key_index = keys->size();
    if (invisible_rows)
        keys->insertDefault();

    /// Ordinary dictionaries have one segment whose indexes address the keys directly. Constant segments
    /// contribute one physical key each and require translating their logical index ranges.
    auto indexes = ColumnUInt64::create(rows);
    auto & index_data = indexes->getData();
    for (size_t row = 0; row < rows; ++row)
    {
        if (isInvisible(invisible_rows, row))
        {
            index_data[row] = default_key_index;
            continue;
        }
        /// Invisible rows have undefined index bytes. Visible signed indexes must be non-negative before
        /// they are widened and checked against the dictionary's logical size.
        Int64 index = 0;
        switch (bits)
        {
            case 8: index = index_is_signed ? Int64(reinterpret_cast<const int8_t *>(indices_slice.ptr)[row])
                                           : Int64(reinterpret_cast<const uint8_t *>(indices_slice.ptr)[row]); break;
            case 16: index = index_is_signed ? Int64(reinterpret_cast<const Int16 *>(indices_slice.ptr)[row])
                                            : Int64(reinterpret_cast<const UInt16 *>(indices_slice.ptr)[row]); break;
            case 32: index = index_is_signed ? Int64(reinterpret_cast<const Int32 *>(indices_slice.ptr)[row])
                                            : Int64(reinterpret_cast<const UInt32 *>(indices_slice.ptr)[row]); break;
            case 64: index = reinterpret_cast<const Int64 *>(indices_slice.ptr)[row]; break;
            default: UNREACHABLE();
        }
        if (index < 0 || static_cast<UInt64>(index) >= dictionary_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC dictionary index {} out of range (size {})", index, dictionary_size);

        const size_t segment_index = has_constant_segments
            ? static_cast<size_t>(std::upper_bound(dictionary.offsets.begin(), dictionary.offsets.end(), static_cast<size_t>(index))
                - dictionary.offsets.begin())
            : 0;
        const size_t segment_start = segment_index == 0 ? 0 : dictionary.offsets[static_cast<ssize_t>(segment_index) - 1];
        const size_t index_in_segment = static_cast<size_t>(index) - segment_start;
        const FieldDictionaryValues & segment = segments[segment_index];
        if (segment.null_entries && segment.null_entries->getUInt(index_in_segment))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC field '{}' is declared non-nullable but its row {} references null dictionary entry {}",
                field.name, row, index);

        index_data[row] = has_constant_segments
            ? key_starts[segment_index] + (isColumnConst(*segment.column) ? 0 : index_in_segment)
            : static_cast<size_t>(index);
    }

    /// Top-level dictionary fields use `LowCardinality` when the value type supports it. Nested fields
    /// and other value types gather the same compact keys into a plain column.
    if (allow_low_cardinality && value_type->canBeInsideLowCardinality())
    {
        auto low_cardinality_type = make_intrusive<DataTypeLowCardinality>(value_type);
        auto column = low_cardinality_type->createColumn();
        assert_cast<ColumnLowCardinality &>(*column).insertRangeFromDictionaryEncodedColumn(*keys, *indexes);
        return column;
    }
    return keys->index(*indexes, 0);
}

namespace
{

ColumnPtr convertUnionChild(const ColumnPtr & column, const DataTypePtr & from, const DataTypePtr & to)
{
    if (const auto * fixed = typeid_cast<const ColumnFixedString *>(column.get()))
        if (MutableColumnPtr raw = reinterpretFixedStringLeaf(*fixed, to))
            return raw;
    return castColumn({column, from, ""}, to);
}

}

ColumnPtr RecordBatchDecoder::decodeUnion(const ArrowField & field, size_t rows, const std::optional<NullMapView> & invisible_rows)
{
    const ArrowType & type = field.type;
    const bool dense = type.union_mode == flatbuf::UnionMode_Dense;

    /// A union has no validity buffer: a types buffer (int8), and for dense unions an offsets buffer (int32).
    const Slice type_ids_slice = nextBuffer();
    const auto * type_ids = reinterpret_cast<const int8_t *>(type_ids_slice.ptr);

    const Int32 * value_offsets = nullptr;
    if (dense)
    {
        const Slice offsets_slice = nextBuffer();
        value_offsets = reinterpret_cast<const Int32 *>(offsets_slice.ptr);
    }

    /// Decode children. Arrow `null`-typed children are the ClickHouse NULL placeholder: they carry a
    /// FieldNode but no buffers and contribute no Variant element. The rest become Variant elements.
    Columns variant_columns;
    DataTypes variant_types;
    /// Per Variant element: the child's own null map (null when it declares no nulls), kept apart from the
    /// element column because `ColumnVariant` elements cannot be Nullable and Array/Map/Tuple columns carry
    /// no null map of their own, so a selected null value can still become a `Variant` NULL below. A
    /// size-determined dense child holds only the selected values, in row order, and `next_row` walks them.
    struct ChildState
    {
        ColumnUInt8::Ptr null_map;
        bool size_determined;
        size_t next_row = 0;
    };
    VectorWithMemoryTracking<ChildState> child_states;
    /// Maps an Arrow union type id to a local Variant element index, or -1 for the NULL placeholder.
    UnorderedMapWithMemoryTracking<int, int> type_id_to_local;
    /// Whether every dense child holds exactly the values its rows select, each once and in row order.
    bool dense_slots_in_row_order = true;
    /// No requested type reaches a child, as `fieldToCHType` declares the children below. The requested type
    /// of the union does not say which child it describes, and the children restart the dotted path, so a
    /// name looked up from it would belong to an unrelated column of the header.
    const bool outer_below_union = decoding_below_union;
    decoding_below_union = true;
    SCOPE_EXIT({ decoding_below_union = outer_below_union; });
    for (size_t child_idx = 0; child_idx < type.children.size(); ++child_idx)
    {
        const ArrowField & child = type.children[child_idx];
        const int tid = child_idx < type.union_type_ids.size()
            ? type.union_type_ids[child_idx] : static_cast<int>(child_idx);

        if (child.type.kind == TypeKind::Null)
        {
            nextNode(); /// consume the placeholder node; the null type has no buffers
            type_id_to_local[tid] = -1;
            continue;
        }

        /// A dense child may declare more rows than the union selects. A buffer-less child has no buffer
        /// whose size could bound that count, so it is built from the selected rows alone, in row order.
        /// Any other child's declared length is backed by a buffer the subtree validation of
        /// `decodeBatchColumn` has already checked, so it keeps its declared layout under a visibility
        /// mask: a slot holds a meaningful value only when a visible row's type id selects it — other
        /// slots hold undefined bytes per the Arrow spec, even in a file without nulls — so value decoding
        /// must skip them.
        const size_t child_rows = peekNodeRows();
        const bool size_determined = dense && isSizeDeterminedSubtree(child);
        InvisibleRowsMask child_invisible;
        if (!size_determined)
            child_invisible.resize_fill(child_rows, 1);
        size_t selected_rows = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            if (type_ids[row] != tid || isInvisible(invisible_rows, row))
                continue;

            const Int64 target = dense ? Int64(value_offsets[row]) : Int64(row);
            if (dense && (target < 0 || static_cast<size_t>(target) >= child_rows))
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow dense union offset {} out of range", target);
            if (dense && !size_determined)
                dense_slots_in_row_order &= static_cast<size_t>(target) == selected_rows;
            ++selected_rows;
            if (!size_determined)
                child_invisible[static_cast<size_t>(target)] = 0;
        }
        if (dense && !size_determined)
            dense_slots_in_row_order &= selected_rows == child_rows;

        ColumnUInt8::Ptr child_null_map;
        ColumnPtr child_column = size_determined
            ? buildSizeDeterminedColumn(child, selected_rows, /*target_hint=*/nullptr, /*path=*/{}, /*list_depth=*/0)
            : decodeField(
                child, /*allow_low_cardinality=*/false, /*target_hint=*/nullptr, /*path=*/{}, /*list_depth=*/0,
                child_invisible, &child_null_map);
        DataTypePtr child_type = fieldToCHType(child, settings, /*make_nullable=*/false, /*allow_null_type=*/true);
        /// The decoded null map survives even when a complex child cannot retain its outer wrapper.
        /// A nullable dictionary result also includes nulls contributed by dictionary entries.
        if (child_column->isNullable())
        {
            const auto & nullable = assert_cast<const ColumnNullable &>(*child_column);
            if (const auto * map = nullable.tryGetNullMapColumn())
                child_null_map = map->getPtr();
            else
                child_null_map = nullptr;
            child_column = nullable.getNestedColumnPtr();
        }
        type_id_to_local[tid] = static_cast<int>(variant_columns.size());
        variant_columns.push_back(std::move(child_column));
        variant_types.push_back(removeNullable(child_type));
        child_states.push_back({std::move(child_null_map), size_determined});
    }

    /// The Variant's global discriminator order is defined by sorting element type names; build the
    /// local (child) -> global mapping accordingly.
    /// Children that infer one type are told apart as the schema tells them apart, see `unionElementTypes`.
    const DataTypes element_types = unionElementTypes(type, settings, /*allow_null_type=*/true);
    chassert(element_types.size() == variant_types.size());
    const auto converted = [&](size_t l) { return element_types[l]->getName() != variant_types[l]->getName(); };
    auto variant_data_type = make_intrusive<DataTypeVariant>(element_types);
    /// `DataTypeVariant` deduplicates its element types by name, but the decoder keeps one local column
    /// per Arrow union child. If two children map to the same ClickHouse type, the locals would both point
    /// at a single global discriminator, producing a `ColumnVariant` whose physical layout does not match
    /// its declared type. Reject such a union rather than build an inconsistent column.
    if (variant_data_type->getVariants().size() != element_types.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC union has multiple children mapping to the same ClickHouse type, which Variant cannot represent");
    UnorderedMapWithMemoryTracking<String, ColumnVariant::Discriminator> name_to_global;
    for (size_t g = 0; g < variant_data_type->getVariants().size(); ++g)
        name_to_global[variant_data_type->getVariants()[g]->getName()] = static_cast<ColumnVariant::Discriminator>(g);
    VectorWithMemoryTracking<ColumnVariant::Discriminator> local_to_global(variant_columns.size());
    for (size_t l = 0; l < element_types.size(); ++l)
        local_to_global[l] = name_to_global[element_types[l]->getName()];

    auto local_discriminators = ColumnVariant::ColumnDiscriminators::create(rows);
    auto offsets = ColumnVariant::ColumnOffsets::create(rows);
    auto & discr_data = local_discriminators->getData();
    auto & off_data = offsets->getData();

    /// `ColumnVariant` requires each element column to hold exactly the values of the rows selecting it, in
    /// row order. Sparse children hold a value for every union row, dense children may retain unselected
    /// values after slicing or select values out of order or more than once, and a selected null value
    /// becomes a `Variant` NULL that leaves the value unreferenced. In all these cases the selected values
    /// are gathered into compact element columns. So are the children converted to their alternative, which
    /// must not see the undefined bytes of an unselected value.
    bool any_converted = false;
    for (size_t l = 0; l < element_types.size(); ++l)
        any_converted |= converted(l);
    const bool compact_children = !dense || invisible_rows || !dense_slots_in_row_order || any_converted
        || std::ranges::any_of(child_states, [](const ChildState & state) { return state.null_map != nullptr; });
    MutableColumns compact;
    if (compact_children)
    {
        compact.reserve(variant_columns.size());
        for (const auto & col : variant_columns)
            compact.push_back(col->cloneEmpty());
    }

    /// The row shape shared by every NULL outcome: invisible row, NULL-placeholder child, null child value.
    auto emit_null_row = [&](size_t row)
    {
        discr_data[row] = ColumnVariant::NULL_DISCRIMINATOR;
        off_data[row] = 0;
    };

    for (size_t row = 0; row < rows; ++row)
    {
        /// The type-id (and, for dense unions, offset) bytes of a row that is invisible at an ancestor
        /// level are undefined per the Arrow spec; represent the row as a Variant NULL without
        /// interpreting them.
        if (isInvisible(invisible_rows, row))
        {
            emit_null_row(row);
            continue;
        }
        auto local_it = type_id_to_local.find(type_ids[row]);
        if (local_it == type_id_to_local.end())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow union row references unknown type id {}", type_ids[row]);
        const int local = local_it->second;
        if (local < 0)
        {
            emit_null_row(row);
            continue;
        }
        /// The child row this row's value lives in: the next selected value of a size-determined child,
        /// the offsets-referenced row of another dense child, the row itself in the sparse layout.
        ChildState & child_state = child_states[local];
        const size_t src = child_state.size_determined
            ? child_state.next_row
            : (dense ? static_cast<size_t>(value_offsets[row]) : row);
        if (child_state.size_determined)
            ++child_state.next_row;
        /// A referenced null value in a nullable child becomes a `Variant` NULL.
        if (child_state.null_map && child_state.null_map->getData()[src])
        {
            emit_null_row(row);
            continue;
        }
        discr_data[row] = static_cast<ColumnVariant::Discriminator>(local);
        if (compact_children)
        {
            off_data[row] = static_cast<ColumnVariant::Offset>(compact[local]->size());
            compact[local]->insertFrom(*variant_columns[local], src);
        }
        else
            off_data[row] = static_cast<ColumnVariant::Offset>(src);
    }

    if (compact_children)
    {
        for (size_t l = 0; l < compact.size(); ++l)
            if (converted(l))
                compact[l] = IColumn::mutate(convertUnionChild(std::move(compact[l]), variant_types[l], element_types[l]));
        return ColumnVariant::create(
            std::move(local_discriminators), std::move(offsets), std::move(compact), local_to_global);
    }
    return ColumnVariant::create(
        std::move(local_discriminators), std::move(offsets), Columns(variant_columns), local_to_global);
}

ColumnPtr RecordBatchDecoder::decodeField(
    const ArrowField & field, bool allow_low_cardinality, const DataTypePtr & target_hint, const String & path,
    size_t list_depth, const std::optional<NullMapView> & invisible_rows, ColumnUInt8::Ptr * decoded_null_map)
{
    if (decoded_null_map)
        *decoded_null_map = nullptr;

    const flatbuf::FieldNode & node = nextNode();
    const size_t rows = static_cast<size_t>(node.length());

    /// Dictionary fields store index validity and indices here; their value layout is in `DictionaryBatch`.
    /// The value-type branches apply only to fields whose values are inline.
    const bool is_dictionary = field.dictionary.has_value();

    /// Unions have no validity buffer; handle them before consuming one.
    if (!is_dictionary && field.type.kind == TypeKind::Union)
    {
        /// Union nulls use an explicit `null` child, so the `FieldNode` must declare zero nulls.
        /// Inherited invisible rows still propagate through the selected children in `decodeUnion`.
        if (node.null_count() != 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC Union field '{}' has no validity bitmap but its FieldNode reports {} nulls",
                field.name, node.null_count());
        return decodeUnion(field, rows, invisible_rows);
    }

    /// A run-end-encoded field has no buffers either: its nulls are the nulls of its values.
    if (!is_dictionary && field.type.kind == TypeKind::RunEndEncoded)
    {
        if (node.null_count() != 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC RunEndEncoded field '{}' has no validity bitmap but its FieldNode reports {} nulls",
                field.name, node.null_count());
        return decodeRunEndEncoded(field, rows, target_hint, path, list_depth, invisible_rows, decoded_null_map);
    }

    /// An Arrow `null` field has no buffers and maps to an all-null `Nullable(Nothing)` column.
    if (!is_dictionary && field.type.kind == TypeKind::Null)
    {
        ColumnUInt8::Ptr null_map = ColumnUInt8::create(rows, UInt8{1});
        if (decoded_null_map)
            *decoded_null_map = null_map;
        return ColumnNullable::create(ColumnNothing::create(rows), null_map);
    }

    /// Every nullable-capable node carries a validity buffer slot first, then its value buffers.
    const Slice validity = nextBuffer();

    /// A non-nullable field must declare a zero null count.
    if (!field.nullable && node.null_count() != 0)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC field '{}' is declared non-nullable but its FieldNode reports {} nulls",
            field.name, node.null_count());

    /// Null rows have undefined value bytes and join the inherited invisible rows before value decoding.
    ColumnUInt8::Ptr own_null_map;
    InvisibleRowsMask composed_invisible;
    std::optional<NullMapView> effective_invisible = invisible_rows;
    if (node.null_count() != 0)
    {
        own_null_map = buildNullMap(validity, rows, node.null_count());
        effective_invisible = unionNullMaps(own_null_map->getData(), invisible_rows, composed_invisible);
        if (decoded_null_map)
            *decoded_null_map = own_null_map;
    }

    /// Dictionary values come from separate batches; `effective_invisible` controls index visibility.
    if (field.dictionary)
        return decodeDictionary(field, rows, allow_low_cardinality, effective_invisible, dictionaryUse(target_hint, path, list_depth));

    ColumnPtr inner = decodeInner(field, rows, target_hint, path, list_depth, effective_invisible);
    if (wrapsInNullable(field, *inner, resolveTargetHint(target_hint, path, list_depth), path))
    {
        ColumnUInt8::Ptr null_map = own_null_map ? own_null_map : buildNullMap(validity, rows, node.null_count());
        return ColumnNullable::create(inner, null_map);
    }
    return inner;
}

ColumnPtr RecordBatchDecoder::decodeRunEndEncoded(
    const ArrowField & field, size_t rows, const DataTypePtr & target_hint, const String & path, size_t list_depth,
    const std::optional<NullMapView> & invisible_rows, ColumnUInt8::Ptr * decoded_null_map)
{
    const ArrowField & run_ends_field = field.type.children.at(0);
    const ArrowField & values_field = field.type.children.at(1);

    /// The run ends are an integer child (checked when the schema is parsed) without nulls. Run `k` covers the rows
    /// from the end of run `k - 1` up to `run_ends[k]` (exclusive); the run ends must be positive, strictly
    /// increasing and cover every row.
    const size_t runs = peekNodeRows();
    checkRowCountWithinBody(runs, "run-end-encoded run ends");
    ColumnPtr run_ends = decodeField(
        run_ends_field, /*allow_low_cardinality=*/false, /*target_hint=*/nullptr, childPath(path, run_ends_field.name),
        list_depth, /*invisible_rows=*/std::nullopt);
    if (const auto * nullable = typeid_cast<const ColumnNullable *>(run_ends.get()))
    {
        auto run_ends_null_map = nullable->tryGetNullMapData();
        if (run_ends_null_map && std::ranges::find(*run_ends_null_map, UInt8{1}) != run_ends_null_map->end())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC RunEndEncoded field '{}' has null run ends", field.name);
        run_ends = nullable->getNestedColumnPtr();
    }
    Int64 previous_end = 0;
    for (size_t run = 0; run < runs; ++run)
    {
        const Int64 end = run_ends->getInt(run);
        if (end <= previous_end)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC RunEndEncoded field '{}' has run end {} after {}: run ends must be positive and strictly increasing",
                field.name, end, previous_end);
        previous_end = end;
    }
    if (static_cast<UInt64>(previous_end) < rows)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC RunEndEncoded field '{}' has {} rows but its runs cover only {}", field.name, rows, previous_end);

    /// Map every visible row to its run. A run is invisible (its value bytes are undefined) when all of its rows are, or
    /// when it is past the last row. An invisible row decodes as the default, like a row of an unencoded field, even
    /// when it shares its run with visible rows: it indexes a default value appended after the runs.
    auto indexes = ColumnUInt64::create(rows);
    auto & index_data = indexes->getData();
    InvisibleRowsMask runs_invisible(runs, 1);
    bool has_invisible_rows = false;
    size_t row = 0;
    for (size_t run = 0; run < runs && row < rows; ++run)
    {
        const UInt64 end = static_cast<UInt64>(run_ends->getInt(run));
        for (; row < rows && row < end; ++row)
        {
            if (isInvisible(invisible_rows, row))
            {
                index_data[row] = runs;
                has_invisible_rows = true;
            }
            else
            {
                index_data[row] = run;
                runs_invisible[run] = 0;
            }
        }
    }
    std::optional<InvisibleRowsMask> values_invisible;
    if (std::ranges::find(runs_invisible, UInt8{1}) != runs_invisible.end())
        values_invisible = std::move(runs_invisible);

    /// The values hold one value per run and are decoded like the field itself: same hint, path and list depth.
    /// Dictionary-encoded values are materialized, as for a nested dictionary, which matches `fieldToCHType`.
    /// The values' null map is expanded with the same indexes: a `List`, `Map` or `Struct` value column can't carry it
    /// in a `Nullable` wrapper, but a caller such as `decodeUnion` still needs it.
    expectNextNodeLength(runs, "run-end-encoded values");
    ColumnUInt8::Ptr values_null_map;
    ColumnPtr values = decodeField(
        values_field, /*allow_low_cardinality=*/false, target_hint, path, list_depth, maskView(values_invisible),
        &values_null_map);
    if (has_invisible_rows)
    {
        /// The default of an invisible row is not null, as in `defaultInvisibleFixed`, unless the values are of the
        /// `Null` type; neither are the elements of a struct default (see `clearLastDefaultNulls`).
        auto extended_values = IColumn::mutate(std::move(values));
        extended_values->insertDefault();
        const bool default_is_null = clearLastDefaultNulls(*extended_values);
        values = std::move(extended_values);
        if (values_null_map)
        {
            auto extended_null_map = ColumnUInt8::create();
            const auto & old_null_map = values_null_map->getData();
            extended_null_map->getData().assign(old_null_map.begin(), old_null_map.end());
            extended_null_map->getData().push_back(default_is_null);
            values_null_map = std::move(extended_null_map);
        }
    }
    if (decoded_null_map && values_null_map)
        *decoded_null_map = assert_cast<const ColumnUInt8 &>(*values_null_map->index(*indexes, 0)).getPtr();
    return values->index(*indexes, 0);
}

bool wrapsInNullable(
    const ArrowField & field, const IColumn & inner, const DataTypePtr & effective_hint, const String & path,
    const RequestedTypes * types, const FormatSettings & settings)
{
    if (!field.nullable || !inner.canBeInsideNullable())
        return false;
    /// A DAY_TIME or MONTH_DAY_NANO interval is also a `Tuple` (see `fieldToCHType`), with the same rule.
    const bool is_tuple = field.type.kind == TypeKind::Struct
        || (field.type.kind == TypeKind::Interval && field.type.unit != flatbuf::IntervalUnit_YEAR_MONTH);
    if (!is_tuple || settings.schema_inference_allow_nullable_tuple_type)
        return true;
    if (effective_hint && (effective_hint->isNullable() || effective_hint->isLowCardinalityNullable()
            || isTuple(stripHint(effective_hint))))
        return true;
    /// Such a null map only tells the hidden rows to the post-decode conversion. It must not change the nulls of
    /// the subcolumns taken from the struct, so the reader drops it afterwards (see `collectVisibilityOnlyStructs`).
    return keepsNullMapOnlyForConversion(field, effective_hint, path, types, settings);
}

bool keepsNullMapOnlyForConversion(
    const ArrowField & field, const DataTypePtr & effective_hint, const String & path, const RequestedTypes * types,
    const FormatSettings & settings)
{
    /// The null map is asked for (see `wrapsInNullable`).
    if (field.type.kind != TypeKind::Struct || settings.schema_inference_allow_nullable_tuple_type)
        return false;
    if (effective_hint && (effective_hint->isNullable() || effective_hint->isLowCardinalityNullable()
            || isTuple(stripHint(effective_hint))))
        return false;
    /// The leaves of a struct that is decoded for several requested columns, or that carries a requested
    /// subcolumn together with a column enclosing it, keep their bytes for the post-decode conversion, which
    /// must see the rows hidden by the struct's nulls. This holds also when the struct is itself the inner
    /// request (`t Tuple(u String), t.u Tuple(s IPv6)`), a map entry (`t.values`, `t.key_1`), or a name
    /// requested several times with different types.
    return carriesNestedRequests(path, types) || isSharedWithRawByteRequest(path, types);
}

bool RecordBatchDecoder::wrapsInNullable(
    const ArrowField & field, const IColumn & inner, const DataTypePtr & effective_hint, const String & path) const
{
    return ArrowIPC::wrapsInNullable(field, inner, effective_hint, path, decoding_below_union ? nullptr : target_types, settings);
}

bool RecordBatchDecoder::keepsNullMapOnlyForConversion(
    const ArrowField & field, const DataTypePtr & effective_hint, const String & path, const RequestedTypes * types) const
{
    return ArrowIPC::keepsNullMapOnlyForConversion(field, effective_hint, path, types, settings);
}

void RecordBatchDecoder::advanceField(const ArrowField & field, bool validate_lengths)
{
    const auto & node = nextNode();
    if (validate_lengths && node.length() < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC field node has a negative length {}", node.length());
    /// Unions and run-end-encoded fields have no validity bitmap: `decodeField` rejects their nulls.
    if (validate_lengths && !field.nullable && node.null_count() != 0
        && (field.dictionary || (field.type.kind != TypeKind::Union && field.type.kind != TypeKind::RunEndEncoded)))
        undeclared_null_fields.insert(&field);
    const size_t rows = validate_lengths ? static_cast<size_t>(node.length()) : 0;

    auto consume_buffer = [&](size_t count, size_t width, const char * what, ByteSwap swap = ByteSwap::Elements)
    {
        const Slice buffer = nextBuffer();
        if (validate_lengths)
            checkBufferSize(buffer, requiredBytes(count, width), what);
        if (swap_bytes)
            swapBytes(buffer, width, swap);
    };
    auto consume_validity = [&]
    {
        const Slice validity = nextBuffer();
        if (validate_lengths && node.null_count() != 0)
        {
            if (validity.length == 0)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC field declares a null count of {} but omits the validity bitmap", node.null_count());
            checkBufferSize(validity, (rows + 7) / 8, "validity");
        }
    };

    /// Dictionary fields contain indices here; their value layout belongs to a separate batch.
    if (field.dictionary)
    {
        consume_validity();
        const size_t width = validate_lengths || swap_bytes ? dictionaryIndexByteWidth(field.dictionary->index_bit_width) : 0;
        consume_buffer(rows, width, "dictionary indices");
        return;
    }

    const auto & type = field.type;
    if (type.kind == TypeKind::Union)
    {
        const bool dense = type.union_mode == flatbuf::UnionMode_Dense;
        consume_buffer(rows, 1, "union type ids");
        if (dense)
            consume_buffer(rows, sizeof(Int32), "union offsets");
        for (const ArrowField & child : type.children)
        {
            if (child.type.kind == TypeKind::Null)
                nextNode();
            else
            {
                if (validate_lengths && !dense)
                    expectNextNodeLength(rows, fmt::format("sparse union child '{}'", child.name));
                advanceField(child, validate_lengths);
            }
        }
        return;
    }

    /// `Null` and `RunEndEncoded` fields have no validity buffer of their own.
    if (type.kind == TypeKind::Null)
        return;
    if (type.kind == TypeKind::RunEndEncoded)
    {
        for (const ArrowField & child : type.children)
            advanceField(child, validate_lengths);
        return;
    }

    consume_validity();

    switch (type.kind)
    {
        case TypeKind::Int:
            consume_buffer(rows, type.bit_width / 8, "values");
            break;
        case TypeKind::FloatingPoint:
        {
            const size_t width = type.float_precision == flatbuf::Precision_DOUBLE ? sizeof(Float64)
                : type.float_precision == flatbuf::Precision_SINGLE ? sizeof(Float32) : sizeof(UInt16);
            consume_buffer(rows, width, "values");
            break;
        }
        case TypeKind::Bool:
            consume_buffer((rows + 7) / 8, 1, "bool");
            break;
        case TypeKind::Decimal:
            consume_buffer(rows, type.decimal_bit_width / 8, "values");
            break;
        case TypeKind::Date:
            consume_buffer(rows, type.unit == flatbuf::DateUnit_DAY ? sizeof(Int32) : sizeof(Int64), "values");
            break;
        case TypeKind::Time:
            consume_buffer(rows, type.time_bit_width / 8, "values");
            break;
        case TypeKind::Timestamp:
        case TypeKind::Duration:
            consume_buffer(rows, sizeof(Int64), "values");
            break;
        case TypeKind::Interval:
        {
            const size_t width = type.unit == flatbuf::IntervalUnit_YEAR_MONTH ? 4
                : type.unit == flatbuf::IntervalUnit_DAY_TIME ? 8 : 16;
            const ByteSwap swap = type.unit == flatbuf::IntervalUnit_YEAR_MONTH ? ByteSwap::Elements
                : type.unit == flatbuf::IntervalUnit_DAY_TIME ? ByteSwap::Int32Elements : ByteSwap::MonthDayNano;
            consume_buffer(rows, width, "interval", swap);
            break;
        }
        case TypeKind::FixedSizeBinary:
            consume_buffer(rows, type.byte_width, "fixed_size_binary", ByteSwap::None);
            break;
        case TypeKind::Utf8:
        case TypeKind::LargeUtf8:
        case TypeKind::Binary:
        case TypeKind::LargeBinary:
        {
            const bool large = type.kind == TypeKind::LargeUtf8 || type.kind == TypeKind::LargeBinary;
            consume_buffer(rows ? rows + 1 : 0, large ? sizeof(Int64) : sizeof(Int32), "offsets");
            nextBuffer();
            break;
        }
        case TypeKind::BinaryView:
        case TypeKind::Utf8View:
        {
            consume_buffer(rows, 16, "binary view", ByteSwap::BinaryView);
            const Int64 num_data = variadic_index < variadic_counts.size() ? variadic_counts[variadic_index] : 0;
            ++variadic_index;
            if (validate_lengths && static_cast<size_t>(num_data) > buffer_slices.size() - buffer_index)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC binary view column declares {} data buffers but only {} remain",
                    num_data, buffer_slices.size() - buffer_index);
            for (Int64 i = 0; i < num_data; ++i)
                nextBuffer();
            break;
        }
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::Map:
            consume_buffer(rows ? rows + 1 : 0, type.kind == TypeKind::LargeList ? sizeof(Int64) : sizeof(Int32), "offsets");
            advanceField(type.children.at(0), validate_lengths);
            break;
        case TypeKind::FixedSizeList:
            if (validate_lengths)
                expectNextNodeLength(fixedSizeListChildRows(type, rows), "fixed-size-list child");
            advanceField(type.children.at(0), validate_lengths);
            break;
        case TypeKind::ListView:
        case TypeKind::LargeListView:
        {
            /// One offset and one size per row (no trailing offset); the child length is checked against the
            /// referenced ranges when the column is decoded.
            const size_t width = type.kind == TypeKind::LargeListView ? sizeof(Int64) : sizeof(Int32);
            consume_buffer(rows, width, "list view offsets");
            consume_buffer(rows, width, "list view sizes");
            advanceField(type.children.at(0), validate_lengths);
            break;
        }
        case TypeKind::Struct:
            for (const ArrowField & child : type.children)
            {
                if (validate_lengths)
                    expectNextNodeLength(rows, fmt::format("struct field '{}'", child.name));
                advanceField(child, validate_lengths);
            }
            break;
        case TypeKind::Null:
        case TypeKind::Union:
        case TypeKind::RunEndEncoded:
            break; /// These layouts are handled before the validity buffer.
        case TypeKind::Unsupported:
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Native Arrow IPC reader cannot skip the unsupported Arrow type {} of field '{}'",
                type.unsupported_type_name, field.name);
    }
}

void RecordBatchDecoder::convertBuffersToNativeEndian(const ArrowField * fields, size_t count)
{
    swap_bytes = true;
    SCOPE_EXIT({ swap_bytes = false; });
    for (size_t i = 0; i < count; ++i)
        advanceField(fields[i]);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
}

RecordBatchDecoder::DecodedColumns RecordBatchDecoder::decodeBatch(
    const flatbuf::RecordBatch & batch, const PODArray<char> & body,
    const UnorderedSetWithMemoryTracking<String> * keep_top_level_fields,
    const RequestedTypes * target_types_,
    const VectorWithMemoryTracking<char> * reachable_buffers)
{
    beginBatch(batch, body, reachable_buffers, target_types_);
    if (!schema.isNativeEndian())
        convertBuffersToNativeEndian(schema.fields.data(), schema.fields.size());

    DecodedColumns result;
    result.reserve(schema.fields.size());
    for (const ArrowField & field : schema.fields)
    {
        expectNextNodeLength(static_cast<size_t>(batch.length()), fmt::format("column '{}'", field.name));
        if (keep_top_level_fields && !keep_top_level_fields->contains(normalizedName(field.name)))
        {
            /// Skip unrequested values after validating the column's root row count.
            advanceField(field);
            continue;
        }
        /// The field name seeds the requested-type lookup in `target_types`.
        /// Nested fields derive their hints through `decodeField` and `decodeInner`.
        result.push_back(
            decodeBatchColumn(field, /*target_hint=*/nullptr, field.name, /*list_depth=*/0, /*read_undeclared_nulls=*/true));
    }

    finishBatch();
    return result;
}

DictionaryRegistry::Values RecordBatchDecoder::decodeDictionaryValues(
    const flatbuf::RecordBatch & batch, const PODArray<char> & body, const ArrowField & value_field, const DictionaryUse & use,
    const RequestedTypes * target_types_)
{
    beginBatch(batch, body, /*reachable_buffers=*/nullptr, target_types_);
    if (!schema.isNativeEndian())
        convertBuffersToNativeEndian(&value_field, 1);
    expectNextNodeLength(static_cast<size_t>(batch.length()), fmt::format("column '{}'", value_field.name));
    /// The values decode as a field with this use would decode them inline.
    decoding_below_union = use.position.below_union;
    SCOPE_EXIT({ decoding_below_union = false; });
    ColumnUInt8::Ptr null_map;
    /// Values of delta batches are merged into one column, so their types must not depend on each batch's nulls.
    DecodedColumn values = decodeBatchColumn(
        value_field, use.hint, use.position.path, use.position.list_depth, /*read_undeclared_nulls=*/false, &null_map);
    finishBatch();
    ColumnPtr dictionary_null_map = std::move(null_map);
    if (dictionary_null_map && isColumnConst(*values.column))
        dictionary_null_map = ColumnConst::create(dictionary_null_map, values.column->size());
    return {std::move(values.column), std::move(values.type), std::move(dictionary_null_map)};
}

void RecordBatchDecoder::beginBatch(
    const flatbuf::RecordBatch & batch, const PODArray<char> & body,
    const VectorWithMemoryTracking<char> * reachable_buffers,
    const RequestedTypes * target_types_)
{
    if (batch.length() < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has a negative length {}", batch.length());

    target_types = target_types_;
    setBatchNodes(&batch);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
    variadic_counts.clear();
    if (const auto * counts = batch.variadicBufferCounts())
    {
        for (Int64 c : *counts)
        {
            /// Untrusted IPC metadata: a negative count would become a huge `size_t` when reserving the
            /// data-buffer vector for a `BinaryView`/`Utf8View` column. Reject it.
            if (c < 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC variadic buffer count is negative ({})", c);
            variadic_counts.push_back(c);
        }
    }

    prepareBuffers(batch, body, reachable_buffers);
}

RecordBatchDecoder::DecodedColumn RecordBatchDecoder::decodeBatchColumn(
    const ArrowField & field, const DataTypePtr & target_hint, const String & path, size_t list_depth, bool read_undeclared_nulls,
    ColumnUInt8::Ptr * decoded_null_map)
{
    const size_t batch_rows = static_cast<size_t>(current_length);

    DecodedColumn decoded;
    decoded.name = field.name;
    decoded.field = &field;
    /// Bufferless roots store one physical value. The reader chooses the output row count before
    /// expanding it, and dictionaries retain its compact representation across deltas.
    const bool constant = batch_rows != 0 && isSizeDeterminedSubtree(field);
    /// Nulls in fields declared non-nullable are read as NULL, as the Apache Arrow library did. Decoding a
    /// nullable copy of the field keeps the types derived from the schema consistent with the decoded columns.
    std::optional<ArrowField> nullable_copy;
    if (!constant)
    {
        if (hasRowsBackedByBuffers(field))
            checkRowCountWithinBody(batch_rows, fmt::format("column '{}'", field.name));
        /// Validate the complete subtree before allocating columns or visibility masks. A buffered
        /// descendant must justify its row count before any preceding bufferless sibling is materialized.
        const size_t first_node = node_index;
        const size_t first_buffer = buffer_index;
        const size_t first_variadic = variadic_index;
        undeclared_null_fields.clear();
        advanceField(field, /*validate_lengths=*/true);
        node_index = first_node;
        buffer_index = first_buffer;
        variadic_index = first_variadic;
        if (read_undeclared_nulls && !undeclared_null_fields.empty())
        {
            nullable_copy = field;
            declareNullable(*nullable_copy, field, undeclared_null_fields);
        }
    }
    const ArrowField & effective_field = nullable_copy ? *nullable_copy : field;

    /// Dictionary values retain the type produced by their requested hints. The referencing field
    /// determines whether that type keeps its outer `Nullable` wrapper.
    if (effective_field.dictionary)
    {
        const auto & dictionary = registry.get(effective_field.dictionary->id, dictionaryUse(target_hint, path, list_depth));
        const DataTypePtr & value_type = dictionary.segments.front().type;
        decoded.type = effective_field.nullable ? value_type : removeNullable(value_type);
        if (decoded.type->canBeInsideLowCardinality())
            decoded.type = make_intrusive<DataTypeLowCardinality>(decoded.type);
    }
    else
        decoded.type = fieldToCHType(effective_field, settings, isNullableField(effective_field), /*allow_null_type=*/true);
    if (constant)
    {
        decoded.column = buildSizeDeterminedColumn(field, 1, target_hint, path, list_depth);
        if (decoded_null_map && field.type.kind == TypeKind::Null)
        {
            if (const auto * map = assert_cast<const ColumnNullable &>(*decoded.column).tryGetNullMapColumn())
                *decoded_null_map = map->getPtr();
            else
                *decoded_null_map = nullptr;
        }
    }
    else
    {
        decoded.column = decodeField(
            effective_field,
            /*allow_low_cardinality=*/true,
            target_hint,
            path,
            list_depth,
            /*invisible_rows=*/std::nullopt,
            decoded_null_map);
    }
    /// Struct null maps survive decoding even when the inferred type has no nullable wrapper.
    decoded.type = matchColumnNullability(decoded.type, decoded.column);
    if (constant)
        decoded.column = ColumnConst::create(decoded.column, batch_rows);
    return decoded;
}

void RecordBatchDecoder::finishBatch()
{
    /// Decoded and skipped fields must consume every declared node, buffer, and variadic count.
    /// Surplus entries indicate that the batch layout does not match the schema.
    const size_t total_nodes = current_num_nodes;
    if (node_index != total_nodes || buffer_index != buffer_slices.size() || variadic_index != variadic_counts.size())
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC record batch consumed {}/{} field nodes, {}/{} buffers and {}/{} variadic counts; "
            "the record batch layout does not match the schema",
            node_index, total_nodes, buffer_index, buffer_slices.size(), variadic_index, variadic_counts.size());

    setBatchNodes(nullptr);
    target_types = nullptr;
    buffer_slices.clear();
}

String RecordBatchDecoder::normalizedName(const String & name) const
{
    String normalized = name;
    if (settings.arrow.case_insensitive_column_matching)
        boost::to_lower(normalized);
    return normalized;
}

DataTypes structFieldHints(const DataTypePtr & hint, const ArrowType & type, bool case_insensitive)
{
    Strings names;
    names.reserve(type.children.size());
    for (const ArrowField & child : type.children)
        names.push_back(child.name);
    return tupleElementHints(hint, names, type.positional_fields, case_insensitive);
}

String structFieldPath(const String & path, const ArrowType & type, size_t i)
{
    /// The key and the value of a map are identified by position, under the names of the subcolumns that
    /// expose them, so a requested `t.keys` or `t.values.s` names the field it is decoded from.
    if (type.map_entries)
        return childPath(path, i == 0 ? "keys" : "values");
    return childPath(path, type.positional_fields ? std::to_string(i + 1) : type.children[i].name);
}

void RecordBatchDecoder::prepareBuffers(const flatbuf::RecordBatch & batch, const PODArray<char> & body, const VectorWithMemoryTracking<char> * reachable)
{
    buffer_slices.clear();
    total_buffer_bytes = 0;
    decompressed_body.clear();

    const auto * buffers = batch.buffers();
    const size_t num_buffers = buffers ? buffers->size() : 0;
    const Int64 body_size = static_cast<Int64>(body.size());

    auto validate = [&](Int64 offset, Int64 length)
    {
        /// Empty buffers may use a placeholder offset (e.g. -1); only non-empty buffers must be in range.
        if (length == 0)
            return;
        if (offset < 0 || length < 0 || offset > body_size || length > body_size - offset)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC buffer (offset {}, length {}) is out of the message body of size {}", offset, length, body_size);
    };

    if (batch.compression() == nullptr)
    {
        buffer_slices.reserve(num_buffers);
        for (size_t i = 0; i < num_buffers; ++i)
        {
            /// Unreachable buffer (subset read): it was not read into `body`. Emit a placeholder slice
            /// without validating it or pointing at its absolute offset; `advanceField` consumes it unread.
            if (reachable && !(*reachable)[i])
            {
                buffer_slices.push_back(Slice{nullptr, 0});
                continue;
            }
            const auto * buffer = buffers->Get(static_cast<flatbuffers::uoffset_t>(i));
            validate(buffer->offset(), buffer->length());
            /// Typed decoders read int32/int64 values straight from `body.data() + offset` (offsets, list and
            /// dictionary indices, union offsets). Arrow IPC pads every buffer to an 8-byte boundary and the
            /// body is allocated aligned, so a non-empty buffer at an unaligned offset is malformed and an
            /// unaligned typed load would be undefined behavior; reject it as corrupt data. Compressed buffers
            /// are decompressed into an aligned scratch buffer below, so this only applies to the direct path.
            if (buffer->length() > 0 && (buffer->offset() % 8) != 0)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA, "Arrow IPC buffer offset {} is not 8-byte aligned", buffer->offset());
            const char * ptr = buffer->length() > 0 ? body.data() + buffer->offset() : nullptr;
            buffer_slices.push_back(Slice{ptr, buffer->length()});
            total_buffer_bytes += static_cast<size_t>(buffer->length());
        }
        /// `convertBuffersToNativeEndian` byte-swaps the batch in place, and the body belongs to the
        /// caller. Copy the whole body once (copying each buffer could multiply the size when malformed
        /// buffers overlap) and point the slices into the copy; offsets keep their 8-byte alignment.
        if (!schema.isNativeEndian())
        {
            decompressed_body.assign(body.begin(), body.end());
            for (Slice & slice : buffer_slices)
                if (slice.ptr)
                    slice.ptr = decompressed_body.data() + (slice.ptr - body.data());
        }
        return;
    }

    /// Compressed body: each non-empty buffer is an 8-byte little-endian uncompressed length followed
    /// by the compressed bytes (or, when the length is -1, the bytes stored uncompressed).
    /// Validate the compression type explicitly: an unknown value must be rejected rather than silently
    /// treated as LZ4 (which a malformed batch could otherwise pass off if its payload happens to decode
    /// as valid LZ4). An if-chain (not a `switch`) so an out-of-range value — which the FlatBuffers enum
    /// can still carry — is handled without tripping `-Wcovered-switch-default`.
    /// The Arrow body compression layout decoded below (a per-buffer 8-byte uncompressed-length prefix) is
    /// only defined for `BodyCompressionMethod_BUFFER`. Reject any other (malformed or future) method
    /// instead of decoding the buffer prefixes/offsets under the wrong layout.
    if (batch.compression()->method() != flatbuf::BodyCompressionMethod_BUFFER)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Unsupported Arrow IPC body compression method {}", static_cast<int>(batch.compression()->method()));

    const auto compression_type = batch.compression()->codec();
    CompressionCodec codec = CompressionCodec::Lz4Frame;
    if (compression_type == flatbuf::CompressionType_LZ4_FRAME)
        codec = CompressionCodec::Lz4Frame;
    else if (compression_type == flatbuf::CompressionType_ZSTD)
        codec = CompressionCodec::Zstd;
    else
        throw Exception(
            ErrorCodes::INCORRECT_DATA, "Unsupported Arrow IPC compression type {}", static_cast<int>(compression_type));

    /// A decompressed body this large cannot be allocated on any real machine, and `PODArray::resize`
    /// rounds its request up to a power of two, so stay an octave below the allocator's own ceiling
    /// rather than restating its arithmetic here. The per-buffer frame bound below caps every
    /// `out_len` far short of this, so keep it as the backstop on the running total.
    static constexpr size_t MAX_DECOMPRESSED_BODY_SIZE = 1ULL << 62;
    auto check_body_size = [](size_t n)
    {
        if (n >= MAX_DECOMPRESSED_BODY_SIZE)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC decompressed body size {} is too large to allocate", n);
    };

    /// First pass: lay out each buffer's decompressed slot (8-byte aligned) without touching the data,
    /// so the destination buffer can be allocated once and the buffers decompressed in parallel.
    struct Placement { size_t offset; size_t length; const char * src; size_t src_size; bool raw; };
    VectorWithMemoryTracking<Placement> placements(num_buffers);
    size_t pos = 0;
    for (size_t i = 0; i < num_buffers; ++i)
    {
        /// Unreachable buffer (subset read): not present in `body`. Reserve an empty placement and skip
        /// reading its length prefix, validating, or decompressing it.
        if (reachable && !(*reachable)[i])
        {
            placements[i] = {pos, 0, nullptr, 0, true};
            continue;
        }
        const auto * buffer = buffers->Get(static_cast<flatbuffers::uoffset_t>(i));
        validate(buffer->offset(), buffer->length());
        const Int64 length = buffer->length();

        /// `pos` accumulates from untrusted `uncompressed_length` metadata; both the 8-byte alignment and
        /// the running total must not wrap, otherwise `decompressed_body` would be under-allocated while a
        /// later placement's offset+length writes past it. Use checked arithmetic and fail closed.
        if (pos > std::numeric_limits<size_t>::max() - 7)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC decompressed body size overflows");
        pos = (pos + 7) & ~size_t(7);
        /// Check the aligned running total here, before the zero-length `continue` below can skip it.
        check_body_size(pos);
        if (length == 0)
        {
            placements[i] = {pos, 0, nullptr, 0, true};
            continue;
        }
        /// Form the pointer only for a non-empty buffer; an empty buffer may carry a placeholder offset (e.g. -1).
        const char * src = body.data() + buffer->offset();
        if (length < 8)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Compressed Arrow IPC buffer is too small for its length prefix");

        Int64 uncompressed_length = 0;
        memcpy(&uncompressed_length, src, sizeof(uncompressed_length));
        uncompressed_length = DB::fromLittleEndian(uncompressed_length);

        /// Arrow uses exactly -1 as the "stored uncompressed" sentinel; any other negative value is
        /// malformed and must not be accepted as a raw (uncompressed) buffer.
        if (uncompressed_length < -1)
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "Arrow IPC buffer has an invalid uncompressed length prefix {}", uncompressed_length);

        const size_t out_len = uncompressed_length < 0 ? static_cast<size_t>(length - 8) : static_cast<size_t>(uncompressed_length);
        /// A compressed (non-raw) buffer with no payload (length == 8, i.e. only the length prefix) cannot
        /// produce output. Reject a positive declared uncompressed length here, otherwise its `out_len`
        /// bytes would be allocated in `decompressed_body` but never written by any decompression job, and
        /// `buffer_slices` would later expose those uninitialized bytes as decoded Arrow data.
        if (uncompressed_length >= 0 && length == 8 && out_len > 0)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Arrow IPC compressed buffer declares {} uncompressed bytes but carries no payload", out_len);

        /// Check this prefix against the payload before allocating for it. A size the codec pledges is
        /// a second copy of the prefix, so any difference means the prefix is forged; otherwise the
        /// payload's structure only bounds what it can produce, so only exceeding it is forged.
        if (uncompressed_length >= 0 && length > 8)
        {
            const auto bound = frameContentBound(codec, src + 8, static_cast<size_t>(length - 8));
            if (bound.exact ? out_len != bound.size : out_len > bound.size)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC compressed buffer declares {} uncompressed bytes but its {}-byte codec frame "
                    "declares {}", out_len, length - 8, bound.size);
        }

        if (out_len > std::numeric_limits<size_t>::max() - pos)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC decompressed body size overflows");
        placements[i] = {pos, out_len, src + 8, static_cast<size_t>(length - 8), uncompressed_length < 0};
        pos += out_len;
        check_body_size(pos);
    }

    decompressed_body.resize(pos);

    VectorWithMemoryTracking<DecompressJob> jobs;
    jobs.reserve(num_buffers);
    for (const auto & p : placements)
    {
        char * dst = decompressed_body.data() + p.offset;
        if (p.raw)
        {
            /// Raw (uncompressed, `-1` prefix) buffer: copy the payload verbatim; nothing to validate.
            if (p.length > 0)
                memcpy(dst, p.src, p.length);
            continue;
        }
        /// Compressed buffer: run the codec whenever there is a payload, even when it decodes to zero
        /// bytes, so a non-empty frame is still validated. A genuinely empty buffer has nothing to decode.
        if (p.src_size > 0)
            jobs.push_back(DecompressJob{p.src, p.src_size, dst, p.length});
    }
    decompressBuffersParallel(codec, jobs);

    buffer_slices.reserve(num_buffers);
    for (const auto & p : placements)
    {
        buffer_slices.push_back(Slice{decompressed_body.data() + p.offset, static_cast<Int64>(p.length)});
        total_buffer_bytes += p.length;
    }
}

VectorWithMemoryTracking<char> RecordBatchDecoder::reachableTopLevelBuffers(
    const flatbuf::RecordBatch & batch, const UnorderedSetWithMemoryTracking<String> * keep_top_level_fields)
{
    const size_t num_buffers = batch.buffers() ? batch.buffers()->size() : 0;
    /// No pruning requested: every buffer is reachable (the caller reads the whole body).
    if (!keep_top_level_fields)
        return VectorWithMemoryTracking<char>(num_buffers, 1);

    VectorWithMemoryTracking<char> reachable(num_buffers, 0);

    /// Walk the schema with `advanceField` so buffer spans match decoding. Counts come from field types
    /// and variadic counts; the body is not read. Placeholder slices let `nextBuffer` advance the cursor.
    setBatchNodes(&batch);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
    variadic_counts.clear();
    buffer_slices.assign(num_buffers, Slice{});

    try
    {
        if (const auto * counts = batch.variadicBufferCounts())
        {
            for (Int64 c : *counts)
            {
                if (c < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC variadic buffer count is negative ({})", c);
                variadic_counts.push_back(c);
            }
        }

        for (const ArrowField & field : schema.fields)
        {
            const size_t start = buffer_index;
            advanceField(field);
            const size_t end = buffer_index;
            if (keep_top_level_fields->contains(normalizedName(field.name)))
            {
                for (size_t i = start; i < end && i < num_buffers; ++i)
                    reachable[i] = 1;
            }
        }
    }
    catch (const Exception &)
    {
        /// The layout could not be pre-walked (e.g. an unrequested unsupported column with an unknown
        /// layout). Fall back to reading the whole body; the decode path then reports the precise error.
        reachable.assign(num_buffers, 1);
    }

    setBatchNodes(nullptr);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
    variadic_counts.clear();
    buffer_slices.clear();
    return reachable;
}

void RecordBatchDecoder::validateBatchLayout(const flatbuf::RecordBatch & batch, const ArrowFields & fields)
{
    const size_t total_nodes = batch.nodes() ? batch.nodes()->size() : 0;
    const size_t total_buffers = batch.buffers() ? batch.buffers()->size() : 0;

    setBatchNodes(&batch);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
    variadic_counts.clear();
    if (const auto * counts = batch.variadicBufferCounts())
    {
        for (Int64 c : *counts)
        {
            if (c < 0)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC variadic buffer count is negative ({})", c);
            variadic_counts.push_back(c);
        }
    }
    /// `advanceField` pops slices via `nextBuffer`; give it placeholders so the cursor can advance. A batch
    /// declaring fewer buffers than the field needs makes `nextBuffer` throw here, before any materialization.
    buffer_slices.assign(total_buffers, Slice{});

    for (const ArrowField & field : fields)
        advanceField(field);

    const bool exact = node_index == total_nodes && buffer_index == total_buffers
        && variadic_index == variadic_counts.size();

    setBatchNodes(nullptr);
    node_index = 0;
    buffer_index = 0;
    variadic_index = 0;
    const size_t declared_variadic = variadic_counts.size();
    variadic_counts.clear();
    buffer_slices.clear();

    if (!exact)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC dictionary batch declares {} field nodes, {} buffers and {} variadic counts, which do "
            "not match the dictionary value field's layout",
            total_nodes, total_buffers, declared_variadic);
}

DataTypePtr RecordBatchDecoder::resolveTargetHint(const DataTypePtr & parent_hint, const String & path, size_t list_depth) const
{
    return resolveHint(parent_hint, path, list_depth, decoding_below_union ? nullptr : target_types);
}

DictionaryUse RecordBatchDecoder::dictionaryUse(const DataTypePtr & target_hint, const String & path, size_t list_depth) const
{
    return {FieldPosition{path, list_depth, decoding_below_union}, resolveTargetHint(target_hint, path, list_depth)};
}

DataTypePtr rawByteTarget(const DataTypePtr & effective_hint, const String & path, const RequestedTypes * types)
{
    DataTypePtr raw_target = rawByteTargetType(effective_hint);
    if (!raw_target)
        return nullptr;
    /// A subcolumn derived from the leaf itself (`t.size` next to `t IPv6`, or `t.s.size` next to `t.s IPv6`
    /// or `t Tuple(s IPv6)`) is one more column taken from it, and it reads the bytes as they are stored.
    if (isDecodedForSeveralRequests(path, types) || carriesNestedRequests(path, types))
        return nullptr;
    return raw_target;
}

DataTypePtr RecordBatchDecoder::rawByteTarget(const DataTypePtr & parent_hint, const String & path, size_t list_depth) const
{
    return ArrowIPC::rawByteTarget(
        resolveTargetHint(parent_hint, path, list_depth), path, decoding_below_union ? nullptr : target_types);
}

UnorderedMapWithMemoryTracking<Int64, DictionaryUses> RecordBatchDecoder::collectDictionaryUses(
    const UnorderedSetWithMemoryTracking<String> * keep_top_level_fields,
    const RequestedTypes * target_types_) const
{
    UnorderedMapWithMemoryTracking<Int64, DictionaryUses> uses;
    for (const ArrowField & field : schema.fields)
    {
        /// The same kept-field test and starting position as `decodeBatch`.
        if (keep_top_level_fields && !keep_top_level_fields->contains(normalizedName(field.name)))
            continue;
        collectDictionaryUses(
            field, /*target_hint=*/nullptr, field.name, /*list_depth=*/0, /*below_union=*/false, target_types_, uses);
    }
    return uses;
}

namespace
{

/// Whether a field of this kind is a struct or can have a struct below it (see `RecordBatchDecoder::collectVisibilityOnlyStructs`).
bool canHaveStruct(TypeKind kind)
{
    switch (kind)
    {
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::FixedSizeList:
        case TypeKind::ListView:
        case TypeKind::LargeListView:
        case TypeKind::Map:
        case TypeKind::Struct:
        case TypeKind::RunEndEncoded:
            return true;
        default:
            return false;
    }
}

}

RecordBatchDecoder::VisibilityOnlyStructs RecordBatchDecoder::collectVisibilityOnlyStructs(
    const UnorderedSetWithMemoryTracking<String> * keep_top_level_fields, const RequestedTypes * target_types_) const
{
    VisibilityOnlyStructs result;
    for (const ArrowField & field : schema.fields)
    {
        /// A field without structs has no null map to drop: skip it before the lookups, which would otherwise be
        /// repeated for every field of a wide schema.
        if (!canHaveStruct(field.type.kind))
            continue;
        /// The same kept-field test and starting position as `decodeBatch`.
        if (keep_top_level_fields && !keep_top_level_fields->contains(normalizedName(field.name)))
            continue;
        UnorderedSetWithMemoryTracking<String> positions;
        collectVisibilityOnlyStructs(
            field, /*target_hint=*/nullptr, field.name, /*list_depth=*/0, target_types_, /*position=*/{}, positions);
        if (!positions.empty())
            result.emplace(&field, std::move(positions));
    }
    return result;
}

void RecordBatchDecoder::collectVisibilityOnlyStructs(
    const ArrowField & field, const DataTypePtr & target_hint, const String & path, size_t list_depth,
    const RequestedTypes * lookup_types, const String & position, UnorderedSetWithMemoryTracking<String> & positions) const
{
    if (!canHaveStruct(field.type.kind))
        return;
    /// The hints, paths and list depths are those of decoding, as in `collectDictionaryUses`.
    const DataTypePtr effective_hint = resolveHint(target_hint, path, list_depth, lookup_types);
    /// The declared nullability is not checked: a field declared non-nullable is decoded as a nullable one when
    /// it has nulls (see `decodeBatchColumn`), and so are the values of a dictionary. A struct that is not
    /// wrapped has no null map to drop.
    if (keepsNullMapOnlyForConversion(field, effective_hint, path, lookup_types))
        positions.insert(position);

    const ArrowType & type = field.type;
    switch (type.kind)
    {
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::FixedSizeList:
        case TypeKind::ListView:
        case TypeKind::LargeListView:
            collectVisibilityOnlyStructs(
                type.children.at(0), arrayElementHint(effective_hint), path, list_depth + 1, lookup_types, position, positions);
            break;
        case TypeKind::Map:
            collectVisibilityOnlyStructs(
                type.children.at(0), mapEntriesHint(effective_hint), path, list_depth + 1, lookup_types, position, positions);
            break;
        case TypeKind::Struct:
        {
            const DataTypes hints = structFieldHints(effective_hint, type, settings.arrow.case_insensitive_column_matching);
            for (size_t i = 0; i < type.children.size(); ++i)
                collectVisibilityOnlyStructs(
                    type.children[i], hints[i], structFieldPath(path, type, i), list_depth,
                    lookup_types, fmt::format("{}/{}", position, i), positions);
            break;
        }
        case TypeKind::RunEndEncoded:
            /// The values are decoded with the field's own hint, path and list depth (see `decodeRunEndEncoded`).
            collectVisibilityOnlyStructs(type.children.at(1), effective_hint, path, list_depth, lookup_types, position, positions);
            break;
        default:
            /// No requested type applies below a union (see `decodeUnion`), so no struct there keeps such a null map.
            break;
    }
}

void RecordBatchDecoder::collectDictionaryUses(
    const ArrowField & field, const DataTypePtr & target_hint, const String & path, size_t list_depth, bool below_union,
    const RequestedTypes * lookup_types,
    UnorderedMapWithMemoryTracking<Int64, DictionaryUses> & uses) const
{
    const DataTypePtr effective_hint = resolveHint(target_hint, path, list_depth, below_union ? nullptr : lookup_types);
    if (field.dictionary)
    {
        /// Fields with equal uses decode the values the same way, so one decoding serves them all.
        /// The values can be a struct, an array or a map whose descendants are shared (`t Tuple(s IPv6)`
        /// with `t.s String` for a dictionary of structs), so the whole subtree counts, not only the field.
        const RequestedTypes * types = below_union ? nullptr : lookup_types;
        const bool shared = isDecodedForSeveralRequests(path, types) || carriesNestedRequests(path, types);
        const DictionaryUse use{FieldPosition{path, list_depth, below_union}, effective_hint, /*keep_raw_bytes=*/effective_hint && shared};
        DictionaryUses & id_uses = uses[field.dictionary->id];
        if (std::ranges::find(id_uses, use) == id_uses.end())
            id_uses.push_back(use);
    }

    const ArrowType & type = field.type;
    switch (type.kind)
    {
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::FixedSizeList:
        case TypeKind::ListView:
        case TypeKind::LargeListView:
            collectDictionaryUses(
                type.children.at(0), arrayElementHint(effective_hint), path, list_depth + 1, below_union, lookup_types, uses);
            break;
        case TypeKind::Map:
            collectDictionaryUses(
                type.children.at(0), mapEntriesHint(effective_hint), path, list_depth + 1, below_union, lookup_types, uses);
            break;
        case TypeKind::Struct:
        {
            const DataTypes hints = structFieldHints(effective_hint, type, settings.arrow.case_insensitive_column_matching);
            for (size_t i = 0; i < type.children.size(); ++i)
                collectDictionaryUses(
                    type.children[i], hints[i], structFieldPath(path, type, i), list_depth, below_union, lookup_types, uses);
            break;
        }
        case TypeKind::RunEndEncoded:
            /// The values are decoded with the field's own hint, path and list depth (see `decodeRunEndEncoded`);
            /// the run ends are a plain integer child.
            collectDictionaryUses(type.children.at(1), effective_hint, path, list_depth, below_union, lookup_types, uses);
            break;
        case TypeKind::Union:
            /// `decodeUnion` decodes its children with no hint, path or list depth, and looks up no requested type.
            for (const ArrowField & child : type.children)
                collectDictionaryUses(
                    child, /*target_hint=*/nullptr, /*path=*/{}, /*list_depth=*/0, /*below_union=*/true, lookup_types, uses);
            break;
        default:
            break;
    }
}

namespace
{

/// Whether `subcolumn` is the complete name of a subcolumn the field `field` has that is not a field of it: the null
/// map (`null`), the size of a string (`size`), the sizes of a list (`size0`), the keys and the values of a map and a
/// key lookup (`keys`, `values`, `key_1`). `list_depth` is the number of lists above the field: the sizes of each of
/// them and of the lists the field is are named `size0`, `size1` and so on. A list also has the subcolumns of its
/// elements (`size` of `Array(String)` is the sizes of its strings, `null` of `Array(Nullable(String))` their null
/// maps). These names are spelled exactly, as the types of the decoded columns declare them. A name that only starts
/// with such a subcolumn (`size.foo` of a string, `size1` of a one-dimensional list, `size00`) names none, as it does
/// not for extraction, so a field that differs from it only by case is what the name is bound to.
/// `dynamic` is set when the name goes through a key lookup of a map: such a subcolumn is not declared by the type, so
/// extraction takes a declared subcolumn that differs from the whole name only by case before it.
/// The null map is a subcolumn only of a field whose type is `Nullable`: not of a list or a map, and not of a struct
/// (nor of an interval read as a `Tuple`) unless `nullable_tuples` (`enable_nullable_tuple_type`), as in `fieldToCHType`.
bool namesDerivedSubcolumn(const ArrowField & field, std::string_view subcolumn, size_t list_depth, bool nullable_tuples, bool & dynamic)
{
    const size_t dot = subcolumn.find('.');
    const bool last = dot == std::string_view::npos;
    const std::string_view part = subcolumn.substr(0, dot);
    const std::string_view rest = last ? std::string_view{} : subcolumn.substr(dot + 1);

    const ArrowType * type = &field.type;
    while (type->kind == TypeKind::RunEndEncoded)
        type = &type->children.at(1).type;
    const bool is_list = type->kind == TypeKind::List || type->kind == TypeKind::LargeList || type->kind == TypeKind::FixedSizeList
        || type->kind == TypeKind::ListView || type->kind == TypeKind::LargeListView;
    const bool is_map = type->kind == TypeKind::Map;
    const bool is_tuple = type->kind == TypeKind::Struct
        || (type->kind == TypeKind::Interval && type->unit != flatbuf::IntervalUnit_YEAR_MONTH);

    if (last && part == "null" && field.nullable && !is_list && !is_map && (!is_tuple || nullable_tuples))
        return true;

    if (last && part.starts_with("size") && part.size() > 4)
    {
        size_t level = 0;
        const auto * begin = part.data() + 4;
        const auto * end = part.data() + part.size();
        const auto [ptr, ec] = std::from_chars(begin, end, level);
        /// Only the canonical spelling of the level is declared (`size0`, not `size00`).
        if (ec == std::errc{} && ptr == end && (level == 0 ? part.size() == 5 : *begin != '0')
            && level < list_depth + (is_list || is_map ? 1 : 0))
            return true;
    }

    switch (type->kind)
    {
        case TypeKind::Utf8:
        case TypeKind::LargeUtf8:
        case TypeKind::Binary:
        case TypeKind::LargeBinary:
        case TypeKind::BinaryView:
        case TypeKind::Utf8View:
            return last && part == "size";
        case TypeKind::List:
        case TypeKind::LargeList:
        case TypeKind::FixedSizeList:
        case TypeKind::ListView:
        case TypeKind::LargeListView:
            return namesDerivedSubcolumn(type->children.at(0), subcolumn, list_depth + 1, nullable_tuples, dynamic);
        case TypeKind::Map:
        {
            /// A key can have a dot in it, so whatever follows a key lookup is taken as it is.
            if (part.starts_with("key_"))
            {
                dynamic = true;
                return true;
            }
            if (part != "keys" && part != "values")
                return false;
            if (last)
                return true;
            const ArrowType & entries = type->children.at(0).type;
            return namesDerivedSubcolumn(entries.children.at(part == "keys" ? 0 : 1), rest, list_depth + 1, nullable_tuples, dynamic);
        }
        default:
            return false;
    }
}

}

RequestedTypes RecordBatchDecoder::bindRequestedTypes(const Block & header) const
{
    RequestedTypes types;
    const bool case_insensitive = settings.arrow.case_insensitive_column_matching;
    const bool nullable_tuples = settings.schema_inference_allow_nullable_tuple_type;
    if (!case_insensitive)
    {
        /// The names of the header columns are distinct, so no field is read by several columns of the same name.
        for (const auto & column : header)
            types.emplace(column.name, RequestedType{.type = column.type, .shared = false, .shared_types = {}});
        return types;
    }

    /// The paths `resolveTargetHint` looks up, as `collectDictionaryUses` builds them, with the decoded fields
    /// at each of them and the number of lists above each field.
    struct FieldAtPath
    {
        const ArrowField * field = nullptr;
        size_t list_depth = 0;
    };
    struct FieldSet
    {
        UnorderedSetWithMemoryTracking<String> fields;
        /// The first field at each path with the number of lists above it, for the subcolumns it has that are not
        /// fields (see `namesDerivedSubcolumn`).
        UnorderedMapWithMemoryTracking<String, FieldAtPath> field_by_path;
        UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<String>> fields_by_lowercase_name;
        bool indexed = false;

        /// The fields below `prefix` that differ from `prefix` + `name` only by case, or are spelled as it.
        VectorWithMemoryTracking<String> foldedMatches(const String & prefix, std::string_view name)
        {
            if (!indexed)
            {
                fields_by_lowercase_name.reserve(fields.size());
                for (const String & field : fields)
                    fields_by_lowercase_name[boost::to_lower_copy(field)].push_back(field);
                indexed = true;
            }
            VectorWithMemoryTracking<String> matches;
            auto it = fields_by_lowercase_name.find(boost::to_lower_copy(prefix + String(name)));
            if (it == fields_by_lowercase_name.end())
                return matches;
            for (const String & field : it->second)
                if (field.starts_with(prefix))
                    matches.push_back(field);
            return matches;
        }

        /// The field `prefix` + `name` if there is one, else the only one below `prefix` that differs from it only by case.
        std::optional<String> find(const String & prefix, std::string_view name)
        {
            String exact = prefix + String(name);
            if (fields.contains(exact))
                return exact;
            auto matches = foldedMatches(prefix, name);
            if (matches.size() != 1)
                return {};
            return std::move(matches.front());
        }
    };

    FieldSet top_level_fields;
    /// The fields below each top-level field, apart for each of them: the paths of the fields of a struct `t` and of
    /// a separate top-level field `t.s` can overlap (`t.s.size`), and a name bound through the root `t` must only
    /// find the fields below `t`, as `ArrowIPC::buildChunk` extracts it from `t`. A top-level field that cannot have
    /// fields below it has no entry, so that a wide schema of plain fields costs no set for each of them.
    UnorderedMapWithMemoryTracking<String, FieldSet> nested_fields_by_root;
    auto collect = [&](this auto && self, const ArrowType & type, const String & path, size_t list_depth, FieldSet & nested_fields) -> void
    {
        switch (type.kind)
        {
            case TypeKind::List:
            case TypeKind::LargeList:
            case TypeKind::FixedSizeList:
            case TypeKind::ListView:
            case TypeKind::LargeListView:
            case TypeKind::Map:
                self(type.children.at(0).type, path, list_depth + 1, nested_fields);
                break;
            case TypeKind::Struct:
                for (size_t i = 0; i < type.children.size(); ++i)
                {
                    String child_path = structFieldPath(path, type, i);
                    self(type.children[i].type, child_path, list_depth, nested_fields);
                    nested_fields.field_by_path.try_emplace(child_path, FieldAtPath{&type.children[i], list_depth});
                    nested_fields.fields.insert(std::move(child_path));
                }
                break;
            case TypeKind::RunEndEncoded:
                self(type.children.at(1).type, path, list_depth, nested_fields);
                break;
            default:
                break;
        }
    };
    for (const ArrowField & field : schema.fields)
    {
        top_level_fields.fields.insert(field.name);
        if (canHaveStruct(field.type.kind))
            collect(field.type, field.name, 0, nested_fields_by_root[field.name]);
    }

    /// The decoded fields at each path, with the number of lists above each field: only the paths requested with
    /// several types need them, so they are collected on the first such path.
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<FieldAtPath>> decoded_fields;
    bool decoded_fields_collected = false;
    auto collect_decoded = [&](this auto && self, const ArrowType & type, const String & path, size_t list_depth) -> void
    {
        switch (type.kind)
        {
            case TypeKind::List:
            case TypeKind::LargeList:
            case TypeKind::FixedSizeList:
            case TypeKind::ListView:
            case TypeKind::LargeListView:
            case TypeKind::Map:
                self(type.children.at(0).type, path, list_depth + 1);
                break;
            case TypeKind::Struct:
                for (size_t i = 0; i < type.children.size(); ++i)
                {
                    String child_path = structFieldPath(path, type, i);
                    decoded_fields[child_path].push_back({&type.children[i], list_depth});
                    self(type.children[i].type, child_path, list_depth);
                }
                break;
            case TypeKind::RunEndEncoded:
                self(type.children.at(1).type, path, list_depth);
                break;
            default:
                break;
        }
    };
    auto get_decoded_fields = [&]() -> const UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<FieldAtPath>> &
    {
        if (decoded_fields_collected)
            return decoded_fields;
        /// The top-level fields the reader decodes: those a header column, or the part of its name before the first
        /// dot or another dot, names case-insensitively (see `ArrowIPCBlockInputFormat::prepareReader`).
        UnorderedSetWithMemoryTracking<String> kept_top_level_fields;
        for (const auto & column : header)
        {
            kept_top_level_fields.insert(normalizedName(column.name));
            for (const auto & [table_name, _] : Nested::getAllColumnAndSubcolumnPairs(column.name))
                kept_top_level_fields.insert(normalizedName(String(table_name)));
        }
        for (const ArrowField & field : schema.fields)
        {
            if (!kept_top_level_fields.contains(normalizedName(field.name)))
                continue;
            /// The top-level field is the one a column of this name is taken from, so it goes first.
            auto & fields = decoded_fields[field.name];
            fields.insert(fields.begin(), FieldAtPath{&field, 0});
            collect_decoded(field.type, field.name, 0);
        }
        decoded_fields_collected = true;
        return decoded_fields;
    };

    /// The path of the field a column is read from, as `ArrowIPC::buildChunk` finds the column: the whole name as a
    /// top-level field, else a prefix of it up to a dot as a top-level field (the shortest one first, as
    /// `Nested::getAllColumnAndSubcolumnPairs` gives them, so a top-level field `t.u` is found for `T.U.S` when there
    /// is no field `t`) and the rest as a field below it. The rest can also name a subcolumn that is not a field
    /// (a key lookup `key_1` of a map, `size0` of an array): the path is then that of the deepest field the name
    /// goes through, followed by the remaining part as it is spelled. A prefix whose rest names a field below it is
    /// preferred, else the shortest prefix that is a top-level field is taken. So the names requested below a field
    /// all start with its path, whatever their case.
    auto bind = [&](const String & name) -> String
    {
        if (auto path = top_level_fields.find("", name))
            return *path;
        std::optional<String> first_root_path;
        for (const auto & [table, rest] : Nested::getAllColumnAndSubcolumnPairs(name))
        {
            const auto root = top_level_fields.find("", table);
            if (!root)
                continue;
            const String prefix = *root + ".";
            const auto nested_it = nested_fields_by_root.find(*root);
            if (nested_it == nested_fields_by_root.end())
            {
                /// No fields below the root: the rest names none of them.
                if (!first_root_path)
                    first_root_path = prefix + String(rest);
                continue;
            }
            FieldSet & nested_fields = nested_it->second;
            /// A name spelled exactly as a subcolumn of the root is taken before any that differs from it only by
            /// case, as `NestedColumnExtractHelper` resolves it: `s.size` is the size of the string field `s`, not a
            /// field `S.size` of the same struct. A key lookup (`m.key_a`) is not declared by the type, so a field that
            /// differs from the whole rest only by case (`M.key_a`), or a subcolumn of such a field that is declared
            /// (`M.key_a.size`), is taken before it.
            std::optional<String> key_lookup_path;
            for (size_t end = rest.size(); end != std::string_view::npos && end > 0; end = rest.rfind('.', end - 1))
            {
                String exact = prefix + String(rest.substr(0, end));
                if (!nested_fields.fields.contains(exact))
                    continue;
                if (end == rest.size())
                    return exact;
                const auto field_it = nested_fields.field_by_path.find(exact);
                bool dynamic = false;
                if (field_it == nested_fields.field_by_path.end()
                    || !namesDerivedSubcolumn(
                        *field_it->second.field, rest.substr(end + 1), field_it->second.list_depth, nullable_tuples, dynamic))
                    continue;
                if (!dynamic)
                    return exact + String(rest.substr(end));
                if (!key_lookup_path)
                    key_lookup_path = exact + String(rest.substr(end));
            }
            if (key_lookup_path)
            {
                for (size_t end = rest.size(); end != std::string_view::npos && end > 0; end = rest.rfind('.', end - 1))
                {
                    const auto path = nested_fields.find(prefix, rest.substr(0, end));
                    if (!path)
                        continue;
                    if (end == rest.size())
                        return *path;
                    const auto field_it = nested_fields.field_by_path.find(*path);
                    bool dynamic = false;
                    if (field_it != nested_fields.field_by_path.end()
                        && namesDerivedSubcolumn(
                            *field_it->second.field, rest.substr(end + 1), field_it->second.list_depth, nullable_tuples, dynamic)
                        && !dynamic)
                        return *path + String(rest.substr(end));
                }
                return *key_lookup_path;
            }
            for (size_t end = rest.size(); end != std::string_view::npos && end > 0; end = rest.rfind('.', end - 1))
            {
                if (auto path = nested_fields.find(prefix, rest.substr(0, end)))
                    return *path + String(rest.substr(end));
                if (end == rest.size())
                    continue;
                /// Several fields differ from the prefix only by case (`aa` and `AA` for `aA.size`): the name differs
                /// only by case from a declared subcolumn of one of them at most (`aa.size`, as `AA` is a number),
                /// and extraction takes that one.
                std::optional<String> resolved;
                bool ambiguous = false;
                for (String & candidate : nested_fields.foldedMatches(prefix, rest.substr(0, end)))
                {
                    const auto field_it = nested_fields.field_by_path.find(candidate);
                    bool dynamic = false;
                    if (field_it == nested_fields.field_by_path.end()
                        || !namesDerivedSubcolumn(
                            *field_it->second.field, rest.substr(end + 1), field_it->second.list_depth, nullable_tuples, dynamic)
                        || dynamic)
                        continue;
                    if (resolved)
                    {
                        ambiguous = true;
                        break;
                    }
                    resolved = std::move(candidate);
                }
                if (resolved && !ambiguous)
                    return *resolved + String(rest.substr(end));
            }
            if (!first_root_path)
                first_root_path = prefix + String(rest);
        }
        return first_root_path.value_or(name);
    };

    /// Several header columns can read one field (`T String` and `t Tuple(s IPv6)` for the field `t`). They are all
    /// taken from the one decoded field, so its raw bytes must not follow any one of them: the path is marked as
    /// shared, and each column is converted by its own type after decoding. Every distinct type requested for the
    /// path is recorded, in the order of the header (see `RequestedType::shared_types`).
    for (const auto & column : header)
    {
        auto [it, inserted] = types.try_emplace(bind(column.name), RequestedType{.type = column.type, .shared = false, .shared_types = {}});
        if (inserted)
            continue;
        RequestedType & requested = it->second;
        if (requested.shared_types.empty())
            requested.shared_types.push_back(requested.type);
        if (std::ranges::any_of(requested.shared_types, [&](const auto & type) { return type->equals(*column.type); }))
            continue;
        requested.shared_types.push_back(column.type);
        requested.shared = true;
    }

    for (auto & [path, requested] : types)
    {
        if (!requested.shared)
        {
            requested.shared_types.clear();
            continue;
        }

        /// The type that decoding depends on the most is kept (`T Tuple(s IPv6)` keeps the null map of the struct
        /// for `t String`, `T Int32` reads a `date32` as the day number for `t Int64` too), recursively for the
        /// elements of composites (see `mergeDecodingRequirements`). The decoder looks the requested type up by the
        /// dotted path alone, so every decoded field with this path (the field `s` of a struct `t` next to a
        /// top-level field named `t.s`) is decoded with it: the types are resolved against each of these fields,
        /// so that a named and an unnamed `Tuple` are matched with the fields of a struct as the decoder matches
        /// them, and none of the fields loses what it needs.
        DataTypePtr merged;
        auto merge = [&](const DataTypePtr & type)
        {
            merged = merged ? mergeDecodingRequirements(merged, type, case_insensitive) : type;
        };
        const auto & decoded_fields_by_path = get_decoded_fields();
        auto fields_it = decoded_fields_by_path.find(path);
        if (fields_it == decoded_fields_by_path.end())
        {
            for (const auto & type : requested.shared_types)
                merge(type);
        }
        else
        {
            /// The elements of the tuples now have the exact names of the fields they are matched with, so they
            /// are merged by exact name: the requests of the distinct fields `d` and `D` of a struct stay apart.
            for (const auto & at : fields_it->second)
                for (const auto & type : requested.shared_types)
                {
                    const DataTypePtr resolved = nameTuplesBelowListsAsDecoded(type, *at.field, at.list_depth, case_insensitive);
                    merged = merged ? mergeDecodingRequirements(merged, resolved, /*case_insensitive=*/false) : resolved;
                }
        }
        requested.type = merged;
    }
    return types;
}

}

#endif
