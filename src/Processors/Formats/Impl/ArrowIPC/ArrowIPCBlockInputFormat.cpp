#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCBlockInputFormat.h>

#if USE_ARROW

#include <Formats/FormatFactory.h>
#include <Processors/Port.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/Impl/ArrowGeoTypes.h>
#include <Processors/Formats/Impl/ArrowIPC/ArrowIPCSchemaReader.h>
#include <Common/WKB.h>
#include <IO/ReadBuffer.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WithFileSize.h>
#include <IO/copyData.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Block.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Columns/ColumnVector.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/NestedUtils.h>
#include <Core/UUID.h>
#include <Formats/castColumnToRequestedType.h>
#include <Interpreters/convertFieldToType.h>
#include <algorithm>
#include <Common/assert_cast.h>
#include <boost/algorithm/string/case_conv.hpp>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
}

namespace
{
/// Compares dictionary value layouts and decoding semantics recursively.
bool dictionaryValueTypesEqual(const ArrowIPC::ArrowType & a, const ArrowIPC::ArrowType & b);

/// Struct and union element names identify dictionary value types; list and map container labels do not.
/// Metadata matters only where it changes value decoding: `isUUIDField` and `isUUID2Field` (the byte layout
/// of `UUID` and `UUID2` differs), and the `clickhouse.opaque` tag
/// naming the ClickHouse type a binary payload deserializes back into.
bool dictionaryValueFieldsEqual(const ArrowIPC::ArrowField & a, const ArrowIPC::ArrowField & b, bool compare_name)
{
    if (compare_name && a.name != b.name)
        return false;
    if (a.nullable != b.nullable)
        return false;
    if (a.dictionary != b.dictionary)
        return false;
    if (ArrowIPC::isUUIDField(a) != ArrowIPC::isUUIDField(b))
        return false;
    if (ArrowIPC::isUUID2Field(a) != ArrowIPC::isUUID2Field(b))
        return false;
    if (ArrowIPC::opaqueFieldTypeName(a) != ArrowIPC::opaqueFieldTypeName(b))
        return false;
    return dictionaryValueTypesEqual(a.type, b.type);
}

bool dictionaryValueTypesEqual(const ArrowIPC::ArrowType & a, const ArrowIPC::ArrowType & b)
{
    if (a.kind != b.kind || a.bit_width != b.bit_width || a.is_signed != b.is_signed
        || a.float_precision != b.float_precision || a.precision != b.precision || a.scale != b.scale
        || a.decimal_bit_width != b.decimal_bit_width || a.unit != b.unit || a.time_bit_width != b.time_bit_width
        || a.timezone != b.timezone || a.byte_width != b.byte_width || a.list_size != b.list_size
        || a.union_mode != b.union_mode || a.union_type_ids != b.union_type_ids
        || a.unsupported_type_name != b.unsupported_type_name
        || a.children.size() != b.children.size())
        return false;
    const bool compare_child_names = a.kind == ArrowIPC::TypeKind::Struct || a.kind == ArrowIPC::TypeKind::Union;
    for (size_t i = 0; i < a.children.size(); ++i)
    {
        if (!dictionaryValueFieldsEqual(a.children[i], b.children[i], compare_child_names))
            return false;
    }
    return true;
}
}

ArrowIPCBlockInputFormat::ArrowIPCBlockInputFormat(
    ReadBuffer & in_, SharedHeader header_, bool stream_, size_t max_block_size_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &in_)
    , stream(stream_)
    , max_block_size(max_block_size_)
    , block_missing_values(getPort().getHeader().columns())
    , format_settings(format_settings_)
{
}

ArrowIPCBlockInputFormat::~ArrowIPCBlockInputFormat() = default;

void ArrowIPCBlockInputFormat::collectDictionaryFields(const ArrowIPC::ArrowFields & fields)
{
    for (const auto & field : fields)
    {
        if (field.dictionary)
        {
            /// The dictionary batch carries the plain value column: same type, but not dictionary-encoded,
            /// and nullable whatever the field declares. `Field.nullable` describes the encoded array — the
            /// index validity — while the dictionary values are an array of their own that may hold null
            /// entries; a field applies its own nullability when it materializes them (see
            /// `RecordBatchDecoder::decodeDictionary`). Fields sharing a dictionary id may thus differ in it.
            ArrowIPC::ArrowField value_field = field;
            value_field.dictionary.reset();
            value_field.nullable = true;
            const Int64 id = field.dictionary->id;
            auto it = dictionary_value_fields.find(id);
            if (it == dictionary_value_fields.end())
            {
                dictionary_value_fields.emplace(id, std::move(value_field));
            }
            /// Arrow dictionary ids are global within the file/stream: reusing one is valid only when every
            /// field describes the same dictionary value type. Reject a mismatch instead of silently
            /// overwriting the value schema — otherwise the shared `DictionaryBatch` would be decoded with
            /// one field's value type and materialized under another's (e.g. `Int32` values surfaced as a
            /// `LowCardinality(Date32)` column), bypassing validation or tripping type assertions.
            else if (!dictionaryValueFieldsEqual(it->second, value_field, /*compare_name=*/false))
            {
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC dictionary id {} is used by fields with different value types", id);
            }
        }
        collectDictionaryFields(field.type.children);
    }
}


void ArrowIPCBlockInputFormat::prepareReader()
{
    /// Determine which top-level Arrow fields the requested header needs, so the reader can skip the rest
    /// (subset-of-columns support): a field is needed if a header column matches it by name, or is a
    /// `Nested`/struct subcolumn of it (a header column `name.sub` keeps the field `name`) — mirroring how
    /// `buildChunk` maps columns. This depends only on the header, so compute it before reading the file:
    /// the file reader uses it below to skip the dictionaries of unrequested columns. Names are lower-cased
    /// when case-insensitive matching is on, matching the lookup in `decodeBatch`.
    const bool case_insensitive = format_settings.arrow.case_insensitive_column_matching;
    auto normalize = [&](String s) -> String { if (case_insensitive) boost::to_lower(s); return s; };
    requested_top_level_fields.clear();
    for (const auto & header_column : getPort().getHeader())
    {
        requested_top_level_fields.insert(normalize(header_column.name));
        for (const auto & [table_name, _] : Nested::getAllColumnAndSubcolumnPairs(header_column.name))
            requested_top_level_fields.insert(normalize(String(table_name)));
    }

    if (stream)
        prepareStreamReader();
    else
        prepareFileReader();

    /// The read was cancelled while buffering a non-seekable input (`prepareFileReader` bailed out before
    /// parsing): leave `arrow_schema` unset and return without dereferencing it. `read` then sees
    /// `is_stopped` and returns an empty chunk — a clean cancellation rather than a truncated-file error.
    if (is_stopped)
        return;

    /// GeoParquet geometry columns (schema-level "geo" metadata) are decoded from WKB/WKT into geo types.
    if (format_settings.parquet.allow_geoparquet_parser)
    {
        auto geo_it = arrow_schema->custom_metadata.find("geo");
        geo_columns = parseGeoMetadataEncoding(
            geo_it != arrow_schema->custom_metadata.end() ? &geo_it->second : nullptr);
    }

    /// Repeated column names were made unique by `parseSchema`.
    collectDictionaryFields(arrow_schema->fields);
    decoder = std::make_unique<ArrowIPC::RecordBatchDecoder>(*arrow_schema, format_settings, dictionaries);
    requested_field_target_types = decoder->bindRequestedTypes(getPort().getHeader());

    /// Collect the dictionaries the requested columns reference and the field positions each one's values
    /// are decoded for; the stream reader skips the DictionaryBatch bodies of dictionaries used only by
    /// unrequested columns. (The file reader has already computed and used this above, before
    /// decoding its dictionaries up front; recomputing it here is cheap and keeps the stream path — whose
    /// dictionaries are decoded lazily while reading — correct.)
    dictionary_uses = decoder->collectDictionaryUses(&requested_top_level_fields, &requested_field_target_types);

    prepared = true;
}

void ArrowIPCBlockInputFormat::prepareStreamReader()
{
    message_reader.emplace(*in);

    ArrowIPC::MessageReader::Message msg;
    if (!message_reader->readNextMessage(msg))
        throw Exception(ErrorCodes::INCORRECT_DATA, "The Arrow stream is empty");
    if (msg.header->header_type() != ArrowIPC::flatbuf::MessageHeader_Schema)
        throw Exception(ErrorCodes::INCORRECT_DATA, "The first Arrow IPC message must be the schema");

    arrow_schema = ArrowIPC::parseSchema(*msg.header->header_as_Schema(), msg.header->version());
    /// The schema message has no body, but be defensive in case a producer emits a (zero-length) one.
    message_reader->skipBody(msg.body_length);
}

void ArrowIPCBlockInputFormat::prepareFileReader()
{
    /// The file format requires random access. Use the input directly when it is seekable, otherwise
    /// load it entirely into memory (matching the Apache Arrow library's behaviour for such inputs).
    /// The file format needs random access. Use the input directly only when it is genuinely a
    /// seekable file with a known size (`tryGetFileSizeFromReadBuffer` returns 0 for pipes); otherwise
    /// load it entirely into memory, matching the Apache Arrow library's behaviour for such inputs.
    chassert(in); /// the input buffer is set in the constructor and is never null
    size_t file_size = 0;
    /// Use random access only when the input is genuinely seekable, its size is known, and
    /// `input_format_allow_seeks` is not disabled.
    seekable = format_settings.seekable_read ? dynamic_cast<SeekableReadBuffer *>(in) : nullptr;
    std::optional<size_t> known_size;
    if (seekable)
        known_size = tryGetFileSizeFromReadBuffer(*in);
    if (seekable && known_size && *known_size > 0 && seekable->checkIfActuallySeekable())
    {
        file_size = *known_size;
    }
    else
    {
        /// Non-seekable input: the file format needs the whole file in memory (its footer is at the end).
        /// Validate the leading "ARROW1" magic before buffering the (possibly huge, possibly non-Arrow)
        /// remainder, and copy it with a cancellation-aware loop — matching the Apache Arrow library
        /// reader's fail-fast and cancellation behavior instead of slurping the entire stream first.
        static constexpr std::string_view ARROW_FILE_MAGIC = "ARROW1";
        char magic[ARROW_FILE_MAGIC.size()] = {};
        in->readStrict(magic, sizeof(magic));
        if (std::string_view(magic, sizeof(magic)) != ARROW_FILE_MAGIC)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Not an Arrow file: the leading {} magic is missing", ARROW_FILE_MAGIC);
        auto data = std::make_unique<ArrowIPC::InMemoryFile>();
        data->write(magic, sizeof(magic));
        copyData(*in, *data, is_stopped);
        data->finalize();
        /// `copyData` returns early when the read was cancelled, leaving `data` partial. Do not parse
        /// that truncated buffer as an Arrow file — bail out and let `prepareReader`/`read` finish cleanly.
        if (is_stopped)
            return;
        file_size = data->count();
        memory_buffer = data->getSeekableReadBuffer();
        file_data = std::move(data);
        seekable = memory_buffer.get();
    }
    message_reader.emplace(*seekable);

    ArrowIPC::ArrowFileFooter footer = ArrowIPC::readArrowFileFooter(*seekable, file_size);
    arrow_schema = std::move(footer.schema);
    for (const auto & block : footer.record_batch_blocks)
        record_batch_blocks.push_back({block.offset, block.metadata_length, block.body_length});

    /// For count-only reads, the row count comes from the record-batch metadata (`batch->length()`), so
    /// no record batch is ever decoded and the dictionaries are never needed. Skip decoding the
    /// dictionary batches up front: it is wasted work, materializes potentially large dictionaries, and
    /// would needlessly fail on a corrupt dictionary body when the counts are already in the footer.
    if (!need_only_count)
    {
        /// File dictionaries apply to every record batch, including batches preceding them in the file.
        /// Deltas extend dictionaries in footer order. Each id permits only one non-delta batch.
        collectDictionaryFields(arrow_schema->fields);
        /// Subset reads: only the dictionaries the requested columns reference are decoded; the bodies of
        /// dictionaries used solely by unrequested top-level fields are skipped (see the loop below).
        auto temp_decoder = std::make_unique<ArrowIPC::RecordBatchDecoder>(*arrow_schema, format_settings, dictionaries);
        requested_field_target_types = temp_decoder->bindRequestedTypes(getPort().getHeader());
        dictionary_uses = temp_decoder->collectDictionaryUses(&requested_top_level_fields, &requested_field_target_types);
        UnorderedSetWithMemoryTracking<Int64> base_dictionary_ids;
        for (const auto & block : footer.dictionary_blocks)
        {
            seekable->seek(block.offset, SEEK_SET);
            ArrowIPC::MessageReader::Message msg;
            /// Bound the metadata read by the footer block's declared metadata size, so a malformed footer
            /// cannot make the reader allocate a huge metadata buffer from the length prefix at `block.offset`.
            if (!message_reader->readNextMessage(msg, block.metadata_length)
                || msg.header->header_type() != ArrowIPC::flatbuf::MessageHeader_DictionaryBatch)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Expected a dictionary batch in the Arrow file");

            const auto * dict_batch = msg.header->header_as_DictionaryBatch();
            const Int64 id = dict_batch->id();
            /// A dictionary referenced only by unrequested (skipped) top-level fields is never used by the
            /// chunk this query builds. Do not decode its body: that would be wasted work and could fail or
            /// allocate a large/corrupt dictionary for a column the query did not ask for. The next loop
            /// iteration seeks to the following block, so the unread body is harmless. Check this before any
            /// body-length/data validation so a missing/corrupt unrequested dictionary cannot fail a
            /// projected read.
            if (!dictionary_uses.contains(id))
                continue;
            if (!dict_batch->isDelta() && !base_dictionary_ids.insert(id).second)
                throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC file contains a replacement for dictionary id {}", id);
            /// The footer block fixes this message's body size; a message claiming a different (e.g. huge)
            /// body length is corrupt and would otherwise force reading past the footer-declared boundary.
            if (msg.body_length != block.body_length)
                throw Exception(
                    ErrorCodes::INCORRECT_DATA,
                    "Arrow IPC dictionary batch body length {} does not match the footer block length {}",
                    msg.body_length, block.body_length);
            decodeDictionaryBatch(*temp_decoder, *dict_batch, msg.body_length);
        }
    }
}

void ArrowIPCBlockInputFormat::decodeDictionaryBatch(
    ArrowIPC::RecordBatchDecoder & batch_decoder, const ArrowIPC::flatbuf::DictionaryBatch & dict_batch, Int64 body_length)
{
    const Int64 id = dict_batch.id();
    /// `DictionaryBatch.data` is optional in the FlatBuffer schema; reject a missing one rather than
    /// dereferencing null below.
    if (!dict_batch.data())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC dictionary batch has no data");
    /// Checked here rather than in `readNextMessage`, so a dictionary that is skipped is never validated.
    ArrowIPC::MessageReader::checkRecordBatchAlignment(*dict_batch.data());
    auto field_it = dictionary_value_fields.find(id);
    if (field_it == dictionary_value_fields.end())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC dictionary batch for unknown dictionary id {}", id);
    const ArrowIPC::ArrowField & value_field = field_it->second;

    /// Reject a batch declaring buffers/nodes beyond its single value field before materializing the body,
    /// so surplus buffers are never read or decompressed only to be ignored.
    const ArrowIPC::ArrowFields value_fields{value_field};
    batch_decoder.validateBatchLayout(*dict_batch.data(), value_fields);
    message_reader->readBody(*dict_batch.data(), body_length, body_buffer);

    /// Decode the values once for each use of this dictionary (the position of a field encoding it, with the
    /// requested type the field resolves there), so every field gets the decoding it would get for inline
    /// values in a record batch. The registered type must describe the registered column: the raw-byte
    /// rewrite the record-batch columns go through reinterprets fixed_size_binary values under an IPv6 /
    /// big-integer hint and re-declares values the decoder already converted or read raw, so
    /// `decodeDictionary` later builds its `LowCardinality` from a consistent (values, type) pair.
    for (const ArrowIPC::DictionaryUse & use : dictionary_uses.at(id))
    {
        auto decoded = batch_decoder.decodeDictionaryValues(
            *dict_batch.data(), body_buffer, value_field, use, &requested_field_target_types);
        ColumnWithTypeAndName values(decoded.column, decoded.type, value_field.name);
        /// No field: a dictionary is how a `LowCardinality` is written, and that wraps only numbers, strings,
        /// `Date` and `DateTime`, each of which has an Arrow type of its own. So a dictionary's values are
        /// never an opaque column, and the rewrite has no field metadata to act on here.
        /// A `Variant` is repaired later, on the materialized column: a dictionary nested in a composite is
        /// declared by its Arrow type, which a repaired value type would contradict.
        if (use.hint)
            reinterpretRawByteColumns(values, use.hint, /*field=*/nullptr, /*repair_variants=*/false);

        /// Arrow doesn't require dictionary values to be unique, and repeated values are allowed: `decodeDictionary`
        /// builds a `LowCardinality` by inserting the values into its own unique dictionary and remapping the indexes.
        dictionaries.set(id, use, {values.column, values.type, std::move(decoded.null_map)}, dict_batch.isDelta());
    }
}

namespace
{

RequestedTypeCastSettings requestedTypeCastSettings(const FormatSettings & format_settings)
{
    return {
        .null_as_default = format_settings.null_as_default,
        .case_insensitive = format_settings.arrow.case_insensitive_column_matching,
        .null_tuple_as_default = !format_settings.schema_inference_allow_nullable_tuple_type,
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
        .format_settings = &format_settings,
    };
}

/// An integer or float alternative strictly wider than a `width`-byte decoded integer.
bool variantElementWidensTo(const DataTypePtr & alternative, size_t width)
{
    const WhichDataType which(alternative);
    if (which.isFloat32())
        return width <= 2;
    if (which.isFloat64())
        return width <= 4;
    return which.isInteger() && alternative->getSizeOfValueInMemory() > width;
}

/// The natural pairing of a decoded element with an alternative: the alternative it was itself inferred as.
/// Decoded element names are unique (the decoder rejects a union whose children map to one ClickHouse type).
bool variantElementPrefersType(const DataTypePtr & decoded, const DataTypePtr & alternative)
{
    return ArrowIPC::stripHint(alternative)->getName() == decoded->getName();
}

/// Whether the rows of a column can be undefined with no null map left to say so. A union is decoded with
/// no requested type, so with `enable_nullable_tuple_type = 0` a nullable struct below it drops its null map
/// and the values of its fields under a NULL struct are the defaults the decoder left there: an empty value
/// in a variable binary field. Outside a union the decoder converts such a field itself, under its
/// invisible-rows mask.
enum class DroppedStructNulls : uint8_t
{
    Impossible, /// Not inside a `Variant` element, or structs keep their null maps.
    Element,    /// Never NULL itself: a `Variant` element (the union keeps its child's null map) or the entries of a Map.
    Possible,   /// Inside a `Variant` element, in rows no struct covers: an Array or Map empties the range of an undefined row.
    Above,      /// In the rows of a struct inside a `Variant` element.
};

DroppedStructNulls belowStruct(DroppedStructNulls state)
{
    if (state == DroppedStructNulls::Element)
        return DroppedStructNulls::Possible;
    return state == DroppedStructNulls::Possible ? DroppedStructNulls::Above : state;
}

DroppedStructNulls belowArray(DroppedStructNulls state)
{
    return state == DroppedStructNulls::Impossible ? state : DroppedStructNulls::Possible;
}

/// A NULL struct with a dropped null map holds the decoded default, while a plain column reads it as the requested default.
bool decodedDefaultConverts(const DataTypePtr & from, const DataTypePtr & to)
{
    const DataTypePtr from_leaf = ArrowIPC::stripHint(from);
    /// A struct is checked field by field, and an Array or Map default is empty.
    if (isTuple(from_leaf) || isArray(from_leaf) || isMap(from_leaf))
        return true;
    /// A nullable field keeps its own null map, which can mark such a slot valid: it then holds the nested default.
    const Field from_default = from_leaf->getDefault();
    const DataTypePtr to_leaf = ArrowIPC::stripHint(to);
    const WhichDataType which(to_leaf);
    /// A raw-byte field is re-declared, and its empty or zero value reads as the default.
    const bool raw = WhichDataType(from_leaf).isStringOrFixedString() && (which.isUUID() || which.isUUID2() || ArrowIPC::rawByteWidth(which) != 0);
    const Field converted = tryConvertFieldToType(raw ? to_leaf->getDefault() : from_default, *to);
    /// No null map is left to read NULL from, and NULL is also what an unimplemented conversion returns.
    return !converted.isNull() && converted == to->getDefault();
}

std::optional<DataTypes> variantElementTargets(
    const DataTypeVariant & from, const DataTypeVariant & to, bool case_insensitive, DroppedStructNulls nulls);
bool variantElementMatchesType(
    const DataTypePtr & decoded, const DataTypePtr & alternative, bool case_insensitive, DroppedStructNulls nulls);

/// The tuple cast defaults a target field the source lacks, so each field of a named target tuple must be
/// found in a named decoded struct the way the cast matches it.
bool variantElementCompositeMatchesType(
    const DataTypePtr & decoded, const DataTypePtr & to, bool case_insensitive, DroppedStructNulls nulls)
{
    const auto child_matches = [&](const DataTypePtr & from_child, const DataTypePtr & to_child, DroppedStructNulls child_nulls)
    {
        const DataTypePtr from_leaf = ArrowIPC::stripHint(from_child);
        /// An Arrow `null` child holds only NULLs, which the cast converts as in a plain column.
        if (isNothing(from_leaf))
            return true;
        /// A struct below the element has no null map left to fill a requested `Nullable` struct.
        if (child_nulls != DroppedStructNulls::Impossible && isTuple(from_leaf) && to_child->isNullable())
            return false;
        if (child_nulls == DroppedStructNulls::Above && !decodedDefaultConverts(from_child, to_child))
            return false;
        /// The cast copies an unchanged struct, Array or Map with whatever its NULL structs hold.
        if (child_nulls != DroppedStructNulls::Impossible && (isTuple(from_leaf) || isArray(from_leaf) || isMap(from_leaf)))
            return variantElementCompositeMatchesType(from_leaf, ArrowIPC::stripHint(to_child), case_insensitive, child_nulls);
        return variantElementMatchesType(from_leaf, to_child, case_insensitive, child_nulls);
    };

    if (const auto * from_arr = typeid_cast<const DataTypeArray *>(decoded.get()))
    {
        const auto * to_arr = typeid_cast<const DataTypeArray *>(to.get());
        return to_arr && child_matches(from_arr->getNestedType(), to_arr->getNestedType(), belowArray(nulls));
    }
    if (const auto * from_map = typeid_cast<const DataTypeMap *>(decoded.get()))
    {
        const auto * to_map = typeid_cast<const DataTypeMap *>(to.get());
        return to_map && child_matches(from_map->getKeyType(), to_map->getKeyType(), belowArray(nulls))
            && child_matches(from_map->getValueType(), to_map->getValueType(), belowArray(nulls));
    }
    if (const auto * from_nested = typeid_cast<const DataTypeVariant *>(decoded.get()))
    {
        const auto * to_nested = typeid_cast<const DataTypeVariant *>(to.get());
        const DroppedStructNulls nested_nulls = nulls == DroppedStructNulls::Impossible ? nulls : DroppedStructNulls::Element;
        return to_nested && variantElementTargets(*from_nested, *to_nested, case_insensitive, nested_nulls).has_value();
    }

    const auto * from_tup = typeid_cast<const DataTypeTuple *>(decoded.get());
    const auto * to_tup = typeid_cast<const DataTypeTuple *>(to.get());
    if (!from_tup || !to_tup)
        return false;
    const DataTypes & from_elements = from_tup->getElements();
    const DataTypes & to_elements = to_tup->getElements();
    if (to_tup->hasExplicitNames() && from_tup->hasExplicitNames())
    {
        if (to_elements.empty())
            return false;
        bool ambiguous = false;
        const auto positions = DataTypeTuple::matchElementsByName(
            from_tup->getElementNames(), to_tup->getElementNames(), case_insensitive, &ambiguous);
        if (ambiguous)
            return false;
        for (size_t i = 0; i < to_elements.size(); ++i)
            if (!positions[i] || !child_matches(from_elements[*positions[i]], to_elements[i], belowStruct(nulls)))
                return false;
        return true;
    }
    if (from_elements.size() != to_elements.size())
        return false;
    for (size_t i = 0; i < to_elements.size(); ++i)
        if (!child_matches(from_elements[i], to_elements[i], belowStruct(nulls)))
            return false;
    return true;
}

/// Whether a decoded `Variant` element can be repaired into a requested alternative: its own decoded type,
/// otherwise only an alternative the ordinary (non-union) Arrow column path already reaches from `decoded`.
/// Two exclusions whose reason the arms below do not show: a `UInt8` value outside 0/1 would render as
/// `true` under the equal-comparing `Bool`; and `Date32` decoding is
/// hint-dependent (range-checked, saturated or verbatim) while this layer supplies no hint, whereas the
/// admitted widenings read no hint and are in range at every scale.
bool variantElementMatchesType(
    const DataTypePtr & decoded, const DataTypePtr & alternative, bool case_insensitive, DroppedStructNulls nulls)
{
    const DataTypePtr to = ArrowIPC::stripHint(alternative);
    const WhichDataType from(decoded);
    const WhichDataType which(to);

    /// An element admitted by no arm must still claim its own alternative, or it leaves a sibling ambiguous.
    if (variantElementPrefersType(decoded, alternative))
        return true;
    if (from.isTuple() || from.isArray() || from.isMap() || from.isVariant())
        return variantElementCompositeMatchesType(decoded, to, case_insensitive, nulls);
    if (isBool(decoded))
        return which.isUInt8() || which.isEnum8() || variantElementWidensTo(to, 0);
    if (from.isInt8() || from.isUInt8())
        return which.isInt8() || (which.isUInt8() && !isBool(to)) || which.isEnum8() || variantElementWidensTo(to, 1);
    if (from.isInt16() || from.isUInt16())
        return which.isInt16() || which.isUInt16() || which.isEnum16() || variantElementWidensTo(to, 2)
            || (from.isUInt16() && which.isDate());
    if (from.isInt32() || from.isUInt32())
        return which.isInt32() || which.isUInt32() || variantElementWidensTo(to, 4)
            || (from.isUInt32() && (which.isIPv4() || which.isDateTime() || which.isDateTime64()));
    if (from.isInt64() || from.isUInt64())
        return which.isInt64() || which.isUInt64() || variantElementWidensTo(to, 8)
            || (from.isInt64() && which.isInterval());
    if (from.isFloat32())
        return which.isFloat32() || which.isFloat64();
    if (from.isFloat64())
        return which.isFloat64();
    if (from.isString())
        return which.isStringOrFixedString() || ArrowIPC::rawByteWidth(which) != 0;
    if (from.isFixedString())
    {
        const size_t n = assert_cast<const DataTypeFixedString &>(*decoded).getN();
        if (which.isFixedString())
            return assert_cast<const DataTypeFixedString &>(*to).getN() == n;
        return which.isString() || ((which.isUUID() || which.isUUID2()) && n == 16) || ArrowIPC::rawByteWidth(which) == n;
    }
    /// `UUID` and `UUID2` hold the same canonical value, so an explicit schema may request either one for the
    /// other, as for a plain column; the element cast swaps the halves of the in-memory layout. The element's own
    /// type stays preferred, so a request naming both keeps each element under its declared type.
    if (from.isUUID() || from.isUUID2())
        return which.isUUID() || which.isUUID2() || which.isString();
    if (from.isDecimal())
        return which.isDecimal();
    /// Another scale or time zone is what the flat column path returns for the same request.
    if (from.isDateTime())
        return which.isDateTime() || which.isDateTime64();
    if (from.isDateTime64())
        return which.isDateTime64();
    if (from.isTime64())
        return which.isTime64();
    return false;
}

/// The alternative each element of a decoded `Variant` must be repaired into, in the decoded type's global
/// order, null where nothing is forced. `Variant` sorts its alternatives, so the positional correspondence
/// between Arrow union children and requested alternatives is lost and is reconstructed structurally here;
/// an element whose correspondence stays ambiguous is left unassigned, so no guess is ever made. Two
/// elements are never left on one alternative name: `DataTypeVariant` deduplicates by name while the column
/// keeps one element per union child, so a shared name would describe a column whose layout contradicts its
/// type.
/// `std::nullopt` when an element would end up under a type the request does not name.
std::optional<DataTypes> variantElementTargets(
    const DataTypeVariant & from, const DataTypeVariant & to, bool case_insensitive, DroppedStructNulls nulls)
{
    const DataTypes & elements = from.getVariants();
    const DataTypes & alternatives = to.getVariants();
    DataTypes targets(elements.size());

    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> candidates(elements.size());
    for (size_t e = 0; e < elements.size(); ++e)
        for (size_t a = 0; a < alternatives.size(); ++a)
            if (variantElementMatchesType(elements[e], alternatives[a], case_insensitive, nulls))
                candidates[e].push_back(a);

    const auto preferred_candidates = [&](size_t e)
    {
        VectorWithMemoryTracking<size_t> preferred;
        for (const size_t a : candidates[e])
            if (variantElementPrefersType(elements[e], alternatives[a]))
                preferred.push_back(a);
        return preferred;
    };
    /// Erasing the taken alternative elsewhere is what keeps two elements off one alternative.
    const auto take = [&](size_t e, size_t a)
    {
        targets[e] = alternatives[a];
        for (size_t other = 0; other < elements.size(); ++other)
            if (other != e)
                std::erase(candidates[other], a);
    };

    bool changed = true;
    while (changed)
    {
        changed = false;
        for (size_t e = 0; e < elements.size(); ++e)
        {
            if (targets[e] || candidates[e].size() != 1)
                continue;
            take(e, candidates[e].front());
            changed = true;
        }

        if (changed)
            continue;

        for (size_t e = 0; e < elements.size() && !changed; ++e)
        {
            if (targets[e] || candidates[e].size() < 2)
                continue;
            /// A lone preference is never contested: the decoded element names are pairwise distinct.
            const VectorWithMemoryTracking<size_t> preferred = preferred_candidates(e);
            if (preferred.size() != 1)
                continue;
            take(e, preferred.front());
            changed = true;
        }
    }

    /// Every duplicate pairs one assigned name with one decoded name, so each pass drops at least one
    /// assignment and the loop terminates; the worst case is no assignment, which leaves the column as decoded.
    for (bool dropped = true; dropped;)
    {
        dropped = false;
        VectorWithMemoryTracking<bool> drop(elements.size(), false);
        for (size_t e = 0; e < elements.size(); ++e)
            for (size_t other = 0; targets[e] && other < elements.size(); ++other)
                if (other != e && (targets[other] ? targets[other] : elements[other])->getName() == targets[e]->getName())
                    drop[e] = true;
        for (size_t e = 0; e < elements.size(); ++e)
            if (drop[e])
            {
                targets[e] = nullptr;
                dropped = true;
            }
    }

    /// By full name, as the cast pairs `Variant` alternatives; it rejects a type the request does not name.
    for (size_t e = 0; e < elements.size(); ++e)
    {
        const DataTypePtr & landed = targets[e] ? targets[e] : elements[e];
        bool requested = false;
        for (const DataTypePtr & alternative : alternatives)
            requested |= alternative->getName() == landed->getName();
        if (!requested)
            return std::nullopt;
    }

    return targets;
}

std::pair<ColumnPtr, DataTypePtr> repairVariantElements(
    const ColumnPtr & col, const DataTypePtr & from_type, const DataTypeVariant & from_variant,
    const DataTypeVariant & to_variant, bool case_insensitive, const FormatSettings & format_settings);

/// The schema field of the `i`-th child, or null when the field is unknown or does not have that child.
/// Walking the fields alongside the types lets a leaf read its own metadata; a null field simply means no
/// metadata is available and the leaf behaves as it did before.
/// A `RunEndEncoded` field decodes to a column of its values field's shape, so metadata walks look through it.
const ArrowIPC::ArrowField * skipRunEndEncoded(const ArrowIPC::ArrowField * field)
{
    while (field && !field->dictionary && field->type.kind == ArrowIPC::TypeKind::RunEndEncoded)
        field = &field->type.children.at(1);
    return field;
}

const ArrowIPC::ArrowField * childField(const ArrowIPC::ArrowField * field, size_t i)
{
    field = skipRunEndEncoded(field);
    if (!field || i >= field->type.children.size())
        return nullptr;
    return skipRunEndEncoded(&field->type.children[i]);
}

/// Recursively rewrite the raw-byte leaves (fixed_size_binary / binary) of a decoded column into the
/// UUID / IPv6 / big-integer types the requested `to_type` asks for, descending through Nullable, Array,
/// Tuple and Map so nested shapes convert too. Anything not recognised is returned unchanged for the
/// subsequent `castColumn`. Returns the (possibly rewritten) column and its new type.
/// The walk follows the decoded (source) shape and resolves each level's requested type with the same
/// hint helpers the decoder's recursion uses (`arrayElementHint`, `tupleElementHints`, `mapEntriesHint`,
/// `stripHint`): the decoder converts binary leaves under those rules — by tuple element name, through
/// `Nullable`/`LowCardinality` wrappers — so this rewrite must resolve targets identically, or a
/// converted leaf (physically typed, still declared by its Arrow type) would reach `castColumn`
/// unreconciled.
/// `ancestor_nulls` (may be null) marks rows that are null at an enclosing Nullable level: the Arrow spec
/// leaves the bytes of such rows undefined, so the leaf width sniff must not let them force the String
/// fallback (and text-parsing of the whole column in the cast); their values decode as type defaults.
/// Only row-aligned levels propagate it — an Array/Map child lives in a different row space.
std::pair<ColumnPtr, DataTypePtr> reinterpretRawBytes(
    const ColumnPtr & col, const DataTypePtr & from_type, const DataTypePtr & to_type,
    const std::optional<NullMapView> & ancestor_nulls, bool case_insensitive, const ArrowIPC::ArrowField * field,
    const FormatSettings & format_settings, bool repair_variants,
    DroppedStructNulls dropped_struct_nulls = DroppedStructNulls::Impossible)
{
    field = skipRunEndEncoded(field);
    const DataTypePtr from_no_null = removeNullable(from_type);

    const auto * from_arr = typeid_cast<const DataTypeArray *>(from_no_null.get());
    const auto * from_tup = typeid_cast<const DataTypeTuple *>(from_no_null.get());
    const auto * from_map = typeid_cast<const DataTypeMap *>(from_no_null.get());

    /// Schema inference can wrap a composite in Nullable (e.g. `Nullable(Tuple(...))`). The composite
    /// recursion below matches on the unwrapped column, so peel a Nullable column wrapper here first and
    /// restore it afterwards (dropping it if the reinterpreted composite cannot itself be Nullable).
    if (from_arr || from_tup || from_map)
    {
        if (const auto * col_nullable = typeid_cast<const ColumnNullable *>(col.get()))
        {
            /// The peeled wrapper's nulls make the rows under them invisible for every row-aligned
            /// descendant; compose them into the inherited set.
            NullMap combined_storage;
            const std::optional<NullMapView> own_nulls = col_nullable->tryGetNullMapData();
            std::optional<NullMapView> combined = own_nulls ? ArrowIPC::unionNullMaps(*own_nulls, ancestor_nulls, combined_storage) : ancestor_nulls;
            auto [new_nested, new_nested_type]
                = reinterpretRawBytes(
                    col_nullable->getNestedColumnPtr(), from_no_null, to_type, combined, case_insensitive, field, format_settings,
                    repair_variants, dropped_struct_nulls);
            /// A leaf the decoder already converted comes back with the same column but a new type, so
            /// change detection must look at both.
            if (new_nested.get() == col_nullable->getNestedColumnPtr().get() && new_nested_type.get() == from_no_null.get())
                return {col, from_type};
            if (new_nested->canBeInsideNullable())
                return {ColumnNullable::create(new_nested, col_nullable->tryGetNullMapColumnPtr()),
                        make_intrusive<DataTypeNullable>(new_nested_type)};
            return {std::move(new_nested), std::move(new_nested_type)};
        }
    }

    if (from_arr)
    {
        const DataTypePtr elem_target = ArrowIPC::arrayElementHint(to_type);
        if (!elem_target)
            return {col, from_type};
        const auto & col_arr = assert_cast<const ColumnArray &>(*col);
        auto [new_data, new_data_type] = reinterpretRawBytes(
            col_arr.getDataPtr(), from_arr->getNestedType(), elem_target, /*ancestor_nulls=*/std::nullopt, case_insensitive,
            childField(field, 0), format_settings, repair_variants, belowArray(dropped_struct_nulls));
        if (new_data.get() == col_arr.getDataPtr().get() && new_data_type.get() == from_arr->getNestedType().get())
            return {col, from_type};
        /// The immutable factory shares both children; `IColumn::mutate` here would deep-clone the
        /// (possibly unchanged and shared) element column just to rewrap it.
        auto new_arr = ColumnArray::create(new_data, col_arr.getOffsetsPtr());
        return {std::move(new_arr), make_intrusive<DataTypeArray>(new_data_type)};
    }

    if (from_tup)
    {
        const auto & col_tup = assert_cast<const ColumnTuple &>(*col);
        const auto & from_elems = from_tup->getElements();
        const auto & from_names = from_tup->getElementNames();
        Columns new_cols(from_elems.size());
        DataTypes new_types(from_elems.size());
        bool changed = false;
        const DataTypes elem_targets
            = ArrowIPC::tupleElementHints(to_type, from_names, /*by_position=*/!from_tup->hasExplicitNames(), case_insensitive);
        for (size_t i = 0; i < from_elems.size(); ++i)
        {
            /// Resolve the element's target exactly as the decoder did when it decoded this element: by
            /// name for a named target Tuple (so reordered or subset targets pair correctly), by position
            /// for an unnamed one, and also by position for a struct with empty or repeated field names,
            /// which is decoded as an unnamed Tuple. An element the request does not mention stays as decoded.
            const DataTypePtr & elem_target = elem_targets[i];
            if (elem_target)
            {
                auto [c, t] = reinterpretRawBytes(
                    col_tup.getColumnPtr(i), from_elems[i], elem_target, ancestor_nulls, case_insensitive,
                    childField(field, i), format_settings, repair_variants, belowStruct(dropped_struct_nulls));
                changed |= c.get() != col_tup.getColumnPtr(i).get() || t.get() != from_elems[i].get();
                new_cols[i] = std::move(c);
                new_types[i] = std::move(t);
            }
            else
            {
                new_cols[i] = col_tup.getColumnPtr(i);
                new_types[i] = from_elems[i];
            }
        }
        if (!changed)
            return {col, from_type};
        DataTypePtr new_tuple_type = from_tup->hasExplicitNames()
            ? make_intrusive<DataTypeTuple>(new_types, from_names)
            : make_intrusive<DataTypeTuple>(new_types);
        return {ColumnTuple::create(new_cols), std::move(new_tuple_type)};
    }

    if (from_map)
    {
        const DataTypePtr entries_target = ArrowIPC::mapEntriesHint(to_type);
        if (!entries_target)
            return {col, from_type};
        const auto & col_entries = assert_cast<const ColumnMap &>(*col).getNestedColumn();
        /// A Map is physically an Array(Tuple(key, value)); recurse into the entries so raw-byte keys/values
        /// convert, then rewrap. The entries are never NULL, so no struct covers the keys and values.
        auto from_entries = make_intrusive<DataTypeTuple>(DataTypes{from_map->getKeyType(), from_map->getValueType()});
        auto [new_entries, new_entries_type] = reinterpretRawBytes(
            col_entries.getDataPtr(), from_entries, entries_target, /*ancestor_nulls=*/std::nullopt, case_insensitive,
            childField(field, 0), format_settings, repair_variants,
            dropped_struct_nulls == DroppedStructNulls::Impossible ? dropped_struct_nulls : DroppedStructNulls::Element);
        if (new_entries.get() == col_entries.getDataPtr().get() && new_entries_type.get() == from_entries.get())
            return {col, from_type};
        const auto & new_tuple = assert_cast<const DataTypeTuple &>(*new_entries_type);
        auto new_map_type = make_intrusive<DataTypeMap>(new_tuple.getElement(0), new_tuple.getElement(1));
        return {ColumnMap::create(ColumnArray::create(new_entries, col_entries.getOffsetsPtr())), std::move(new_map_type)};
    }

    if (const auto * from_variant = typeid_cast<const DataTypeVariant *>(from_no_null.get()))
    {
        const DataTypePtr to_stripped = ArrowIPC::stripHint(to_type);
        const auto * to_variant = typeid_cast<const DataTypeVariant *>(to_stripped.get());
        if (!to_variant || !repair_variants)
            return {col, from_type};
        return repairVariantElements(col, from_type, *from_variant, *to_variant, case_insensitive, format_settings);
    }

    /// Leaf. The target is the innermost requested type, `Nullable`/`LowCardinality`-transparent like
    /// every decoder hint (`LowCardinality(IPv6)` requests the same raw bytes as `IPv6`; the later cast
    /// restores the wrappers).
    const DataTypePtr to_leaf = ArrowIPC::stripHint(to_type);

    const auto * nullable = typeid_cast<const ColumnNullable *>(col.get());
    const IColumn & nested = nullable ? nullable->getNestedColumn() : *col;
    std::optional<NullMapView> null_map;
    if (nullable)
        null_map = nullable->tryGetNullMapData();
    /// A rewritten leaf keeps the source column's Nullable wrapper; the request's own wrappers are
    /// restored by the later cast.
    const auto with_source_nullability = [&](DataTypePtr type) -> DataTypePtr
    {
        return nullable ? make_intrusive<DataTypeNullable>(std::move(type)) : type;
    };

    /// A `date32` under a Decimal hint was read as the raw day number (`date32_as_number` in the
    /// decoder), and no `Date32` -> Decimal cast exists; re-declare the (physically `Int32`) column as
    /// `Int32` so the ordinary Int -> Decimal cast finishes the conversion.
    if (WhichDataType(from_no_null).isDate32() && isDecimal(to_leaf))
        return {col, with_source_nullability(make_intrusive<DataTypeInt32>())};

    /// The leaf's undefined rows are those null at its own level or at any enclosing level; both must be
    /// exempt from the width sniff and decode as defaults.
    NullMap combined_storage;
    const auto undefined_rows = [&]() -> std::optional<NullMapView>
    {
        return null_map ? ArrowIPC::unionNullMaps(*null_map, ancestor_nulls, combined_storage) : ancestor_nulls;
    };

    /// A column with no Arrow mapping that the writer wrote with `serializeBinary` carries the ClickHouse
    /// type it came from. Its bytes are not text, so the cast the caller applies to a `String` column - the
    /// text parser - cannot read them; deserialize them here instead, where the type travels with the
    /// column and the two cannot disagree.
    if (field && field->type.kind == ArrowIPC::TypeKind::Binary)
    {
        if (const auto * str = typeid_cast<const ColumnString *>(&nested))
        {
            /// The tag names the type with its custom name (e.g. `SimpleAggregateFunction`), which `stripHint` drops.
            const DataTypePtr tagged_type = removeLowCardinalityAndNullable(to_type);
            if (MutableColumnPtr typed
                = ArrowIPC::deserializeOpaqueBinaryLeaf(*str, undefined_rows(), tagged_type, *field, format_settings))
            {
                if (nullable && to_leaf->canBeInsideNullable())
                    return {ColumnNullable::create(std::move(typed), nullable->tryGetNullMapColumnPtr()),
                            make_intrusive<DataTypeNullable>(to_leaf)};
                return {ColumnPtr(std::move(typed)), tagged_type};
            }
        }
    }

    const WhichDataType which(to_leaf);
    const bool raw_target = which.isUUID() || which.isUUID2() || ArrowIPC::rawByteWidth(which) != 0;
    if (!raw_target)
        return {col, from_type};

    /// The decoder already converts a variable binary leaf whose type hint reaches it (mask-aware, so
    /// it also covers invisibility this phase cannot see: dropped struct null maps, masked list
    /// ranges); only the declared type needs reconciling then.
    /// `UUID` and `UUID2` share `ColumnVector<UUID>` but store the two 64-bit halves in the opposite
    /// order, so the physical column type cannot tell them apart: a column decoded as one of them and
    /// requested as the other must not be relabeled, the later cast performs the swap.
    const WhichDataType from_which(from_no_null);
    const bool uuid_layout_differs = (from_which.isUUID() && which.isUUID2()) || (from_which.isUUID2() && which.isUUID());
    if (!uuid_layout_differs && nested.getDataType() == to_leaf->getTypeId())
    {
        if (from_no_null->equals(*to_leaf))
            return {col, from_type};
        return {col, with_source_nullability(to_leaf)};
    }

    MutableColumnPtr typed;
    if (const auto * fixed = typeid_cast<const ColumnFixedString *>(&nested))
    {
        typed = ArrowIPC::reinterpretFixedStringLeaf(*fixed, to_leaf);
    }
    else if (const auto * str = typeid_cast<const ColumnString *>(&nested))
    {
        std::optional<NullMapView> undefined = undefined_rows();
        NullMap with_dropped_struct_nulls;
        if (dropped_struct_nulls == DroppedStructNulls::Above)
        {
            /// The empty value is what the decoder left in a row under a NULL struct whose null map it dropped.
            /// It is exempt from the width sniff and decodes as the default, as the same struct does in a plain
            /// column; no value of a raw-byte type is empty, so no defined value is reinterpreted by this.
            const size_t rows = str->size();
            with_dropped_struct_nulls.resize(rows);
            for (size_t i = 0; i < rows; ++i)
                with_dropped_struct_nulls[i] = (undefined && (*undefined)[i]) || str->getDataAt(i).empty();
            undefined = with_dropped_struct_nulls;
        }
        typed = ArrowIPC::reinterpretStringLeaf(*str, undefined, to_leaf);
    }
    if (!typed)
        return {col, from_type};

    ColumnPtr result = std::move(typed);
    if (nullable)
        result = ColumnNullable::create(result, nullable->tryGetNullMapColumnPtr());
    return {std::move(result), with_source_nullability(to_leaf)};
}

/// Rebuild a decoded `Variant` column with each element under the alternative the requested `Variant`
/// forces on it, or return the input unchanged. A `Variant` -> `Variant` cast only appends alternatives.
std::pair<ColumnPtr, DataTypePtr> repairVariantElements(
    const ColumnPtr & col, const DataTypePtr & from_type, const DataTypeVariant & from_variant,
    const DataTypeVariant & to_variant, bool case_insensitive, const FormatSettings & format_settings)
{
    const DataTypes & elements = from_variant.getVariants();
    const DroppedStructNulls dropped_struct_nulls = format_settings.schema_inference_allow_nullable_tuple_type
        ? DroppedStructNulls::Impossible : DroppedStructNulls::Element;
    const std::optional<DataTypes> maybe_targets = variantElementTargets(from_variant, to_variant, case_insensitive, dropped_struct_nulls);
    if (!maybe_targets)
        return {col, from_type};
    const DataTypes & targets = *maybe_targets;
    bool any_change = false;
    for (size_t g = 0; g < elements.size() && !any_change; ++g)
        any_change = targets[g] && targets[g]->getName() != elements[g]->getName();
    if (!any_change)
        return {col, from_type};

    const auto & variant_col = assert_cast<const ColumnVariant &>(*col);
    const size_t num_elements = variant_col.getNumVariants();
    const RequestedTypeCastSettings cast_settings = requestedTypeCastSettings(format_settings);

    Columns new_elements(num_elements);
    DataTypes new_types(num_elements);
    for (size_t local = 0; local < num_elements; ++local)
    {
        /// Element columns are in Arrow child order while the decoded alternatives are sorted by name.
        const size_t global = variant_col.globalDiscriminatorByLocal(static_cast<ColumnVariant::Discriminator>(local));
        const DataTypePtr & from_element = elements[global];
        ColumnPtr element = variant_col.getVariantPtrByLocalDiscriminator(local);
        DataTypePtr element_type = from_element;
        if (const DataTypePtr & target = targets[global])
        {
            /// The ordinary recursion, so a raw-byte element converts as the same bytes would in a plain
            /// column; an element holds only its rows' values, so no ancestor nulls, and its only undefined
            /// values are those under a NULL struct inside it (see `DroppedStructNulls`).
            /// No field: a union is decoded without consulting its children's `clickhouse.opaque` tags.
            std::tie(element, element_type) = reinterpretRawBytes(
                element, from_element, target, /*ancestor_nulls=*/std::nullopt, case_insensitive, /*field=*/nullptr,
                format_settings, /*repair_variants=*/true, dropped_struct_nulls);
            /// By name, not `equals`: `Bool` and `UInt8` compare equal yet the element must end up under
            /// exactly the requested one.
            if (element_type->getName() != target->getName())
            {
                ColumnWithTypeAndName cast_element{element, element_type, ""};
                castColumnToRequestedType(cast_element, target, cast_settings);
                element = std::move(cast_element.column);
                element_type = target;
            }
        }
        new_elements[local] = std::move(element);
        new_types[local] = std::move(element_type);
    }

    auto new_variant_type = make_intrusive<DataTypeVariant>(new_types);
    const DataTypes & new_alternatives = new_variant_type->getVariants();
    chassert(new_alternatives.size() == new_types.size());
    VectorWithMemoryTracking<ColumnVariant::Discriminator> new_local_to_global(num_elements);
    for (size_t local = 0; local < num_elements; ++local)
        for (size_t global = 0; global < new_alternatives.size(); ++global)
            if (new_alternatives[global]->getName() == new_types[local]->getName())
                new_local_to_global[local] = static_cast<ColumnVariant::Discriminator>(global);

    auto new_column = ColumnVariant::create(
        variant_col.getLocalDiscriminatorsPtr(), variant_col.getOffsetsPtr(), new_elements, new_local_to_global);
    return {std::move(new_column), std::move(new_variant_type)};
}

}

namespace
{

void reinterpretRawByteColumnsImpl(
    ColumnWithTypeAndName & column, const DataTypePtr & to_type, const ArrowIPC::ArrowField * field, const FormatSettings & format_settings,
    bool repair_variants)
{
    const auto * constant = typeid_cast<const ColumnConst *>(column.column.get());
    auto [new_column, new_type] = reinterpretRawBytes(
        constant ? constant->getDataColumnPtr() : column.column, column.type, to_type,
        /*ancestor_nulls=*/std::nullopt, format_settings.arrow.case_insensitive_column_matching, field, format_settings, repair_variants);
    if (constant)
        new_column = ColumnConst::create(new_column, constant->size());
    column.column = std::move(new_column);
    column.type = std::move(new_type);
}

}

void ArrowIPCBlockInputFormat::reinterpretRawByteColumns(
    ColumnWithTypeAndName & column, const DataTypePtr & to_type, const ArrowIPC::ArrowField * field, bool repair_variants) const
{
    reinterpretRawByteColumnsImpl(column, to_type, field, format_settings, repair_variants);
}

ColumnPtr ArrowIPCBlockInputFormat::decodeGeoColumn(const ColumnPtr & source, const GeoColumnMetadata & geo_metadata, bool precise_float_parsing)
{
    DataTypePtr type = getGeoDataType(geo_metadata.type);
    MutableColumnPtr column = type->createColumn();

    const IColumn * data = source.get();
    const ColumnNullable * nullable = nullptr;
    if (source->isNullable())
    {
        nullable = &assert_cast<const ColumnNullable &>(*source);
        data = &nullable->getNestedColumn();
    }
    /// The schema-level "geo" metadata is untrusted: a file may tag a non-binary field (e.g. an Int32 or a
    /// list) as geometry. Reject it with a clean INCORRECT_DATA instead of letting the cast below misbehave
    /// (a bad-cast exception in checked builds, undefined behavior in release). WKB/WKT geometry is always a
    /// variable-length binary column, which decodes to ColumnString.
    const auto * strings_ptr = typeid_cast<const ColumnString *>(data);
    if (!strings_ptr)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow column tagged as geometry in the \"geo\" metadata must decode to a binary/string column, but got {}",
            data->getName());
    const auto & strings = *strings_ptr;

    for (size_t i = 0; i < strings.size(); ++i)
    {
        if (nullable && nullable->isNullAt(i))
        {
            column->insertDefault();
            continue;
        }
        const std::string_view ref = strings.getDataAt(i);
        ReadBuffer in_buffer(const_cast<char *>(ref.data()), ref.size(), 0);
        GeometricObject object = geo_metadata.encoding == GeoEncoding::WKB
            ? parseWKBFormat(in_buffer) : parseWKTFormat(in_buffer, precise_float_parsing);
        appendObjectToGeoColumn(object, geo_metadata.type, *column);
    }
    return column;
}

Chunk ArrowIPCBlockInputFormat::buildChunk(ArrowIPC::RecordBatchDecoder::DecodedColumns & decoded, size_t num_rows)
{
    return ArrowIPC::buildChunk(
        getPort().getHeader(),
        decoded,
        num_rows,
        format_settings,
        format_settings.arrow.allow_missing_columns,
        geo_columns,
        format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr);
}

Chunk ArrowIPC::buildChunk(
    const Block & header,
    RecordBatchDecoder::DecodedColumns & decoded,
    size_t num_rows,
    const FormatSettings & format_settings,
    bool allow_missing_columns,
    const UnorderedMapWithMemoryTracking<String, GeoColumnMetadata> & geo_columns,
    BlockMissingValues * block_missing_values_ptr)
{
    const bool case_insensitive = format_settings.arrow.case_insensitive_column_matching;
    UnorderedMapWithMemoryTracking<String, size_t> name_to_index;
    UnorderedMapWithMemoryTracking<String, VectorWithMemoryTracking<size_t>> lowercase_name_to_indices;
    name_to_index.reserve(decoded.size());
    for (size_t i = 0; i < decoded.size(); ++i)
    {
        name_to_index.emplace(decoded[i].name, i);
        if (case_insensitive)
            lowercase_name_to_indices[boost::to_lower_copy(decoded[i].name)].push_back(i);
    }
    /// The decoded column spelled like `name`, else, with case-insensitive matching, the only one that differs from it only by case.
    auto find_decoded = [&](const String & name) -> std::optional<size_t>
    {
        if (auto it = name_to_index.find(name); it != name_to_index.end())
            return it->second;
        if (!case_insensitive)
            return {};
        auto it = lowercase_name_to_indices.find(boost::to_lower_copy(name));
        if (it == lowercase_name_to_indices.end())
            return {};
        if (it->second.size() > 1)
            DataTypeTuple::throwAmbiguousCaseInsensitiveName(name, decoded[it->second[0]].name, decoded[it->second[1]].name);
        return it->second.front();
    };

    /// Cache of `Nested`/struct table extractors keyed by the decoded column of the nested table.
    /// The backing block must outlive the extractor (it holds a reference into it), so keep both.
    UnorderedMapWithMemoryTracking<size_t, std::pair<std::shared_ptr<Block>, std::shared_ptr<NestedColumnExtractHelper>>> nested_extractors;

    const RequestedTypeCastSettings cast_settings = requestedTypeCastSettings(format_settings);

    Columns columns;
    columns.reserve(header.columns());
    for (size_t i = 0; i < header.columns(); ++i)
    {
        const ColumnWithTypeAndName & header_column = header.getByPosition(i);

        ColumnWithTypeAndName column;
        /// Set only for a column taken whole from the batch. A column extracted out of a flattened Nested
        /// table below is a piece of another field, so it has no field of its own to read metadata from.
        const ArrowIPC::ArrowField * src_field = nullptr;
        /// The name of the column in the file, the key of the GeoParquet metadata.
        String name_in_file;
        const auto decoded_index = find_decoded(header_column.name);
        if (!decoded_index)
        {
            bool read_from_nested = false;

            /// A subcolumn of a `Nested`/struct field: `table.a` is extracted from the Arrow field `table`, the shortest
            /// prefix of the name that is a field with this subcolumn.
            for (const auto & [table_name, _] : Nested::getAllColumnAndSubcolumnPairs(header_column.name))
            {
                const auto nested_index = find_decoded(String(table_name));
                if (!nested_index)
                    continue;
                auto extractor_it = nested_extractors.find(*nested_index);
                if (extractor_it == nested_extractors.end())
                {
                    auto & src = decoded[*nested_index];
                    ColumnWithTypeAndName nested_column(src.column, src.type, src.name);

                    auto block = std::make_shared<Block>(Block({std::move(nested_column)}));
                    auto helper = std::make_shared<NestedColumnExtractHelper>(*block, case_insensitive);
                    extractor_it = nested_extractors.emplace(*nested_index, std::make_pair(block, helper)).first;
                }
                /// The requested spelling, not the lower-cased one: the helper matches names
                /// case-insensitively itself, and an exact element name outranks a folded match.
                if (auto nested_column = extractor_it->second.second->extractColumn(header_column.name, &name_in_file))
                {
                    column = *nested_column;
                    if (case_insensitive)
                        column.name = header_column.name;
                    read_from_nested = true;
                    break;
                }
            }
            if (!read_from_nested)
            {
                columns.push_back(createMissingColumn(header_column, num_rows, allow_missing_columns, i, block_missing_values_ptr));
                continue;
            }
        }
        else
        {
            auto & src = decoded[*decoded_index];
            column = ColumnWithTypeAndName(src.column, src.type, src.name);
            src_field = src.field;
            name_in_file = src.name;
        }

        /// GeoParquet: parse the WKB/WKT binary column into the geo type (declared in the schema-level
        /// "geo" metadata, or implied by a `Geometry` header type hint).
        auto geo_it = geo_columns.find(name_in_file);
        /// A native (GeoArrow) encoding is nested lists of `struct<x, y>` with the same layout as
        /// the geo type, so it is converted to the geo type by a cast (and then to the requested
        /// type, e.g. `Geometry`, below).
        if (geo_it != geo_columns.end() && geo_it->second.encoding == GeoEncoding::Native)
        {
            const DataTypePtr geo_type = getGeoDataType(geo_it->second.type);
            reinterpretRawByteColumnsImpl(column, geo_type, src_field, format_settings, /*repair_variants=*/true);
            castColumnToRequestedType(column, geo_type, cast_settings, i, block_missing_values_ptr);
        }
        else if (geo_it != geo_columns.end())
        {
            column.column = ArrowIPCBlockInputFormat::decodeGeoColumn(column.column, geo_it->second, format_settings.precise_float_parsing);
            column.type = getGeoDataType(geo_it->second.type);
        }
        else if (format_settings.parquet.allow_geoparquet_parser && header_column.type->getName() == "Geometry")
        {
            const GeoColumnMetadata mixed{.encoding = GeoEncoding::WKB, .type = GeoType::Mixed, .covering_bbox = std::nullopt};
            column.column = ArrowIPCBlockInputFormat::decodeGeoColumn(column.column, mixed, format_settings.precise_float_parsing);
            column.type = getGeoDataType(GeoType::Mixed);
        }
        else
            reinterpretRawByteColumnsImpl(column, header_column.type, src_field, format_settings, /*repair_variants=*/true);

        castColumnToRequestedType(column, header_column.type, cast_settings, i, block_missing_values_ptr);
        columns.push_back(std::move(column.column));
    }

    return Chunk(std::move(columns), num_rows);
}

bool ArrowIPCBlockInputFormat::readStreamBatch()
{
    size_t batch_bytes = 0;

    while (!is_stopped)
    {
        ArrowIPC::MessageReader::Message msg;
        if (!message_reader->readNextMessage(msg))
        {
            /// Drain the buffer so the underlying stream is fully consumed (HTTP keepalive, etc.).
            in->eof();
            return false;
        }
        /// `readBody` can seek over unrequested buffers, and a seek past the working buffer moves `in->count()` backwards.
        batch_bytes += static_cast<size_t>(msg.metadata_length) + static_cast<size_t>(msg.body_length);

        switch (msg.header->header_type())
        {
            case ArrowIPC::flatbuf::MessageHeader_RecordBatch:
            {
                const auto * batch = msg.header->header_as_RecordBatch();
                if (batch->length() < 0)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has a negative length {}", batch->length());
                batch_rows = static_cast<size_t>(batch->length());

                if (need_only_count)
                {
                    message_reader->skipBody(msg.body_length);
                }
                else
                {
                    /// Read only the body buffers needed by requested columns, skipping all other ranges.
                    const auto reachable = decoder->reachableTopLevelBuffers(*batch, &requested_top_level_fields);
                    message_reader->readBody(*batch, msg.body_length, body_buffer, &reachable);
                    decoded_batch = decoder->decodeBatch(
                        *batch, body_buffer, &requested_top_level_fields, &requested_field_target_types, &reachable);
                }

                approx_bytes_read_for_chunk += batch_bytes;
                return true;
            }
            case ArrowIPC::flatbuf::MessageHeader_DictionaryBatch:
            {
                /// Count-only never decodes a record batch, so the dictionaries are not needed; skip the
                /// body instead of decoding (and possibly failing on) it.
                if (need_only_count)
                {
                    message_reader->skipBody(msg.body_length);
                    continue;
                }
                const auto * dict_batch = msg.header->header_as_DictionaryBatch();
                const Int64 id = dict_batch->id();
                /// Subset reads: a dictionary referenced only by unrequested (skipped) top-level fields is
                /// never used, so skip its body instead of decoding (and possibly failing/allocating on) it.
                /// Check this before validating `data` so a missing/corrupt unrequested dictionary cannot fail
                /// a projected read.
                if (!dictionary_uses.contains(id))
                {
                    message_reader->skipBody(msg.body_length);
                    continue;
                }
                decodeDictionaryBatch(*decoder, *dict_batch, msg.body_length);
                continue;
            }
            case ArrowIPC::flatbuf::MessageHeader_Schema:
                /// A redundant schema message; it carries no body. Ignore and continue.
                message_reader->skipBody(msg.body_length);
                continue;
            default:
                message_reader->skipBody(msg.body_length);
                continue;
        }
    }
    return false;
}

bool ArrowIPCBlockInputFormat::readFileBatch()
{
    if (record_batch_current >= record_batch_blocks.size())
        return false;

    const BlockInfo & block = record_batch_blocks[record_batch_current];
    ++record_batch_current;
    seekable->seek(block.offset, SEEK_SET);

    ArrowIPC::MessageReader::Message msg;
    /// Bound the metadata read by the footer block's declared metadata size (see the dictionary loop).
    if (!message_reader->readNextMessage(msg, block.metadata_length) || msg.header->header_type() != ArrowIPC::flatbuf::MessageHeader_RecordBatch)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected a record batch in the Arrow file");
    /// The footer block fixes this message's body size; a message claiming a different (e.g. huge) body
    /// length is corrupt and would otherwise force a large allocation reading past the block boundary.
    if (msg.body_length != block.body_length)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Arrow IPC record batch body length {} does not match the footer block length {}",
            msg.body_length, block.body_length);

    const auto * batch = msg.header->header_as_RecordBatch();
    if (batch->length() < 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Arrow IPC record batch has a negative length {}", batch->length());
    batch_rows = static_cast<size_t>(batch->length());

    if (!need_only_count)
    {
        /// Read only the body buffers needed by requested columns, skipping all other ranges.
        const auto reachable = decoder->reachableTopLevelBuffers(*batch, &requested_top_level_fields);
        message_reader->readBody(*batch, msg.body_length, body_buffer, &reachable);
        decoded_batch = decoder->decodeBatch(
            *batch, body_buffer, &requested_top_level_fields, &requested_field_target_types, &reachable);
    }

    approx_bytes_read_for_chunk += block.metadata_length + block.body_length;
    return true;
}

Chunk ArrowIPCBlockInputFormat::generateChunkFromBatch()
{
    if (need_only_count)
    {
        batch_offset = batch_rows;
        return getChunkForCount(batch_rows);
    }

    /// Ordinary columns already occupy memory for the whole batch and can be moved without copying.
    /// Batches containing only constants need a row limit before those constants or defaults expand.
    const bool all_constant = std::ranges::all_of(decoded_batch, [](const auto & column)
    {
        return isColumnConst(*column.column);
    });
    const size_t remaining_rows = batch_rows - batch_offset;
    const size_t num_rows = all_constant ? std::min(max_block_size, remaining_rows) : remaining_rows;
    ArrowIPC::RecordBatchDecoder::DecodedColumns decoded;
    if (num_rows == batch_rows)
    {
        decoded = std::move(decoded_batch);
    }
    else
    {
        decoded.reserve(decoded_batch.size());
        for (const auto & column : decoded_batch)
            decoded.push_back({column.name, column.type, column.column->cut(batch_offset, num_rows)});
    }
    batch_offset += num_rows;
    if (batch_offset == batch_rows)
        decoded_batch.clear();

    /// Constants expand after deciding whether the batch requires slicing.
    for (auto & column : decoded)
        column.column = column.column->convertToFullColumnIfConst();
    return buildChunk(decoded, num_rows);
}

Chunk ArrowIPCBlockInputFormat::read()
{
    block_missing_values.clear();
    approx_bytes_read_for_chunk = 0;

    if (!prepared)
        prepareReader();

    while (!is_stopped)
    {
        if (batch_offset < batch_rows)
            return generateChunkFromBatch();

        decoded_batch.clear();
        batch_rows = 0;
        batch_offset = 0;
        if (!(stream ? readStreamBatch() : readFileBatch()))
            return {};
    }
    decoded_batch.clear();
    return {};
}

const BlockMissingValues * ArrowIPCBlockInputFormat::getMissingValues() const
{
    return &block_missing_values;
}

void ArrowIPCBlockInputFormat::resetParser()
{
    IInputFormat::resetParser();
    prepared = false;
    decoder.reset();
    arrow_schema.reset();
    geo_columns.clear();
    message_reader.reset();
    dictionary_value_fields.clear();
    dictionary_uses.clear();
    dictionaries.clear();
    decoded_batch.clear();
    batch_rows = 0;
    batch_offset = 0;
    record_batch_blocks.clear();
    record_batch_current = 0;
    seekable = nullptr;
    memory_buffer.reset();
    file_data.reset();
    block_missing_values.clear();
    approx_bytes_read_for_chunk = 0;
}

void registerInputFormatArrow(FormatFactory & factory);
void registerInputFormatArrow(FormatFactory & factory)
{
    factory.registerInputFormat(
        "Arrow",
        [](ReadBuffer & buf,
           const Block & sample,
           const RowInputFormatParams & params,
           const FormatSettings & format_settings) -> InputFormatPtr
        {
            return std::make_shared<ArrowIPCBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), false, params.max_block_size_rows, format_settings);
        }, /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("Arrow");
    factory.registerInputFormat(
        "ArrowStream",
        [](ReadBuffer & buf,
           const Block & sample,
           const RowInputFormatParams & params,
           const FormatSettings & format_settings) -> InputFormatPtr
        {
            return std::make_shared<ArrowIPCBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), true, params.max_block_size_rows, format_settings);
        }, /*supports_reset_parser=*/ true);
    factory.markFormatSupportsSubsetOfColumns("ArrowStream");

    factory.setDocumentation("Arrow", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

[Apache Arrow](https://arrow.apache.org/) comes with two built-in columnar storage formats.
ClickHouse supports read and write operations for these formats.
`Arrow` is Apache Arrow's "file mode" format, designed for in-memory random access.

## Data types matching {#data-types-matching}

The table below shows the supported data types and how they correspond to ClickHouse [data types](/reference/data-types/index) in `INSERT` and `SELECT` queries.

| Arrow data type (`INSERT`)              | ClickHouse data type                                                                                       | Arrow data type (`SELECT`) |
|-----------------------------------------|------------------------------------------------------------------------------------------------------------|----------------------------|
| `BOOL`                                  | [Bool](/reference/data-types/boolean)                                                       | `BOOL`                     |
| `UINT8`, `BOOL`                         | [UInt8](/reference/data-types/int-uint)                                                     | `UINT8`                    |
| `INT8`                                  | [Int8](/reference/data-types/int-uint)/[Enum8](/reference/data-types/enum)   | `INT8`                     |
| `UINT16`                                | [UInt16](/reference/data-types/int-uint)                                                    | `UINT16`                   |
| `INT16`                                 | [Int16](/reference/data-types/int-uint)/[Enum16](/reference/data-types/enum) | `INT16`                    |
| `UINT32`                                | [UInt32](/reference/data-types/int-uint)                                                    | `UINT32`                   |
| `INT32`                                 | [Int32](/reference/data-types/int-uint)                                                     | `INT32`                    |
| `UINT64`                                | [UInt64](/reference/data-types/int-uint)                                                    | `UINT64`                   |
| `INT64`                                 | [Int64](/reference/data-types/int-uint)                                                     | `INT64`                    |
| `FLOAT`, `HALF_FLOAT`                   | [Float32](/reference/data-types/float)                                                      | `FLOAT32`                  |
| `DOUBLE`                                | [Float64](/reference/data-types/float)                                                      | `FLOAT64`                  |
| `DATE32`                                | [Date32](/reference/data-types/date32)                                                      | `UINT16`                   |
| `DATE64`                                | [DateTime](/reference/data-types/datetime)                                                  | `UINT32`                   |
| `TIMESTAMP`                             | [DateTime64](/reference/data-types/datetime64)                                              | `TIMESTAMP`                |
| `TIME32`, `TIME64`                      | [Time64](/reference/data-types/time64)                                              | `TIME32`, `TIME64`                |
| `STRING`, `BINARY`                      | [String](/reference/data-types/string)                                                      | `BINARY`                   |
| `STRING`, `BINARY`, `FIXED_SIZE_BINARY` | [FixedString](/reference/data-types/fixedstring)                                            | `FIXED_SIZE_BINARY`        |
| `DECIMAL`                               | [Decimal](/reference/data-types/decimal)                                                    | `DECIMAL`                  |
| `DECIMAL256`                            | [Decimal256](/reference/data-types/decimal)                                                 | `DECIMAL256`               |
| `LIST`, `LIST_VIEW`                     | [Array](/reference/data-types/array)                                                        | `LIST`                     |
| `STRUCT`                                | [Tuple](/reference/data-types/tuple)                                                        | `STRUCT`                   |
| `MAP`                                   | [Map](/reference/data-types/map)                                                            | `MAP`                      |
| `UINT32`                                | [IPv4](/reference/data-types/ipv4)                                                          | `UINT32`                   |
| `FIXED_SIZE_BINARY`, `BINARY`           | [IPv6](/reference/data-types/ipv6)                                                          | `FIXED_SIZE_BINARY`        |
| `FIXED_SIZE_BINARY`, `BINARY`           | [Int128/UInt128/Int256/UInt256/Int512/UInt512](/reference/data-types/int-uint)              | `FIXED_SIZE_BINARY`        |
| `DURATION`                              | [Interval](/reference/data-types/special-data-types/interval) (Nanosecond/Microsecond/Millisecond/Second) | `DURATION`    |
| `INT64`                                 | [Interval](/reference/data-types/special-data-types/interval) (Minute/Hour/Day/Week/Month/Quarter/Year) | `INT64`         |
| `INTERVAL`                              | [Interval](/reference/data-types/special-data-types/interval) (Month), or a [Tuple](/reference/data-types/tuple) of intervals for `DAY_TIME` and `MONTH_DAY_NANO` | `INT64`, `STRUCT` |

Arrays can be nested and can have a value of the `Nullable` type as an argument. `Tuple` and `Map` types can also be nested.

The `DICTIONARY` type is supported for `INSERT` queries, and for `SELECT` queries there is an [`output_format_arrow_low_cardinality_as_dictionary`](/reference/settings/formats/output-format#output_format_arrow_low_cardinality_as_dictionary) setting that allows to output [LowCardinality](/reference/data-types/lowcardinality) type as a `DICTIONARY` type. Note that there might be unused values in `LowCardinality` dictionary, which can lead to unused values in Arrow `DICTIONARY` during output.

Unsupported Arrow data types:
- `JSON`
- `ENUM`.

The data types of ClickHouse table columns do not have to match the corresponding Arrow data fields. When inserting data, ClickHouse interprets data types according to the table above and then [casts](/reference/functions/regular-functions/type-conversion-functions#CAST) the data to the data type set for the ClickHouse table column.

## Example usage {#example-usage}

In the example below we use the `forex` dataset available in the
[ClickHouse SQL playground](https://sql.clickhouse.com).

### Selecting data {#selecting-data}

We select one day of `EUR/USD` exchange rates from the playground and save it
into a local `forex_eurusd.arrow` file. We query the playground over the HTTP
interface, where the host is `sql-clickhouse.clickhouse.com` and the user is
`demo` (which has no password):

```bash
curl "https://sql-clickhouse.clickhouse.com:8443/?user=demo&database=forex" \
    --data-binary "
        SELECT
            concat(base, '.', quote) AS base_quote,
            datetime AS last_update,
            CAST(bid, 'Float32') AS bid,
            CAST(ask, 'Float32') AS ask,
            ask - bid AS spread
        FROM forex
        WHERE base = 'EUR' AND quote = 'USD'
            AND datetime >= '2020-01-01' AND datetime < '2020-01-02'
        ORDER BY datetime ASC
        FORMAT Arrow
        SETTINGS output_format_arrow_compression_method='zstd'" > forex_eurusd.arrow
```

### Reading the file back {#reading-data}

We can now read the local Arrow file back with
[`clickhouse-local`](/concepts/features/tools-and-utilities/clickhouse-local) using the
[`file`](/reference/functions/table-functions/file) table function. The file is
self-describing, so the `Arrow` format infers the schema automatically:

```bash
clickhouse-local --query "
    SELECT *
    FROM file('forex_eurusd.arrow', Arrow)
    ORDER BY last_update ASC
    LIMIT 5
    FORMAT PrettyCompact"
```

```response title="Response"
   ┌─base_quote─┬─────────────last_update─┬─────bid─┬─────ask─┬────────────────spread─┐
1. │ EUR.USD    │ 2020-01-01 17:00:00.065 │  1.1212 │ 1.12172 │ 0.0005199909210205078 │
2. │ EUR.USD    │ 2020-01-01 17:00:10.447 │  1.1212 │ 1.12192 │ 0.0007200241088867188 │
3. │ EUR.USD    │ 2020-01-01 17:00:10.498 │ 1.12117 │ 1.12161 │ 0.0004400014877319336 │
4. │ EUR.USD    │ 2020-01-01 17:00:12.579 │  1.1212 │ 1.12161 │ 0.0004100799560546875 │
5. │ EUR.USD    │ 2020-01-01 17:00:12.630 │  1.1212 │ 1.12172 │ 0.0005199909210205078 │
   └────────────┴─────────────────────────┴─────────┴─────────┴───────────────────────┘
```

### Inserting data {#inserting-data}

To load an Arrow file into a ClickHouse table, pipe it into `clickhouse-client`
with `FORMAT Arrow`:

```bash
cat forex_eurusd.arrow | clickhouse-client --query="INSERT INTO some_table FORMAT Arrow"
```

## Format settings {#format-settings}

| Setting                                                                                                                  | Description                                                                                        | Default      |
|--------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------|--------------|
| `input_format_arrow_allow_missing_columns`                                                                               | Allow missing columns while reading Arrow input formats                                            | `1`          |
| `input_format_arrow_case_insensitive_column_matching`                                                                    | Ignore case when matching Arrow columns with CH columns.                                           | `0`          |
| `input_format_arrow_import_nested`                                                                                       | Obsolete setting, does nothing.                                                                    | `0`          |
| `input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference`                                             | Skip columns with unsupported types while schema inference for format Arrow                        | `0`          |
| `output_format_arrow_compression_method`                                                                                 | Compression method for Arrow output format. Supported codecs: lz4_frame, zstd, none (uncompressed) | `lz4_frame`  |
| `output_format_arrow_fixed_string_as_fixed_byte_array`                                                                   | Use Arrow FIXED_SIZE_BINARY type instead of Binary for FixedString columns.                        | `1`          |
| `output_format_arrow_low_cardinality_as_dictionary`                                                                      | Enable output LowCardinality type as Dictionary Arrow type                                         | `0`          |
| `output_format_arrow_record_batch_size`                                                                                  | Target rows per record batch when combining small blocks. Buffering can increase memory use and delay the first batch until the query finishes. `0` disables the row target. | `0`          |
| `output_format_arrow_record_batch_size_bytes`                                                                            | Target bytes of accumulated block data per record batch. Buffering can increase memory use and delay the first batch until the query finishes. `0` disables the byte target.              | `0`          |
| `output_format_arrow_string_as_string`                                                                                   | Use Arrow String type instead of Binary for String columns                                         | `1`          |
| `output_format_arrow_unsupported_types`                                                                                  | What to write for a type that has no Arrow equivalent (e.g. `JSON`, `Dynamic`, `QBit`, `AggregateFunction`): `throw`, `text` (one `serializeText` value per row, in whichever Arrow type a `String` column would use) or `binary` (one `serializeBinary` value per row, as Arrow `Binary`). An `AggregateFunction` is `Binary` in `text` mode too, since its text form is the raw aggregate state. | `binary`     |
| `output_format_arrow_unsupported_types_as_binary`                                                                        | Superseded by `output_format_arrow_unsupported_types`: `0` means `throw`, `1` means `binary`. Only consulted while that setting is left at its default. | `1`          |
| `output_format_arrow_use_64_bit_indexes_for_dictionary`                                                                  | Always use 64 bit integers for dictionary indexes in Arrow format                                  | `0`          |
| `output_format_arrow_use_signed_indexes_for_dictionary`                                                                  | Use signed integers for dictionary indexes in Arrow format                                         | `1`          |
| `output_format_arrow_row_group_size`                                                                                     | Maximum rows per record batch from each ClickHouse block in Arrow and ArrowStream output formats   | `1000000`    |
)DOCS_MD"});

    factory.setDocumentation("ArrowStream", Documentation{
        .description = R"DOCS_MD(
| Input | Output | Alias |
|-------|--------|-------|
| ✔     | ✔      |       |

## Description {#description}

`ArrowStream` is Apache Arrow's "stream mode" format. It is designed for in-memory stream processing.

## Example usage {#example-usage}

In the example below we use the `forex` dataset which is available in the
[ClickHouse SQL playground](https://sql.clickhouse.com). You can connect to it
remotely with `clickhouse-client` using the host `sql-clickhouse.clickhouse.com`
and the user `demo` (which has no password). The `forex` table lives in the
`forex` database, so we select it as the default database:

```bash
clickhouse-client --secure --host sql-clickhouse.clickhouse.com --user demo --database forex
```

The `forex` table stores currency exchange rates. We can inspect its size and
how well it compresses on disk by querying [`system.columns`](/reference/system-tables/columns):

```sql title="Query"
SELECT
    table,
    formatReadableSize(sum(data_compressed_bytes)) AS compressed_size,
    formatReadableSize(sum(data_uncompressed_bytes)) AS uncompressed_size,
    sum(data_compressed_bytes) / sum(data_uncompressed_bytes) AS compression_ratio
FROM system.columns
WHERE (database = 'forex') AND (table = 'forex')
GROUP BY table
ORDER BY table ASC
```

```response title="Response"
   ┌─table─┬─compressed_size─┬─uncompressed_size─┬───compression_ratio─┐
1. │ forex │ 63.69 GiB       │ 280.48 GiB        │ 0.22708227109363446 │
   └───────┴─────────────────┴───────────────────┴─────────────────────┘
```

Unlike the [`Arrow`](/reference/formats/Arrow/Arrow) "file mode" format, which
requires the whole result before it can be read, `ArrowStream` is delivered as a
sequence of record batches that a consumer can read incrementally as they
arrive. This makes it well suited to streaming a query result straight into a
visualization or analytics tool without first materializing the entire dataset.

To stream the result, send the query over ClickHouse's HTTP interface with a
`POST` request and read the response as an Arrow stream. We disable compression
of the Arrow output via the
[`output_format_arrow_compression_method`](/reference/settings/formats/output-format#output_format_arrow_compression_method)
setting so that consumers can decode batches directly as they are received.

The `ArrowStream` output is raw binary, so rather than printing it to the
terminal we pipe it into a consumer. The stream is self-describing (it carries
its own schema), so here we pipe it straight into
[`clickhouse-local`](/concepts/features/tools-and-utilities/clickhouse-local), which reads the
incoming batches with `--input-format ArrowStream` and queries them as a table.
The `forex` table is large, so we bound the remote query with a `WHERE`
predicate and a `LIMIT` to keep this example small:

```bash
curl "https://sql-clickhouse.clickhouse.com:8443/?user=demo&database=forex" \
    --data-binary "
        SELECT
            concat(base, '.', quote) AS base_quote,
            datetime AS last_update,
            CAST(bid, 'Float32') AS bid,
            CAST(ask, 'Float32') AS ask,
            ask - bid AS spread
        FROM forex
        WHERE base = 'USD' AND quote = 'CHF'
        ORDER BY datetime ASC
        LIMIT 5
        FORMAT ArrowStream
        SETTINGS output_format_arrow_compression_method='none'" \
  | clickhouse-local --input-format ArrowStream \
      --query "SELECT * FROM table ORDER BY last_update ASC FORMAT PrettyCompact"
```

```response title="Response"
   ┌─base_quote─┬─────────────last_update─┬────bid─┬────ask─┬────────────────spread─┐
1. │ USD.CHF    │ 2000-05-30 17:23:44.000 │  1.688 │ 1.6885 │ 0.0005000829696655273 │
2. │ USD.CHF    │ 2000-05-30 17:23:46.000 │ 1.6885 │  1.689 │ 0.0004999637603759766 │
3. │ USD.CHF    │ 2000-05-30 17:23:48.000 │ 1.6886 │ 1.6891 │ 0.0005000829696655273 │
4. │ USD.CHF    │ 2000-05-30 17:23:49.000 │ 1.6888 │ 1.6893 │ 0.0004999637603759766 │
5. │ USD.CHF    │ 2000-05-30 17:24:45.000 │  1.689 │ 1.6895 │ 0.0004999637603759766 │
   └────────────┴─────────────────────────┴────────┴────────┴───────────────────────┘
```

The same stream can be consumed incrementally by any Arrow-aware client, which
reads it batch-by-batch rather than buffering the result in full. For example,
using the [Apache Arrow JavaScript library](https://arrow.apache.org/docs/js/), a
`RecordBatchReader` yields each record batch as soon as it is streamed from the
server:

```js
const reader = await RecordBatchReader.from(response);
await reader.open();
for await (const recordBatch of reader) {
    const batchTable = new Table(recordBatch);
    const ipcStream = tableToIPC(batchTable, 'stream');
    const bytes = new Uint8Array(ipcStream);
    table.update(bytes);
}
```

For a full walkthrough of streaming `ArrowStream` data from ClickHouse into a
real-time visualization with [Perspective](https://perspective.finos.org/), see
the blog post
[Streaming real-time visualizations with ClickHouse, Apache Arrow and Perspective](https://clickhouse.com/blog/streaming-real-time-visualizations-clickhouse-apache-arrow-perpsective).

## Format settings {#format-settings}

`ArrowStream` shares the same format settings as the [`Arrow`](/reference/formats/Arrow/Arrow) format.

| Setting                                                                      | Description                                                                                                                                | Default     |
|------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------|-------------|
| `input_format_arrow_allow_missing_columns`                                   | Allow missing columns while reading Arrow input formats                                                                                    | `1`         |
| `input_format_arrow_case_insensitive_column_matching`                        | Ignore case when matching Arrow columns with CH columns.                                                                                   | `0`         |
| `input_format_arrow_import_nested`                                           | Obsolete setting, does nothing.                                                                                                            | `0`         |
| `input_format_arrow_skip_columns_with_unsupported_types_in_schema_inference` | Skip columns with unsupported types while schema inference for format Arrow                                                                | `0`         |
| `output_format_arrow_compression_method`                                     | Compression method for Arrow output format. Supported codecs: lz4_frame, zstd, none (uncompressed)                                         | `lz4_frame` |
| `output_format_arrow_date_as_uint16`                                         | Write Date values as plain 16-bit numbers (read back as UInt16), instead of converting to a 32-bit Arrow DATE32 type (read back as Date32). | `0`         |
| `output_format_arrow_fixed_string_as_fixed_byte_array`                       | Use Arrow FIXED_SIZE_BINARY type instead of Binary for FixedString columns.                                                                | `1`         |
| `output_format_arrow_low_cardinality_as_dictionary`                          | Enable output LowCardinality type as Dictionary Arrow type                                                                                 | `0`         |
| `output_format_arrow_record_batch_size`                                      | Target rows per record batch when combining small blocks. Buffering can increase memory use and delay the first batch until the query finishes. `0` disables the row target. | `0`         |
| `output_format_arrow_record_batch_size_bytes`                                | Target bytes of accumulated block data per record batch. Buffering can increase memory use and delay the first batch until the query finishes. `0` disables the byte target.                                                      | `0`         |
| `output_format_arrow_string_as_string`                                       | Use Arrow String type instead of Binary for String columns                                                                                 | `1`         |
| `output_format_arrow_unsupported_types`                                      | What to write for a type that has no Arrow equivalent (e.g. `JSON`, `Dynamic`, `QBit`, `AggregateFunction`): `throw`, `text` (one `serializeText` value per row, in whichever Arrow type a `String` column would use) or `binary` (one `serializeBinary` value per row, as Arrow `Binary`). An `AggregateFunction` is `Binary` in `text` mode too, since its text form is the raw aggregate state. | `binary`    |
| `output_format_arrow_unsupported_types_as_binary`                            | Superseded by `output_format_arrow_unsupported_types`: `0` means `throw`, `1` means `binary`. Only consulted while that setting is left at its default. | `1`         |
| `output_format_arrow_use_64_bit_indexes_for_dictionary`                      | Always use 64 bit integers for dictionary indexes in Arrow format                                                                          | `0`         |
| `output_format_arrow_use_signed_indexes_for_dictionary`                      | Use signed integers for dictionary indexes in Arrow format                                                                                 | `1`         |
)DOCS_MD"});
}

void registerArrowSchemaReader(FormatFactory & factory);
void registerArrowSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "Arrow",
        [](ReadBuffer & buf, const FormatSettings & settings) -> SchemaReaderPtr
        {
            return std::make_shared<ArrowIPCSchemaReader>(buf, false, settings);
        });

    factory.registerAdditionalInfoForSchemaCacheGetter("Arrow", [](const FormatSettings & settings)
    {
        return fmt::format(
            "schema_inference_make_columns_nullable={};schema_inference_allow_nullable_tuple_type={};"
            "skip_columns_with_unsupported_types={};allow_geoparquet_parser={}",
            settings.schema_inference_make_columns_nullable,
            settings.schema_inference_allow_nullable_tuple_type,
            settings.arrow.skip_columns_with_unsupported_types_in_schema_inference,
            settings.parquet.allow_geoparquet_parser);
    });
    factory.registerSchemaReader(
        "ArrowStream",
        [](ReadBuffer & buf, const FormatSettings & settings) -> SchemaReaderPtr
        {
            return std::make_shared<ArrowIPCSchemaReader>(buf, true, settings);
        });

    factory.registerAdditionalInfoForSchemaCacheGetter("ArrowStream", [](const FormatSettings & settings)
    {
        return fmt::format(
            "schema_inference_make_columns_nullable={};schema_inference_allow_nullable_tuple_type={};"
            "skip_columns_with_unsupported_types={};allow_geoparquet_parser={}",
            settings.schema_inference_make_columns_nullable,
            settings.schema_inference_allow_nullable_tuple_type,
            settings.arrow.skip_columns_with_unsupported_types_in_schema_inference,
            settings.parquet.allow_geoparquet_parser);
    });
}

}

#endif
