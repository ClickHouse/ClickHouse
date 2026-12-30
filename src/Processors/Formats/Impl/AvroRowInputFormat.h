#pragma once

#include "config.h"

#if USE_AVRO

#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Formats/FormatSchemaInfo.h>
#include <Formats/FormatSettings.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <DataFile.hh>
#include <Decoder.hh>
#include <Schema.hh>
#include <ValidSchema.hh>

#include <variant>
#if USE_AVRO_RUST
#include <Processors/Formats/Impl/Avro/AvroOcfReader.h>
#include <Processors/Formats/Impl/Avro/AvroRustPlan.h>
#endif

namespace DB
{

class Block;

/// Maximum nesting depth for Avro schemas. Passed to the Avro library to
/// prevent stack overflow on deeply nested schemas (e.g. crafted inputs with
/// thousands of nested arrays/records). Real-world schemas rarely exceed 10-20
/// levels, so 256 is more than enough.
static constexpr size_t MAX_AVRO_SCHEMA_DEPTH = 256;

class ConfluentSchemaRegistry;
class AvroInputStreamReadBufferAdapter : public avro::InputStream
{
public:
    explicit AvroInputStreamReadBufferAdapter(ReadBuffer & in_) : in(in_) {}

    bool next(const uint8_t ** data, size_t * len) override;

    void backup(size_t len) override;

    void skip(size_t len) override;

    [[nodiscard]] size_t byteCount() const override;

private:
    ReadBuffer & in;
};

class AvroDeserializer
{
public:
    /// `absent_columns` are known to be missing from the file and get defaults even if `allow_missing_fields` is false:
    /// their `initial-default` from `column_mapper` if any (not for `absent_columns_without_default`), else the type default.
    /// No field of the file is read into them.
    AvroDeserializer(
        const Block & header,
        const avro::ValidSchema & schema,
        bool allow_missing_fields,
        bool null_as_default_,
        const FormatSettings & settings_,
        const NameSet & absent_columns_ = {},
        const NameSet & absent_columns_without_default = {},
        const ColumnMapper * column_mapper = nullptr);
    AvroDeserializer(DataTypePtr data_type, const std::string & column_name, const avro::ValidSchema & schema, bool allow_missing_fields, bool null_as_default_, const FormatSettings & settings_);

    /// Not movable: stored closures capture `this` and references into `symbolic_skip_fn_map`.
    AvroDeserializer(const AvroDeserializer &) = delete;
    AvroDeserializer & operator=(const AvroDeserializer &) = delete;
    AvroDeserializer(AvroDeserializer &&) = delete;
    AvroDeserializer & operator=(AvroDeserializer &&) = delete;

    void deserializeRow(MutableColumns & columns, avro::Decoder & decoder, RowReadExtension & ext) const;

    using DeserializeFn = std::function<bool(IColumn & column, avro::Decoder & decoder)>;
    using DeserializeNestedFn = std::function<bool(IColumn & column, avro::Decoder & decoder)>;

private:
    using SkipFn = std::function<void(avro::Decoder & decoder)>;
    DeserializeFn createDeserializeFn(const avro::NodePtr & root_node, const DataTypePtr & target_type);
    DeserializeFn tryCreateVariantDeserializeFn(const avro::NodePtr & node, const DataTypePtr & target_type);
    SkipFn createSkipFn(const avro::NodePtr & root_node);
    static size_t readUnionIndex(avro::Decoder & decoder, size_t num_branches);

    struct Action
    {
        using NestedFieldAction = std::variant<DeserializeFn, SkipFn>;

        enum Type {Noop, Deserialize, Skip, Record, Union, Nested};
        Type type;
        /// Deserialize
        int target_column_idx{};
        DeserializeFn deserialize_fn;
        /// Skip
        SkipFn skip_fn;
        /// Record | Union
        VectorWithMemoryTracking<Action> actions;
        /// For flattened Nested column
        VectorWithMemoryTracking<size_t> nested_column_indexes;
        VectorWithMemoryTracking<NestedFieldAction> nested_field_actions;


        Action() : type(Noop) {}

        Action(int target_column_idx_, DeserializeFn deserialize_fn_)
            : type(Deserialize)
            , target_column_idx(target_column_idx_)
            , deserialize_fn(std::move(deserialize_fn_)) {}

        explicit Action(SkipFn skip_fn_)
            : type(Skip)
            , target_column_idx(0)
            , skip_fn(std::move(skip_fn_)) {}

        Action(VectorWithMemoryTracking<size_t> nested_column_indexes_, VectorWithMemoryTracking<NestedFieldAction> nested_field_actions_)
            : type(Nested)
            , target_column_idx(0)
            , nested_column_indexes(std::move(nested_column_indexes_))
            , nested_field_actions(std::move(nested_field_actions_)) {}

        static Action recordAction(const VectorWithMemoryTracking<Action> & field_actions) { return Action(Type::Record, field_actions); }

        static Action unionAction(const VectorWithMemoryTracking<Action> & branch_actions) { return Action(Type::Union, branch_actions); }


        void execute(MutableColumns & columns, avro::Decoder & decoder, RowReadExtension & ext) const
        {
            switch (type)
            {
                case Noop:
                    break;
                case Deserialize:
                    ext.read_columns[target_column_idx] = deserialize_fn(*columns[target_column_idx], decoder);
                    break;
                case Skip:
                    skip_fn(decoder);
                    break;
                case Record:
                    for (const auto & action : actions)
                        action.execute(columns, decoder, ext);
                    break;
                case Nested:
                    deserializeNested(columns, decoder, ext);
                    break;
                case Union:
                    actions[readUnionIndex(decoder, actions.size())].execute(columns, decoder, ext);
                    break;
            }
        }
    private:
        Action(Type type_, VectorWithMemoryTracking<Action> actions_)
            : type(type_)
            , target_column_idx(0)
            , actions(std::move(actions_)) {}

        void deserializeNested(MutableColumns & columns, avro::Decoder & decoder, RowReadExtension & ext) const;
    };

    /// Populate actions by recursively traversing root schema
    AvroDeserializer::Action createAction(const Block & header, const avro::NodePtr & node, const std::string & current_path = "");

    /// Bitmap of columns found in Avro schema
    VectorWithMemoryTracking<bool> column_found;
    NameSet absent_columns;
    /// By column position.
    VectorWithMemoryTracking<std::optional<Field>> absent_column_defaults;
    DataTypes column_types;
    /// Bitmap of columns that already have a deserialization action
    VectorWithMemoryTracking<bool> column_bound;
    /// Deserialize/Skip actions for a row
    Action row_action;
    /// Map from name of named Avro type (record, enum, fixed) to SkipFn.
    /// This is to avoid infinite recursion when  Avro schema contains self-references. e.g. LinkedList
    MapWithMemoryTracking<avro::Name, SkipFn> symbolic_skip_fn_map;

    /// Guard against infinite recursion in createDeserializeFn and createAction
    /// when Avro schema contains cyclic symbolic references (e.g. TypeA -> TypeB -> TypeA).
    UnorderedSetWithMemoryTracking<std::string> symbolic_deserialize_guard;

    /// The column `createDeserializeFn` is building for, for error messages.
    String current_column_name;

    bool null_as_default = false;

    const FormatSettings & settings;
};

/// Iceberg reads a field whose id is not in a data file as NULL. Returns the columns of `header` whose field (the field that has
/// it, for a subcolumn) is proven absent from the file with the Avro schema `schema_json`: the record that would have it
/// identifies all its fields by id and none of them has its id, or the struct, list or map that would have it is absent itself.
/// Those of them in a struct that is absent too and has no struct default are NULL whatever their `initial-default`: they are
/// also added to `columns_without_default`.
NameSet getColumnsAbsentFromIcebergAvroFile(
    const Block & header, const ColumnMapper & column_mapper, std::string_view schema_json, NameSet & columns_without_default);

/// The Rust OCF path builds chunks directly so leaf sinks can bind to C++ column storage.
/// Confluent retains `IRowInputFormat` for its per-message error recovery.
class AvroRowInputFormat final
#if USE_AVRO_RUST
    : public IInputFormat
#else
    : public IRowInputFormat
#endif
{
public:
    using Params = RowInputFormatParams;
    AvroRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & format_settings_);

    String getName() const override { return "AvroRowInputFormat"; }

    void setColumnMapper(const ColumnMapperPtr & column_mapper_) override { column_mapper = column_mapper_; }

#if USE_AVRO_RUST
    Chunk read() override;
    void resetParser() override;
    void setRowsReadBefore(size_t rows) override { total_rows = rows; }
    const BlockMissingValues * getMissingValues() const override { return &block_missing_values; }
    size_t getApproxBytesReadForChunk() const override { return approx_bytes_read_for_chunk; }
#endif

private:
#if USE_AVRO_RUST
    void readPrefix();
    Params params;
    std::unique_ptr<AvroRust::OcfReader> file_reader_ptr;
    std::unique_ptr<AvroRust::Plan> deserializer_ptr;
    size_t total_rows = 0;
    size_t approx_bytes_read_for_chunk = 0;
    BlockMissingValues block_missing_values;
    /// Per-batch "column not present in the file" flags, reused by every `OcfReader::decodeRows` instead of allocated per call.
    VectorWithMemoryTracking<VectorWithMemoryTracking<UInt8>> missing_scratch;
    /// Same as `IRowInputFormat::got_connection_exception`: a connection error ended the input; later reads are empty.
    bool got_connection_exception = false;
#else
    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;
    void readPrefix() override;
    /// The `Avro` segmentation engine prepends the OCF header to every segment.
    bool everySegmentHasPrefix() const override { return true; }

    bool supportsCountRows() const override;
    size_t countRows(size_t max_block_size) override;

    std::unique_ptr<avro::DataFileReaderBase> file_reader_ptr;
    std::unique_ptr<AvroDeserializer> deserializer_ptr;
#endif
    FormatSettings format_settings;
    ColumnMapperPtr column_mapper;
};

/// Confluent framing + Avro binary datum encoding. Mainly used for Kafka.
/// Uses 3 caches:
/// 1. global: schema registry cache (base_url -> SchemaRegistry)
/// 2. SchemaRegistry: schema cache (schema_id -> schema)
/// 3. AvroConfluentRowInputFormat: deserializer cache (schema_id -> AvroDeserializer)
/// This is needed because KafkaStorage creates a new instance of InputFormat per a batch of messages
class AvroConfluentRowInputFormat final : public IRowInputFormat
{
public:
    AvroConfluentRowInputFormat(SharedHeader header_, ReadBuffer & in_, Params params_, const FormatSettings & format_settings_);
    String getName() const override { return "AvroConfluentRowInputFormat"; }

#if USE_AVRO_RUST
    /// The bytes held in `carry` belong to the stream that is being replaced or reset, so they are dropped.
    void resetParser() override;
    void setReadBuffer(ReadBuffer & in_) override;
#endif

private:
    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;
    void readPrefix() override;

    bool allowSyncAfterError() const override { return true; }
    void syncAfterError() override;

    std::shared_ptr<ConfluentSchemaRegistry> schema_registry;
    using SchemaId = uint32_t;
#if USE_AVRO_RUST
    UnorderedMapWithMemoryTracking<SchemaId, std::unique_ptr<AvroRust::Plan>> deserializer_cache;
    AvroRust::Plan & getOrCreateDeserializer(SchemaId schema_id);
    VectorWithMemoryTracking<VectorWithMemoryTracking<UInt8>> missing_values;
    SchemaId readSchemaId();
    void dropCarry();

    /// Bytes of the input that were taken from `in` (which was advanced past them) and not decoded yet. They are
    /// the oldest unread bytes of the stream: `in` continues after them, so the next `readRow` starts from them.
    /// `carry[carry_begin, carry.size())` is not decoded yet, `carry[0, carry_begin)` is. See `readRow`.
    PaddedPODArray<UInt8> carry;
    size_t carry_begin = 0;
#else
    UnorderedMapWithMemoryTracking<SchemaId, AvroDeserializer> deserializer_cache;

    const AvroDeserializer & getOrCreateDeserializer(SchemaId schema_id);
#endif

#if !USE_AVRO_RUST
    avro::InputStreamPtr input_stream;
    avro::DecoderPtr decoder;
#endif
    FormatSettings format_settings;
};

class AvroSchemaReader final : public ISchemaReader
{
public:
    AvroSchemaReader(ReadBuffer & in_, bool confluent_, const FormatSettings & format_settings_);

    NamesAndTypesList readSchema() override;

    [[nodiscard]] bool needSchemaInferenceHintsApplied() const override { return true; }

    /// If `allow_nullable_tuple_type` is false, a union [null, record] is converted to a plain
    /// Tuple instead of Nullable(Tuple). Schema inference passes
    /// schema_inference_allow_nullable_tuple_type here, because otherwise it would return a type
    /// that CREATE TABLE rejects.
    static DataTypePtr avroNodeToDataType(avro::NodePtr node, bool allow_nullable_tuple_type = true);
private:
    static DataTypePtr avroNodeToDataTypeImpl(const avro::NodePtr & node, UnorderedSetWithMemoryTracking<std::string> & seen_names, bool allow_nullable_tuple_type);

    bool confluent;
    const FormatSettings format_settings;
};

}

#endif
