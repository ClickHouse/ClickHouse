#pragma once

#include <base/defines.h>
#include <Columns/IColumn_fwd.h>
#include <DataTypes/DataTypePtr_fwd.h>
#include <DataTypes/Serializations/SerializationStreamFileNameSettings.h>
#include <DataTypes/Serializations/SerializationSubstream.h>
#include <Core/MergeTreeSerializationEnums.h>
#include <Core/Types.h>
#include <Core/Types_fwd.h>
#include <base/demangle.h>
#include <Common/typeid_cast.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/PODArray_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Formats/MarkInCompressedFile.h>
#include <Storages/MergeTree/MergeTreeDataPartType.h>

#include <absl/functional/function_ref.h>
#include <boost/noncopyable.hpp>
#include <map>
#include <unordered_map>
#include <unordered_set>
#include <functional>
#include <memory>
#include <optional>
#include <set>

namespace DB
{

class ISerialization;

[[noreturn]] void throwEmptySerializationState(const ISerialization * serialization);
[[noreturn]] void throwInvalidSerializationState(const ISerialization * serialization, const std::type_info & expected, const std::type_info & got);

class IDataType;

class ReadBuffer;
class WriteBuffer;
class TemporaryDataOnDiskScope;
using TemporaryDataOnDiskScopePtr = std::shared_ptr<TemporaryDataOnDiskScope>;
struct TemporaryDataScopeRequest;
/// Returns a scope of temporary data of a write for the request, or null when the write cannot place temporary data
/// as requested.
using GetTemporaryDataScope = std::function<TemporaryDataOnDiskScopePtr(const TemporaryDataScopeRequest &)>;
class ProtobufReader;
class ProtobufWriter;

class IDataType;

class ISerialization;
using SerializationPtr = std::shared_ptr<const ISerialization>;
using SerializationUniquePtr = std::unique_ptr<const ISerialization>;

class SerializationInfo;
using SerializationInfoPtr = std::shared_ptr<const SerializationInfo>;
using SerializationInfoMutablePtr = std::shared_ptr<SerializationInfo>;

using ValueSizeMap = std::map<std::string, double>;

class Field;

struct FormatSettings;
struct NameAndTypePair;

struct MergeTreeSettings;

class StringValueFilter;

/** Returns the separator byte that the HiveText output format uses at the given nesting level,
  * following Apache Hive's LazySimpleSerDe separator list: index 0 is the fields delimiter,
  * 1 the collection-items delimiter, 2 the map-keys delimiter, and deeper levels default to
  * consecutive control characters (0x04, 0x05, ...). Throws if the nesting is too deep to be
  * represented (Hive supports at most 8 separators).
  */
char getHiveTextDelimiter(const FormatSettings & settings, size_t nesting_level);

/// Nested types of ISerialization defined at namespace scope; see SerializationSubstream.h.
struct ISerializationSubcolumnCreator
{
    using ISubcolumnCreator = ISerializationSubcolumnCreator;

    [[nodiscard]] virtual DataTypePtr create(const DataTypePtr & prev) const = 0;
    [[nodiscard]] virtual SerializationPtr create(const SerializationPtr & prev_serialization, const DataTypePtr & prev_type) const = 0;
    /// `prev_type` is the type of `prev`, before `create(prev_type)` wraps it; may be null.
    [[nodiscard]] virtual ColumnPtr create(const ColumnPtr & prev, const DataTypePtr & prev_type) const = 0;

    /// A creator wraps whichever subcolumn was selected beneath it, but `create` receives only that
    /// subcolumn's type, column and serialization, which cannot tell a null map from any other `UInt8`.
    /// Returns the creator to use instead of this one, or `nullptr` to keep this one.
    [[nodiscard]] virtual std::shared_ptr<const ISerializationSubcolumnCreator> specializeForSelectedSubcolumn(const SerializationSubstream &) const
    {
        return nullptr;
    }

    virtual ~ISerializationSubcolumnCreator() = default;
};

/// Maps original states to their clones, so that a state shared by several readers stays shared among the clones.
struct SerializationDeserializeBinaryBulkStateCloneContext
{
    std::unordered_map<const SerializationDeserializeBinaryBulkState *, SerializationDeserializeBinaryBulkStatePtr> cloned;
};

struct SerializationDeserializeBinaryBulkState
{
    using DeserializeBinaryBulkState = SerializationDeserializeBinaryBulkState;
    using DeserializeBinaryBulkStatePtr = SerializationDeserializeBinaryBulkStatePtr;
    using DeserializeBinaryBulkStateCloneContext = SerializationDeserializeBinaryBulkStateCloneContext;

    SerializationDeserializeBinaryBulkState() = default;
    SerializationDeserializeBinaryBulkState(const SerializationDeserializeBinaryBulkState &) = default;

    virtual ~SerializationDeserializeBinaryBulkState() = default;

    /// Returns the clone made earlier in the same context if there is one.
    DeserializeBinaryBulkStatePtr clone(DeserializeBinaryBulkStateCloneContext & context) const;

protected:
    /// Nested states must be cloned through clone with the same context.
    virtual DeserializeBinaryBulkStatePtr cloneImpl(DeserializeBinaryBulkStateCloneContext &) const { return std::make_shared<SerializationDeserializeBinaryBulkState>(); }
};

/** Represents serialization of data type.
 *  Has methods to serialize/deserialize column in binary and several text formats.
 *  Every data type has default serialization, but can be serialized in different representations.
 *  Default serialization can be wrapped to one of the special kind of serializations.
 *  Currently there is only one special serialization: Sparse.
 *  Each serialization has its own implementation of IColumn as its in-memory representation.
 */
class ISerialization : private boost::noncopyable, public std::enable_shared_from_this<ISerialization>
{
protected:
    ISerialization() = default;

public:
    virtual ~ISerialization() = default;

    using Kind = SerializationKind;
    using KindStack = SerializationKindStack;

    /// The kind of a column in the Native format is chosen by the peer that sends the data, so a
    /// reader declares with such a set which kinds the peer is allowed to select.
    class KindSet
    {
    public:
        constexpr KindSet(std::initializer_list<Kind> kinds) /// NOLINT(google-explicit-constructor)
        {
            for (auto kind : kinds)
                bits |= maskOf(kind);
        }

        static constexpr KindSet all() { return KindSet(~UInt32(0)); }

        [[nodiscard]] constexpr bool contains(Kind kind) const { return (bits & maskOf(kind)) != 0; }
        [[nodiscard]] constexpr KindSet without(Kind kind) const { return KindSet(bits & ~maskOf(kind)); }

    private:
        explicit constexpr KindSet(UInt32 bits_) : bits(bits_) { }

        static constexpr UInt32 maskOf(Kind kind) { return UInt32(1) << static_cast<UInt8>(kind); }

        UInt32 bits = 0;
    };

    virtual KindStack getKindStack() const { return {Kind::DEFAULT}; }
    SerializationPtr getPtr() const { return shared_from_this(); }

    /// Create an empty column of `type` in the layout this serialization deserializes into. Each layer composes on
    /// top of the nested one, so this reproduces the serialization's kind stack (Sparse/Replicated/Detached) and any
    /// custom layout (e.g. a per-part value broadcast as a `ColumnConst`). Default: `type.createColumn()`.
    virtual MutableColumnPtr createColumnForDeserialization(const IDataType & type) const;

    static KindStack getKindStack(const IColumn & column);
    static String kindToString(Kind kind);
    static String kindStackToString(const KindStack & kind);
    static KindStack stringToKindStack(const String & str);
    /// Check if provided kind stack contains specific kind.
    static bool hasKind(const KindStack & kind_stack, Kind kind);
    /// Throws INCORRECT_DATA if the stack does not start with Default, is not in the canonical order
    /// (repeats are not in this order), or has a kind that is not in `allowed_kinds`.
    static void checkKindStack(const KindStack & kind_stack, KindSet allowed_kinds);

    /** Binary serialization for range of values in column - for writing to disk/network, etc.
      *
      * Some data types are represented in multiple streams while being serialized.
      * Example:
      * - Arrays are represented as stream of all elements and stream of array sizes.
      * - Nullable types are represented as stream of values (with unspecified values in place of NULLs) and stream of NULL flags.
      *
      * Different streams are identified by "path".
      * If the data type require single stream (it's true for most of data types), the stream will have empty path.
      * Otherwise, the path can have components like "array elements", "array sizes", etc.
      *
      * For multidimensional arrays, path can have arbitrary length.
      * As an example, for 2-dimensional arrays of numbers we have at least three streams:
      * - array sizes;                      (sizes of top level arrays)
      * - array elements / array sizes;     (sizes of second level (nested) arrays)
      * - array elements / array elements;  (the most deep elements, placed contiguously)
      *
      * Descendants must override either serializeBinaryBulk, deserializeBinaryBulk methods (for simple cases with single stream)
      *  or serializeBinaryBulkWithMultipleStreams, deserializeBinaryBulkWithMultipleStreams, enumerateStreams methods (for cases with multiple streams).
      *
      * Default implementations of ...WithMultipleStreams methods will call serializeBinaryBulk, deserializeBinaryBulk for single stream.
      */

    using Substream = SerializationSubstream;
    using SubstreamData = SerializationSubstreamData;
    using SubstreamPath = SerializationSubstreamPath;

    using ISubcolumnCreator = ISerializationSubcolumnCreator;
    using SubcolumnCreatorPtr = std::shared_ptr<const ISubcolumnCreator>;

    struct SerializeBinaryBulkState
    {
        virtual ~SerializeBinaryBulkState() = default;
    };

    using SerializeBinaryBulkStatePtr = std::shared_ptr<SerializeBinaryBulkState>;
    using DeserializeBinaryBulkState = SerializationDeserializeBinaryBulkState;
    using DeserializeBinaryBulkStatePtr = std::shared_ptr<DeserializeBinaryBulkState>;
    using DeserializeBinaryBulkStateCloneContext = SerializationDeserializeBinaryBulkStateCloneContext;

    /// Cache for common substreams of one type, but possible different its subcolumns.
    /// E.g. sizes of arrays of Nested data type.
    struct ISubstreamsCacheElement
    {
        virtual ~ISubstreamsCacheElement() = default;
    };

    using SubstreamsCache = std::unordered_map<String, std::unique_ptr<ISubstreamsCacheElement>>;

    using StreamCallback = std::function<void(const SubstreamPath &)>;

    struct EnumerateStreamsSettings
    {
        SubstreamPath path;
        bool position_independent_encoding = true;
        /// If set to false, don't enumerate dynamic subcolumns
        /// (such as dynamic types in Dynamic column or dynamic paths in JSON column).
        /// It may be needed when dynamic subcolumns are processed separately.
        bool enumerate_dynamic_streams = true;

        /// If set to false, don't enumerate virtual subcolumns
        /// (such as .size subcolumn in String column).
        bool enumerate_virtual_streams = false;

        /// If set to true, enumerate also specialized substreams for prefixes and suffixes.
        /// For example for discriminators in Variant column we should enumerate a separate
        /// substream VariantDiscriminatorsPrefix together with substream VariantDiscriminators that is
        /// used for discriminators data.
        /// It's needed in compact parts when we write mark per each substream, because
        /// all prefixes are serialized before the data (suffixes - after) and we need to separate streams
        /// for prefixes/suffixes and for data to be able to seek to them separately.
        bool use_specialized_prefixes_and_suffixes_substreams = false;

        /// Serialization version that should be used for Object column.
        MergeTreeObjectSerializationVersion object_serialization_version = MergeTreeObjectSerializationVersion::V2;
        /// Serialization version that should be used for shared data inside Object column.
        MergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version = MergeTreeObjectSharedDataSerializationVersion::MAP;
        /// Number of buckets that should be used for Object shared data serialization.
        size_t object_shared_data_buckets = 1;
        /// Target number of rows per chunk in ADVANCED_CHUNKED Object shared data serialization.
        size_t object_shared_data_target_chunk_rows = 8192;
        /// Serialization version of the typed shared data (SHARED typed paths) of an Object column.
        MergeTreeObjectTypedSharedDataSerializationVersion object_typed_shared_data_serialization_version
            = MergeTreeObjectTypedSharedDataSerializationVersion::V1;
        /// The maximum number of buckets that can be used for Map type with "with_buckets" serialization.
        size_t max_buckets_in_map = 1;
        /// Strategy for choosing the number of buckets in Map type with "with_buckets" serialization.
        MergeTreeMapBucketsStrategy map_buckets_strategy = MergeTreeMapBucketsStrategy::SQRT;
        /// Coefficient used in sqrt and linear map_buckets_strategy.
        double map_buckets_coefficient = 1.0;
        /// Minimum average map size to apply bucketing; if avg size is below this, a single bucket is used.
        size_t map_buckets_min_avg_size = 0;
        /// In Compact parts, the SHARED typed paths of Object are stored separately if there are at most this many.
        size_t max_shared_typed_paths_to_store_separately_in_compact_parts = 0;
        /// Type of MergeTree data part we serialize/deserialize data from if any.
        MergeTreeDataPartType data_part_type = MergeTreeDataPartType::Unknown;

        /// Callback to check whether a specific substream exists in the current data part.
        /// Used during enumeration to skip substreams that were introduced after the part
        /// was written (e.g. MapBucketIndexes in old bucketed Map parts).
        /// When not set, all substreams are enumerated unconditionally.
        using CheckStreamExistsCallback = std::function<bool(const SubstreamPath &)>;
        CheckStreamExistsCallback check_stream_exists_callback;
    };

    virtual void enumerateStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const SubstreamData & data) const;

    /// Enumerate streams with default settings.
    void enumerateStreams(
        const StreamCallback & callback,
        const DataTypePtr & type = nullptr,
        const ColumnPtr & column = nullptr) const;

    /// Similar to enumerateStreams, but also includes virtual substreams.
    /// For example, DataTypeString has a virtual `.size` substream, which is included here.
    void enumerateAllStreams(
        const StreamCallback & callback,
        const DataTypePtr & type = nullptr,
        const ColumnPtr & column = nullptr) const;

    using OutputStreamGetter = std::function<WriteBuffer*(const SubstreamPath &)>;
    using InputStreamGetter = std::function<ReadBuffer*(const SubstreamPath &)>;
    using StreamMarkGetter = std::function<MarkInCompressedFile(const SubstreamPath &)>;

    struct SerializeBinaryBulkSettings
    {
        OutputStreamGetter getter;
        SubstreamPath path;

        size_t low_cardinality_max_dictionary_size = 0;
        bool low_cardinality_use_single_dictionary_for_part = true;

        bool position_independent_encoding = true;

        bool use_compact_variant_discriminators_serialization = false;

        enum class StatisticsMode
        {
            NONE,   /// Don't write statistics.
            PREFIX, /// Write statistics in prefix.
            PREFIX_EMPTY, /// Write empty statistics in prefix.
            SUFFIX, /// Write statistics in suffix.
        };
        StatisticsMode write_statistics = StatisticsMode::NONE;

        /// Serialization versions that should be used for Dynamic and Object columns.
        MergeTreeDynamicSerializationVersion dynamic_serialization_version = MergeTreeDynamicSerializationVersion::V2;
        MergeTreeObjectSerializationVersion object_serialization_version = MergeTreeObjectSerializationVersion::V2;
        /// Serialization version that should be used for shared data inside Object column.
        MergeTreeObjectSharedDataSerializationVersion object_shared_data_serialization_version = MergeTreeObjectSharedDataSerializationVersion::MAP;

        /// Number of buckets to use in Object shared data serialization if corresponding version supports it.
        size_t object_shared_data_buckets = 1;
        /// Target number of rows per chunk in ADVANCED_CHUNKED Object shared data serialization.
        size_t object_shared_data_target_chunk_rows = 8192;
        /// The memory a part write uses to buffer serialized data of all its columns before spilling it to temporary
        /// files. 0 means no limit.
        size_t serialization_spill_max_bytes_to_buffer = 0;
        /// The memory buffered by all columns of a part write; a column without it counts its own alone.
        std::shared_ptr<size_t> serialization_spill_buffered_bytes;
        /// The most compressed bytes of serialized data of all columns of a part write spilled to the server's temporary
        /// storage. 0 means no limit of its own.
        size_t serialization_spill_max_temporary_data_size = 0;
        /// Spill serialized data to the part's disk only.
        bool serialization_spill_to_part_disk_only = false;
        /// What an error that loses data spilled to the server's temporary storage does.
        MergeTreeSerializationSpillErrorMode serialization_spill_error_mode = MergeTreeSerializationSpillErrorMode::THROW;
        /// Not set when the write provides no temporary data.
        GetTemporaryDataScope get_temporary_data_scope;
        /// The maximum number of shared data paths in the written statistics of Object, a default if not set.
        std::optional<size_t> object_shared_data_max_paths_in_statistics;
        /// The maximum number of buckets that can be used for Map type with "with_buckets" serialization.
        size_t max_buckets_in_map = 1;
        /// Strategy for choosing the number of buckets in Map type with "with_buckets" serialization.
        MergeTreeMapBucketsStrategy map_buckets_strategy = MergeTreeMapBucketsStrategy::SQRT;
        /// Coefficient used in sqrt and linear map_buckets_strategy.
        double map_buckets_coefficient = 1.0;
        /// Minimum average map size to apply bucketing; if avg size is below this, a single bucket is used.
        size_t map_buckets_min_avg_size = 0;

        bool native_format = false;
        const FormatSettings * format_settings = nullptr;

        /// If set to true, all prefixes and suffixes should be written to separate specialized substreams.
        /// For example prefix for discriminators in Variant column should be written in a separate
        /// substream VariantDiscriminatorsPrefix instead of substream VariantDiscriminators that is
        /// used for discriminators data.
        /// It's needed in compact parts when we write mark per each substream, because
        /// all prefixes are serialized before the data (suffixes - after) and we need to separate streams
        /// for prefixes/suffixes and for data to be able to seek to them separately.
        bool use_specialized_prefixes_and_suffixes_substreams = false;

        /// Callback to get current mark of the specific stream.
        /// Used only in MergeTree for Object shared data serialization.
        StreamMarkGetter stream_mark_getter;
        /// The marks of stream_mark_getter are positions in the written files. False when the streams are buffers whose
        /// marks are {granule index, uncompressed offset from the granule's start}, which tell nothing of sizes.
        bool stream_marks_are_file_positions = true;

        /// Minimum compressed block size. Some serializations use it to decide when to start a new
        /// compressed block at a stream boundary. Used only in MergeTree; 0 - start a new block at every boundary.
        size_t min_compress_block_size = 0;

        /// False if the granule being written continues in the next call. Used only in MergeTree.
        bool granule_is_complete = true;

        /// Serialization version of the typed shared data of Object. 0 is reserved, so the field is not value-initialized.
        MergeTreeObjectTypedSharedDataSerializationVersion object_typed_shared_data_serialization_version
            = MergeTreeObjectTypedSharedDataSerializationVersion::V1;
        /// In Compact parts, the SHARED typed paths of Object are stored separately if there are at most this many.
        size_t max_shared_typed_paths_to_store_separately_in_compact_parts = 0;
        /// The naming scheme of the part, for the names of substreams a serialization keeps in its own data.
        MergeTreeSubstreamNamingVersion substream_naming_version = MergeTreeSubstreamNamingVersion::BASIC;

        /// Type of MergeTree data part we serialize data from if any.
        /// Some serializations may differ from type part for more optimal deserialization.
        MergeTreeDataPartType data_part_type = MergeTreeDataPartType::Unknown;
    };

    struct DeserializeBinaryBulkSettings
    {
        InputStreamGetter getter;
        SubstreamPath path;

        /// Column this read belongs to; with `path` it forms the substreams cache key. Left empty for
        /// caches local to a single deserialization, which have nothing to keep apart.
        String name_in_storage;
        /// Must match the table setting: it decides whether the columns of a flattened Nested group
        /// resolve to one shared offsets stream, and therefore to one cache entry.
        bool share_nested_offsets = true;
        /// The naming scheme of the part, for the names of substreams a serialization keeps in its own data.
        MergeTreeSubstreamNamingVersion substream_naming_version = MergeTreeSubstreamNamingVersion::BASIC;

        /// Sub-objects of a JSON column with at most this many SHARED typed paths read each path from its own regions
        /// in a v2 part; a wider sub-object makes every reader of its paths read them from the plain layout. Used at the
        /// prefix.
        size_t object_shared_data_max_sub_object_paths_to_read_separately = 32;

        /// True if continue reading from previous positions in file. False if made fseek to the start of new granule.
        bool continuous_reading = true;

        bool position_independent_encoding = true;

        bool native_format = false;
        const FormatSettings * format_settings{};

        /// Statistics of `Dynamic`, `JSON`, and `Map`.
        enum class StatisticsMode
        {
            NONE, /// The stream contains no statistics.
            SKIP, /// The stream contains statistics, but they are not needed.
            READ, /// Read the statistics and attach them to the column.
        };
        StatisticsMode read_statistics = StatisticsMode::NONE;
        /// The maximum number of shared data paths in the statistics of Object that the reader's table uses, a default if not set.
        std::optional<size_t> object_shared_data_max_paths_in_statistics;

        /// Callback to start prefetches for specific substreams during prefixes deserialization.
        StreamCallback prefixes_prefetch_callback;
        /// ThreadPool that can be used to read prefixes of subcolumns in parallel.
        /// Setting it requires all the callbacks in these settings to be thread safe: prefixes are then
        /// deserialized from several pool threads at once, each one owning a disjoint set of subcolumns.
        ThreadPool * prefixes_deserialization_thread_pool = nullptr;

        /// If set to true, all prefixes and suffixes should be read from separate specialized substreams.
        /// For example prefix for discriminators in Variant column should be read from a separate
        /// substream VariantDiscriminatorsPrefix instead of substream VariantDiscriminators that is
        /// used for discriminators data.
        /// It's needed in compact parts when we write mark per each substream, because
        /// all prefixes are serialized before the data (suffixes - after) and we need to separate streams
        /// for prefixes/suffixes and for data to be able to seek to them separately.
        bool use_specialized_prefixes_and_suffixes_substreams = false;

        /// Callback to seek specific stream to a specific mark.
        /// Used only in MergeTree for Object shared data deserialization.
        std::function<void(const SubstreamPath &, const MarkInCompressedFile &)> seek_stream_to_mark_callback;
        /// Callback to seek a stream to the mark of a granule of the part, returning the stream's buffer. Used only in
        /// Wide parts of MergeTree, for the marks inside the streams read through views, which refer to granules.
        std::function<ReadBuffer *(const SubstreamPath &, size_t granule)> seek_stream_to_granule_callback;
        /// Callback to seek specific stream to a current mark that we read from.
        /// Used only in MergeTree and Compact part for Object shared data deserialization.
        std::function<void(const SubstreamPath &)> seek_stream_to_current_mark_callback;
        /// Callback to seek specific stream to the start.
        /// Used in MergeTree for prefix deserialization.
        std::function<void(const SubstreamPath &)> seek_to_start_callback;

        /// Callback used to get avg_value_size_hint for each substream.
        std::function<double(const SubstreamPath &)> get_avg_value_size_hint_callback;

        /// Callback used to update avg_value_size_hint for each substream.
        std::function<void(const SubstreamPath &, const IColumn &)> update_avg_value_size_hint_callback;

        /// Callback used to mark a specific stream as unneeded indicating that it won't be used anymore.
        std::function<void(const SubstreamPath &)> release_stream_callback;

        /// Callback to check whether a specific substream exists in the current data part.
        /// Used during deserialization to handle backward compatibility: old parts written
        /// before a new substream was introduced will not have it, and the getter may throw
        /// (e.g. in compact parts) if called for a non-existent substream.
        using CheckStreamExistsCallback = std::function<bool(const SubstreamPath &)>;
        CheckStreamExistsCallback check_stream_exists_callback;

        /// Type of MergeTree data part we deserialize data from if any.
        /// Some serializations may differ from type part for more optimal deserialization.
        MergeTreeDataPartType data_part_type = MergeTreeDataPartType::Unknown;

        /// If true, call release_stream on all streams used in the prefixes deserialization
        /// even for streams that will be used later for data deserialization.
        bool release_all_prefixes_streams = false;

        /// Set for a column that its caller discards after reading it only partially and refills
        /// with defaults - the MergeTree readers, see `IMergeTreeReader::fillMissingColumns`. Only
        /// such a column may be read with its sizes stream present while its elements stream is
        /// missing: a `Nested` column added by `ALTER`, read from parts written before it.
        bool partially_read_columns_are_refilled = false;

        /// Returns true if all marks for the given substream have at most
        /// `max_transitions` distinct consecutive positions.
        /// Used by `SerializationLowCardinality` as a cheap prefilter before
        /// it verifies a single-dictionary part from the `DictionaryKeys` stream.
        std::function<bool(const SubstreamPath &, size_t max_transitions)> has_uniform_marks_callback;

        /// If set, string values that do not match the filter may be replaced with empty strings
        /// during deserialization. It is extracted from a substring search condition in PREWHERE
        /// which is guaranteed to filter out the rows with non-matching values, so the replacement
        /// cannot change the query result. Used only by `SerializationString`.
        std::shared_ptr<const StringValueFilter> string_value_filter;
    };

    /// Call before serializeBinaryBulkWithMultipleStreams chain to write something before first mark.
    /// Column may be used only to retrieve the structure.
    virtual void serializeBinaryBulkStatePrefix(
        const IColumn & /*column*/,
        SerializeBinaryBulkSettings & /*settings*/,
        SerializeBinaryBulkStatePtr & /*state*/) const {}

    /// Call after serializeBinaryBulkWithMultipleStreams chain to finish serialization.
    virtual void serializeBinaryBulkStateSuffix(
        SerializeBinaryBulkSettings & /*settings*/,
        SerializeBinaryBulkStatePtr & /*state*/) const {}

    using SubstreamsDeserializeStatesCache = std::unordered_map<String, DeserializeBinaryBulkStatePtr>;

    /// Call before before deserializeBinaryBulkWithMultipleStreams chain to get DeserializeBinaryBulkStatePtr.
    virtual void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & /*settings*/,
        DeserializeBinaryBulkStatePtr & /*state*/,
        SubstreamsDeserializeStatesCache * /*cache*/) const {}

    /** 'offset' and 'limit' are used to specify range.
      * limit = 0 - means no limit.
      * offset must be not greater than size of column.
      * offset + limit could be greater than size of column
      *  - in that case, column is serialized till the end.
      */
    virtual void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const;

    /// Read no more than limit values and append them into column.
    virtual void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const;

    /** Override these methods for data types that require just single stream (most of data types).
      */
    virtual void serializeBinaryBulk(const IColumn & column, WriteBuffer & ostr, size_t offset, size_t limit) const;
    virtual void deserializeBinaryBulk(
        IColumn & column,
        ReadBuffer & istr,
        size_t limit,
        double avg_value_size_hint) const;

    /** Serialization/deserialization of individual values.
      *
      * These are helper methods for implementation of various formats to input/output for user (like CSV, JSON, etc.).
      * There is no one-to-one correspondence between formats and these methods.
      * For example, TabSeparated and Pretty formats could use same helper method serializeTextEscaped.
      *
      * For complex data types (like arrays) binary serde for individual values may differ from bulk serde.
      * For example, if you serialize single array, it will be represented as its size and elements in single contiguous stream,
      *  but if you bulk serialize column with arrays, then sizes and elements will be written to separate streams.
      */

    /// There is two variants for binary serde. First variant work with Field.
    virtual void serializeBinary(const Field & field, WriteBuffer & ostr, const FormatSettings &) const = 0;
    virtual void deserializeBinary(Field & field, ReadBuffer & istr, const FormatSettings &) const = 0;

    /// Other variants takes a column, to avoid creating temporary Field object.
    /// Column must be non-constant.

    /// Serialize one value of a column at specified row number.
    virtual void serializeBinary(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;
    /// `serializeBinary` of the rows from `begin` to `end`, one after another.
    virtual void serializeBinaryRange(const IColumn & column, size_t begin, size_t end, WriteBuffer & ostr, const FormatSettings & settings) const;
    /// Whether `serializeBinaryRange` is faster than `serializeBinary` of each row.
    [[nodiscard]] virtual bool hasFastSerializeBinaryRange() const;
    /// Deserialize one value and insert into a column.
    /// If method will throw an exception, then column will be in same state as before call to method.
    virtual void deserializeBinary(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;

    /// Method that is used to serialize value for generic hash calculation of a value in the column.
    /// Note that this method should respect compatibility.
    virtual void serializeForHashCalculation(const IColumn & column, size_t row_num, WriteBuffer & ostr) const;

    /// `serializeForHashCalculation` of the rows from `begin` to `end`, stopping after the row that takes `ostr.count` to
    /// `max_bytes` or past. Before each row, writes zero bytes until `ostr.count` is a multiple of `row_alignment`.
    /// Appends `ostr.count` after each row to `row_ends` and returns the row after the last one written.
    [[nodiscard]] virtual size_t serializeRangeForHashCalculation(
        const IColumn & column,
        size_t begin,
        size_t end,
        WriteBuffer & ostr,
        size_t max_bytes,
        size_t row_alignment,
        PaddedPODArray<UInt64> & row_ends) const;

    /// Writes zero bytes until `ostr.count` is a multiple of `row_alignment`, a power of two of at most 8.
    static void alignRowForHashCalculation(WriteBuffer & ostr, size_t row_alignment);

    /** Text serialization with escaping but without quoting.
      */
    virtual void serializeTextEscaped(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;

    virtual void deserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;
    virtual bool tryDeserializeTextEscaped(IColumn & column, ReadBuffer & istr, const FormatSettings &) const;

    /** Text serialization as a literal that may be inserted into a query.
      */
    virtual void serializeTextQuoted(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;

    virtual void deserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;
    virtual bool tryDeserializeTextQuoted(IColumn & column, ReadBuffer & istr, const FormatSettings &) const;

    /** Text serialization for the CSV format.
      */
    virtual void serializeTextCSV(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;
    virtual void deserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;
    virtual bool tryDeserializeTextCSV(IColumn & column, ReadBuffer & istr, const FormatSettings &) const;

    /** Text serialization for the Hive text format. Used only for output.
      * Without escaping or quoting. Complex types separate their elements by the Hive separator
      * for the current nesting level (see getHiveTextDelimiter), threaded through
      * settings.hive_text.nesting_level. The default implementation throws, so only the data
      * types supported in Hive override it.
      */
    virtual void serializeTextHive(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const;

    /** Text serialization for displaying on a terminal or saving into a text file, and the like.
      * Without escaping or quoting.
      */
    virtual void serializeText(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;

    /** Text deserialization in case when buffer contains only one value, without any escaping and delimiters.
      */
    virtual void deserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;
    virtual bool tryDeserializeWholeText(IColumn & column, ReadBuffer & istr, const FormatSettings &) const;

    /** Text serialization intended for using in JSON format.
      */
    virtual void serializeTextJSON(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings &) const = 0;
    virtual void deserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const = 0;
    virtual bool tryDeserializeTextJSON(IColumn & column, ReadBuffer & istr, const FormatSettings &) const;
    virtual void serializeTextJSONPretty(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings, size_t /*indent*/) const
    {
        serializeTextJSON(column, row_num, ostr, settings);
    }


    /** Text serialization for putting into the XML format.
      */
    virtual void serializeTextXML(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const
    {
        serializeText(column, row_num, ostr, settings);
    }

    /** Text deserialization without escaping and quoting. Reads all data until first \n or \t
     *  into a temporary string and then call deserializeWholeText. It was implemented this way
     *  because this function is rarely used and because proper implementation requires a lot of
     *  additional code in data types serialization and ReadHelpers.
     */
    virtual void deserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
    virtual bool tryDeserializeTextRaw(IColumn & column, ReadBuffer & istr, const FormatSettings & settings) const;
    virtual void serializeTextRaw(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const;

    virtual void serializeTextMarkdown(const IColumn & column, size_t row_num, WriteBuffer & ostr, const FormatSettings & settings) const;

    using StreamFileNameSettings = SerializationStreamFileNameSettings;

    static String getFileNameForStream(const NameAndTypePair & column, const SubstreamPath & path, const StreamFileNameSettings & settings);
    static String getFileNameForStream(const String & name_in_storage, const SubstreamPath & path, const StreamFileNameSettings & settings);

    /// Whether the stream is the array sizes of a column of a `Nested`, which its columns share (named after the `Nested`).
    static bool isPossibleOffsetsOfNested(const SubstreamPath & path);

    /// The part of a stream file name that depends on the column only. A part writer asks for the streams of
    /// one column for every granule, and makes this part once.
    struct StreamFileNamePrefix
    {
        String escaped_name;
        /// For a column of a Nested, whose offsets streams are shared: the escaped name of the Nested.
        std::optional<String> escaped_nested_name;
    };

    static StreamFileNamePrefix getStreamFileNamePrefix(const String & name_in_storage, const StreamFileNameSettings & settings);

    /// Puts into `file_name` what `getFileNameForStream(name_in_storage, path, settings)` returns, reusing its memory.
    static void getFileNameForStream(const StreamFileNamePrefix & prefix, const SubstreamPath & path, const StreamFileNameSettings & settings, String & file_name);
    static String getFileNameForRenamedColumnStream(const NameAndTypePair & column_from, const NameAndTypePair & column_to, const String & file_name);
    static String getFileNameForRenamedColumnStream(const String & name_from, const String & name_to, const String & file_name);

    static String getSubcolumnNameForStream(const SubstreamPath & path);
    static String getSubcolumnNameForStream(const SubstreamPath & path, size_t prefix_len, size_t initial_array_level = 0);
    /// Rejects a stale `(path, true)` call, which would otherwise silently bind `true` to `prefix_len`.
    static String getSubcolumnNameForStream(const SubstreamPath & path, bool) = delete;

    /// Key of a stream in SubstreamsCache and SubstreamsDeserializeStatesCache: the full stream file
    /// name, so that one cache can serve the whole read. Streams of different columns cannot collide,
    /// while a flattened Nested group deliberately meets on the offsets stream it shares.
    static String getSubstreamsCacheKeyForStream(const String & name_in_storage, const SubstreamPath & path, bool share_nested_offsets);

    /// `settings` supplies the column the key is built from; the overloads without an explicit path use
    /// `settings.path`, the others are for the few callers that cache a path they built themselves.
    static void addColumnWithNumReadRowsToSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings, ColumnPtr column, size_t num_read_rows);
    static std::optional<std::pair<ColumnPtr, size_t>> getColumnWithNumReadRowsFromSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings);
    static void addElementToSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings, std::unique_ptr<ISubstreamsCacheElement> && element);
    static void addElementToSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings, const SubstreamPath & path, std::unique_ptr<ISubstreamsCacheElement> && element);
    static ISubstreamsCacheElement * getElementFromSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings);
    static ISubstreamsCacheElement * getElementFromSubstreamsCache(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings, const SubstreamPath & path);

    static void addToSubstreamsDeserializeStatesCache(SubstreamsDeserializeStatesCache * cache, const DeserializeBinaryBulkSettings & settings, DeserializeBinaryBulkStatePtr state);
    static void addToSubstreamsDeserializeStatesCache(SubstreamsDeserializeStatesCache * cache, const DeserializeBinaryBulkSettings & settings, const SubstreamPath & path, DeserializeBinaryBulkStatePtr state);
    static DeserializeBinaryBulkStatePtr getFromSubstreamsDeserializeStatesCache(SubstreamsDeserializeStatesCache * cache, const DeserializeBinaryBulkSettings & settings);
    static DeserializeBinaryBulkStatePtr getFromSubstreamsDeserializeStatesCache(SubstreamsDeserializeStatesCache * cache, const DeserializeBinaryBulkSettings & settings, const SubstreamPath & path);

    static bool isSpecialCompressionAllowed(const SubstreamPath & path);

    static size_t getArrayLevel(const SubstreamPath & path, size_t prefix_len);
    static size_t getArrayLevel(const SubstreamPath & path) { return getArrayLevel(path, path.size()); }
    static bool hasSubcolumnForPath(const SubstreamPath & path, size_t prefix_len);
    /// `selected_terminal` names the substream that was actually selected, for the creators that specialize
    /// on it. It defaults to `path[prefix_len - 1]`; pass it explicitly when the selected leaf lives outside
    /// `path`, as it does when the rest of the name was resolved dynamically (see `makeSubcolumnInfo`).
    static SubstreamData
    createFromPath(const SubstreamPath & path, size_t prefix_len, const Substream * selected_terminal = nullptr);

    /// True if the last element of the prefix is declared in the type - a Tuple element, a Variant element or
    /// a JSON typed path - rather than generated by the serialization (`sizeN`, `null`, ...).
    static bool isDeclaredSubstream(const SubstreamPath & path, size_t prefix_len);

    /// Returns true if subcolumn doesn't actually stores any data in column and doesn't require a separate stream
    /// for writing/reading data. For example, it's a null-map subcolumn of Variant type (it's always constructed from discriminators);.
    static bool isEphemeralSubcolumn(const SubstreamPath & path, size_t prefix_len);

    /// Returns true if stream with specified path corresponds to dynamic subcolumn.
    static bool isDynamicSubcolumn(const SubstreamPath & path, size_t prefix_len);

    /// Returns whether a substream should be prefetched.
    static bool isPrefetchNeededForSubstream(const SubstreamPath & path, size_t prefix_len, bool prefetch_json_shared_data_substreams);

    static bool isLowCardinalityDictionarySubcolumn(const SubstreamPath & path);
    static bool isMetadataStream(const SubstreamPath & path);

    /// Returns true if the stream is a shared file read only through views of the streams living in it, never opened
    /// whole.
    static bool isStreamReadThroughViews(const SubstreamPath & path);

    /// The view the stream with this path is read through, if any.
    static std::shared_ptr<const Substream::StreamView> getStreamView(const SubstreamPath & path);
    /// The path of the shared file `file` of the stream's view: the elements before the view's element, then `file`.
    static SubstreamPath getStreamViewFilePath(const SubstreamPath & path, Substream::Type file);

    /// Returns true if the stream holds a single value for the whole part, which every granule reads
    /// (the product quantization codebook). Such a value is written once, after the data of all granules,
    /// so the marks do not delimit it and it has to be read as a whole file.
    static bool isSingleValuePerPartStream(const SubstreamPath & path);

    /// Returns true if stream with specified path corresponds to Variant subcolumn.
    static bool isVariantSubcolumn(const SubstreamPath & path);

    /// In old versions we could escape file names for some specific substreams differently and it can lead
    /// to not found stream file names in new versions. To keep compatibility, if we can't find stream file name
    /// we are trying to change escaping (via StreamFileNameSettings) and try to find stream file name again.
    static bool tryToChangeStreamFileNameSettingsForNotFoundStream(const SubstreamPath & substream_path, StreamFileNameSettings & stream_file_name_settings);

    /// Return true if the specified path contains prefix that should be deserialized in deserializeBinaryBulkStatePrefix.
    static bool hasPrefix(const SubstreamPath & path, bool use_specialized_prefixes_and_suffixes_substreams = false);

    /// If we have data in substreams cache for substream path from settings insert it
    /// into resulting column and return true, otherwise do nothing and return false.
    static bool insertDataFromSubstreamsCacheIfAny(SubstreamsCache * cache, const DeserializeBinaryBulkSettings & settings, IColumn & result_column);
    /// Insert rows from the current deserialized range of cached_column into result_column.
    /// Always copies data via insertRangeFrom — never shares column pointers.
    static void insertDataFromCachedColumn(IColumn & result_column, const ColumnPtr & cached_column, size_t num_read_rows);

    /// Returns the total number of bytes allocated for this serialization object,
    /// including sizeof(*this) and any heap allocations (strings, vectors, etc.).
    virtual size_t allocatedBytes() const { return sizeof(*this); }

    /// Returns true if this serialization supports pooling (caching by hash).
    /// Returns false if the serialization or any of its nested serializations
    /// cannot be cached (e.g. SerializationJSON which contains mutable state).
    virtual bool supportsPooling() const { return true; }

    /// Returns the hash that uniquely identifies this serialization object.
    /// Set by pooled() or manually for non-pooled objects.
    /// Throws LOGICAL_ERROR if the hash has not been set.
    UInt128 getHash() const;

    /// Identity of a custom serialization (`IDataType::setCustomization`), which changes a column's
    /// streams while being invisible to `IDataType::equals`. The class is enough while the serialization
    /// follows from the type; override when it is configured elsewhere.
    virtual String getCustomSerializationIdentity() const { return typeid(*this).name(); }

protected:
    std::optional<UInt128> cached_hash;

    /// Look up the pool by hash; on cache miss call the creator to build
    /// the object.  The creator is invoked at most once and only on miss.
    static SerializationPtr pooled(UInt128 hash, absl::FunctionRef<ISerialization *()> creator);

    void addSubstreamAndCallCallback(SubstreamPath & path, const StreamCallback & callback, const Substream & substream) const;

    template <typename State, typename StatePtr>
    State * checkAndGetState(const StatePtr & state) const;

    template <typename State, typename StatePtr>
    static State * checkAndGetState(const StatePtr & state, const ISerialization * serialization);

    [[noreturn]] void throwUnexpectedDataAfterParsedValue(IColumn & column, ReadBuffer & istr, const FormatSettings &, const String & type_name) const;
};

using SerializationPtr = std::shared_ptr<const ISerialization>;
using Serializations = VectorWithMemoryTracking<SerializationPtr>;
using SerializationByName = std::unordered_map<String, SerializationPtr>;

template <typename State, typename StatePtr>
State * ISerialization::checkAndGetState(const StatePtr & state) const
{
    return checkAndGetState<State, StatePtr>(state, this);
}

template <typename State, typename StatePtr>
State * ISerialization::checkAndGetState(const StatePtr & state, const ISerialization * serialization)
{
    if (!state)
        throwEmptySerializationState(serialization);

    auto * state_concrete = typeid_cast<State *>(state.get());
    if (!state_concrete)
    {
        auto & state_ref = *state;
        throwInvalidSerializationState(serialization, typeid(State), typeid(state_ref));
    }

    return state_concrete;
}

}
