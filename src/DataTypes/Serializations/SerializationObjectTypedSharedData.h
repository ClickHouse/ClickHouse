#pragma once

#include <Core/MergeTreeSerializationEnums.h>
#include <DataTypes/Serializations/SimpleTextSerialization.h>
#include <Common/Exception.h>

#include <functional>
#include <map>
#include <optional>
#include <span>
#include <vector>

namespace DB
{

class ColumnObject;

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

/// Serialization of the typed shared data of a JSON column: the typed paths declared SHARED, stored inside a MergeTree
/// part in one of three layouts. Paths are sorted by name and everything on disk refers to a path by its position in
/// this order. The stream ObjectTypedSharedDataHeader (.header) starts with <layout>, written by the prefix once per
/// Wide part and per granule in Compact parts.
///
/// Layout SEPARATE, written in Compact parts and in the typed shared data nested in values (both have the Compact
/// data_part_type) when there are at most max_shared_typed_paths_to_store_separately_in_compact_parts paths: after the
/// header, every path in the streams of its type behind ObjectTypedSharedDataPaths and ObjectTypedPath (.paths.<path>),
/// in path order, in the prefix, the data and the suffix. Each reader reads its paths like ordinary typed paths.
///
/// Layout PLAIN: the paths together in a constant number of streams instead of a set of streams per path:
/// - ObjectTypedSharedDataHeader: in Wide parts the suffix appends, per path, <compressed bytes> <uncompressed bytes>
///   of the path's data in the part; paths share compressed blocks, so the compressed bytes are apportioned by the
///   stream's ratio.
/// - ObjectTypedSharedDataPathsData (.paths_data): per granule, per path: <the path's data of the granule, prefix and
///   all substreams of the path type, serialized like a column of a Compact part with a fresh state>. A block is cut
///   before a substream once the open block holds min_compress_block_size bytes, and after the granule's last path.
/// - ObjectTypedSharedDataPathsMarks (.paths_marks): per granule: <number of rows>, then per path <start of the
///   path's data in .paths_data>, as varint deltas.
/// In this layout readers of some paths (SerializationObjectTypedSharedDataPath, SerializationSubObjectTypedSharedData)
/// share the work of a call: the first of them decodes every requested path of the call's granules, seeking to their
/// marks, and caches the columns; the others take them from the substreams cache. The whole column decodes every
/// granule sequentially. Every reader's prefix registers its paths in the structure state shared by the readers of a
/// column.
///
/// Layout REGIONS, written in Wide parts with object_typed_shared_data_serialization_version v2: the streams of the
/// layout PLAIN and the regions, unless spilled data was lost while writing them. The suffix appends <has regions> to
/// the header, then the record of PLAIN if it is 0, or else per path <number of substreams> and per substream <name>
/// <compressed bytes> <uncompressed bytes> <marks slice bytes> of its region and marks slice.
/// - ObjectTypedSharedDataPathsRegionData (.paths_region_data): per path, per substream of the path serialized like a
///   column of a Wide part with one state for the part, its region: the substream's bytes cut into blocks as a Wide
///   part's file is. A mark the path's serialization stores in its data is <granule index, uncompressed offset from the
///   granule's start>.
/// - ObjectTypedSharedDataPathsRegionMarks (.paths_region_marks): per substream, its marks slice: a mark per granule and
///   the final mark, relative to the region's start, in blocks of its own.
/// Readers of some paths read a path over its regions like a column of a Wide part whose files are views of the region
/// streams. The whole column, and a path that another reader of it needs from the plain layout, are read as in PLAIN.
class SerializationObjectTypedSharedData final : public SimpleTextSerialization
{
public:
    struct SharedTypedPath
    {
        String name;
        DataTypePtr type;
        SerializationPtr serialization;
    };

    /// Sorted by name.
    using SharedTypedPaths = std::vector<SharedTypedPath>;

    static UInt128 getHash(const SharedTypedPaths & paths_);
    static SerializationPtr create(SharedTypedPaths paths_);

    size_t allocatedBytes() const override;
    bool supportsPooling() const override;

    void enumerateStreams(EnumerateStreamsSettings & settings, const StreamCallback & callback, const SubstreamData & data) const override;

    void serializeBinaryBulkStatePrefix(
        const IColumn & column, SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkWithMultipleStreams(
        const IColumn & column,
        size_t offset,
        size_t limit,
        SerializeBinaryBulkSettings & settings,
        SerializeBinaryBulkStatePtr & state) const override;

    void serializeBinaryBulkStateSuffix(SerializeBinaryBulkSettings & settings, SerializeBinaryBulkStatePtr & state) const override;

    void deserializeBinaryBulkStatePrefix(
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsDeserializeStatesCache * cache) const override;

    void deserializeBinaryBulkWithMultipleStreams(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStatePtr & state,
        SubstreamsCache * cache) const override;

    void serializeBinary(const Field &, WriteBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void deserializeBinary(Field &, ReadBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void serializeBinary(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void deserializeBinary(IColumn &, ReadBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void serializeText(const IColumn &, size_t, WriteBuffer &, const FormatSettings &) const override { throwNoSerialization(); }
    void deserializeText(IColumn &, ReadBuffer &, const FormatSettings &, bool) const override { throwNoSerialization(); }
    bool tryDeserializeText(IColumn &, ReadBuffer &, const FormatSettings &, bool) const override { throwNoSerialization(); }

    enum class Layout : UInt8
    {
        PLAIN = 1,
        SEPARATE = 2,
        REGIONS = 3,
    };

    /// Where a substream of a path is in a part with regions: its region in .paths_region_data and its marks slice in
    /// .paths_region_marks, each a block-aligned byte range read through a file view. Compressed offsets.
    struct SubstreamRegion
    {
        /// getSubstreamName of the substream.
        String name;
        Substream::SizeHint size = {};
        size_t region_begin = 0;
        size_t marks_begin = 0;
        size_t marks_end = 0;
    };

    /// The header, read once per part and shared by all readers of the column.
    /// Per path, written by the suffix of a Wide part (empty in Compact parts): its bytes always, and the regions of its
    /// substreams only in a part with regions.
    struct PathRecord
    {
        Substream::SizeHint size = {};
        std::vector<SubstreamRegion> substreams;
    };

    struct Header
    {
        Layout layout = Layout::PLAIN;
        /// Layout REGIONS only: the regions are written; false in a part with the plain layout alone.
        bool has_regions = false;
        std::vector<PathRecord> path_records;
    };
    using HeaderPtr = std::shared_ptr<const Header>;

    /// The read state of one SHARED path: its type and serialization, and the remainder of a granule a previous call of
    /// the plain layout cut.
    struct PathState
    {
        String name;
        DataTypePtr type;
        SerializationPtr serialization;
        /// The granule the previous call cut, decoded whole; the rows after remainder_consumed are pending.
        ColumnPtr remainder = {};
        /// Rows of this path's remainder returned already. The plain layout's paths are cut at the same row, each
        /// advances its own.
        size_t remainder_consumed = 0;
        /// Set at the prefix by a reader of the plain layout (the whole column, or a sub-object with more paths than the
        /// threshold): every reader of the path then reads it from the plain layout, so that it is not read from both.
        bool read_from_plain_layout = false;
        /// With regions: the view of each region of the path, in the order of its record's substreams.
        std::vector<std::shared_ptr<const Substream::StreamView>> region_views = {};
    };

    /// The deserialize state of one JSON column's typed shared data, shared by the readers of its SHARED paths (the
    /// per-path readers, the sub-object reader, the whole-data reader), so the header is read once and the plain layout
    /// is decoded once. Created from the header and cached under the .header path.
    struct DeserializeBinaryBulkStateObjectTypedSharedDataStructure : public DeserializeBinaryBulkState
    {
        HeaderPtr header;
        /// The naming scheme of the part, in which the header names the substreams of the regions.
        MergeTreeSubstreamNamingVersion substream_naming_version = MergeTreeSubstreamNamingVersion::BASIC;
        size_t num_paths = 0;
        /// The read state of each path a reader asked for, by its position among the sorted SHARED paths (the decode
        /// order of a granule).
        std::map<size_t, PathState> requested_paths;

        /// Records the path as read; with from_plain_layout every reader of the path reads it from the plain layout.
        void requestPath(size_t path_index, const SharedTypedPath & path, bool from_plain_layout);
        /// A part with the layout REGIONS has the regions of the paths' substreams, so a narrow read goes through them
        /// instead of the plain layout.
        [[nodiscard]] bool hasRegions() const { return header && header->has_regions; }
        /// The path is read from its regions: the part has regions and no reader of the path needs the plain layout. The
        /// prefixes of all readers come before any data, so this does not change while the data is read.
        [[nodiscard]] bool readsFromRegions(size_t path_index) const
        {
            return hasRegions() && !requested_paths.at(path_index).read_from_plain_layout;
        }

        DeserializeBinaryBulkStatePtr cloneImpl(DeserializeBinaryBulkStateCloneContext &) const override
        {
            return std::make_shared<DeserializeBinaryBulkStateObjectTypedSharedDataStructure>(*this);
        }
    };

    /// The structure state of the column, created with the header on the first call and cached under the .header
    /// path, so that every reader's prefix gets the same object. Null when the part has no header stream.
    static DeserializeBinaryBulkStatePtr
    deserializeStructureStatePrefix(DeserializeBinaryBulkSettings & settings, SubstreamsDeserializeStatesCache * cache, size_t num_paths);

    /// The identity element of a path. Behind the ObjectTypedSharedData element it keys the path's column in the
    /// substreams cache; it is skipped in file names.
    static Substream getPathElement(const String & path);

    /// The streams behind settings.path: the three of the layout PLAIN (the data stream with the size hint when given),
    /// and, with with_regions, the two region streams of the layout REGIONS.
    static void enumerateTypedSharedDataStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        std::optional<Substream::SizeHint> data_size_hint,
        bool with_regions = false);

    /// The bytes of the paths [first_path_index, first_path_index + num_paths) from the header's size record; nothing
    /// without a shared state or a record.
    static std::optional<Substream::SizeHint>
    pathsSizeHint(const DeserializeBinaryBulkStatePtr & shared_state, size_t first_path_index, size_t num_paths);

    /// The shortcut of every reader: copies the call's rows of the path from the substreams cache. False when the
    /// first reader of the call has not decoded them yet. settings.path ends with the ObjectTypedSharedData element.
    static bool insertPathFromCache(IColumn & column, const String & path, DeserializeBinaryBulkSettings & settings, SubstreamsCache * cache);

    /// The work of the first reader of the plain layout in a call: decodes the call's rows of every requested path not
    /// read from its regions and caches each path's column under its element. A path the caller owns is decoded straight
    /// into the column own_destination returns for it, the others into columns of the call. settings.path ends with the
    /// ObjectTypedSharedData element.
    static void deserializePlainLayoutPaths(
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        DeserializeBinaryBulkStateObjectTypedSharedDataStructure & shared_state,
        SubstreamsCache * cache,
        const std::function<IColumn *(size_t path_index)> & own_destination);

    /// The name of a substream of a path in the region record: the stream name of a substream path of the path's
    /// serialization, which starts after the path's identity element, rendered without a column name in the part's
    /// naming scheme. Only that scheme keeps the names of the substreams of every accepted type apart.
    static String getSubstreamName(std::span<const Substream> path_substream_path, MergeTreeSubstreamNamingVersion naming_version);

    /// Over the regions, a path is read like a column of a Wide part by `path_serialization` (of the path,
    /// or of a subcolumn of the path type) with the state `path_state`, every substream through the view of its region:
    /// the prefix, the streams with the state, the data. settings.path ends with the path's identity element.
    static void deserializePathRegionsPrefix(
        DeserializeBinaryBulkSettings & settings,
        const DeserializeBinaryBulkStateObjectTypedSharedDataStructure & shared_state,
        size_t path_index,
        const ISerialization & path_serialization,
        DeserializeBinaryBulkStatePtr & path_state,
        SubstreamsDeserializeStatesCache * cache);

    static void enumeratePathRegionsStreams(
        EnumerateStreamsSettings & settings,
        const StreamCallback & callback,
        const DeserializeBinaryBulkStateObjectTypedSharedDataStructure & shared_state,
        size_t path_index,
        const SubstreamData & path_data);

    static void deserializePathRegions(
        IColumn & column,
        size_t limit,
        DeserializeBinaryBulkSettings & settings,
        const DeserializeBinaryBulkStateObjectTypedSharedDataStructure & shared_state,
        size_t path_index,
        const ISerialization & path_serialization,
        DeserializeBinaryBulkStatePtr & path_state,
        SubstreamsCache * cache);

private:
    explicit SerializationObjectTypedSharedData(SharedTypedPaths paths_);

    [[noreturn]] static void throwNoSerialization()
    {
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Serialization of the typed shared data of Object type is used only as a part of Object serialization");
    }

    SharedTypedPaths paths;
};

}
