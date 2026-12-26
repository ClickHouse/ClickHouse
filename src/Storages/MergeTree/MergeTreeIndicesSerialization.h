#pragma once

#include <Storages/MergeTree/MergeTreeWriterStream.h>
#include <Storages/MergeTree/MergeTreeReaderStream.h>
#include <Formats/MarkInCompressedFile.h>

#include <algorithm>

namespace DB
{

/// Prefix used by every per-substream skip-index file name on disk: "skp_idx_<name>...".
inline constexpr std::string_view SKIP_INDEX_FILE_PREFIX = "skp_idx_";

/// Reserved name for the per-part archive that aggregates packed skip-index substreams.
/// Cannot collide with a per-file skip-index entry: those start with SKIP_INDEX_FILE_PREFIX
/// (underscore-suffixed), while the archive uses "skp_idx." (dot-suffixed).
inline constexpr std::string_view SKIP_INDICES_PACKED_FILENAME = "skp_idx.packed";

/// True iff @name looks like a per-substream skip-index file name (and so could be a virtual
/// file inside skp_idx.packed). The archive itself uses SKIP_INDICES_PACKED_FILENAME
/// ("skp_idx.packed", dot-suffixed) so this check never matches the archive — callers can use
/// it as a cheap pre-filter before consulting the archive overlay without risking recursion.
inline bool looksLikePackedSkipIndexFile(std::string_view name)
{
    return name.starts_with(SKIP_INDEX_FILE_PREFIX);
}

class IMergeTreeIndexCondition;
class IMergeTreeDataPartInfoForReader;
struct IMergeTreeIndex;
struct MarkRanges;
struct IndexReadTask;
class IndexPrefetchBudget;

/// Represents a substream of a merge tree index.
/// By default skip indexes have one substream (skp_idx_<name>.idx),
/// but some indexes (e.g. text index) may have multiple substreams.
/// Each substream has file with data and file with marks.
struct MergeTreeIndexSubstream
{
    enum class Type
    {
        Regular,
        TextIndexDictionary,
        TextIndexPostings,
        TextIndexPositions,
        TextIndexDocLengths,
    };

    Type type;
    /// Suffix that is added to the end of index substream's filename.
    String suffix;
    /// Extension of the index substream's file with data. Encodes the serialization version (".idx", "idx2", etc.)
    String extension;

    static bool isCompressed(Type type)
    {
        /// Text index postings and positions are not compressed by write buffer,
        /// because the compression is implicitly applied during building them.
        /// Document lengths are quantized `SmallFloat` bytes, which also cannot be compressed efficiently.
        return type != Type::TextIndexPostings && type != Type::TextIndexPositions && type != Type::TextIndexDocLengths;
    }

    /// Text index document lengths are read like a column, so they have a mark per data granule of the part.
    /// The other substreams have a mark per index granule.
    static bool hasMarkPerDataGranule(Type type)
    {
        return type == Type::TextIndexDocLengths;
    }
};

using MergeTreeIndexSubstreams = std::vector<MergeTreeIndexSubstream>;
using MergeTreeIndexVersion = uint8_t;

struct MergeTreeIndexFormat
{
    MergeTreeIndexVersion version;
    MergeTreeIndexSubstreams substreams;

    explicit operator bool() const { return version != 0; }

    [[nodiscard]] bool hasSubstream(MergeTreeIndexSubstream::Type type) const
    {
        return std::ranges::any_of(substreams, [type](const auto & substream) { return substream.type == type; });
    }
};

using MergeTreeIndexWriterStream = MergeTreeWriterStream;
using MergeTreeIndexOutputStreams = std::map<MergeTreeIndexSubstream::Type, MergeTreeIndexWriterStream *>;

class MergeTreeIndexGranularity;

struct MergeTreeIndexSerializationState
{
    const MergeTreeIndexGranularity * index_granularity = nullptr;
    bool can_use_adaptive_granularity = false;
    PlainMarksByName * cached_marks = nullptr;
};

using MergeTreeIndexReaderStream = MergeTreeReaderStream;
using MergeTreeIndexInputStreams = std::map<MergeTreeIndexSubstream::Type, MergeTreeIndexReaderStream *>;

struct MergeTreeIndexDeserializationState
{
    MergeTreeIndexVersion version = 0;
    const IMergeTreeIndexCondition * condition = nullptr;
    const IMergeTreeDataPartInfoForReader & part_info;
    const IMergeTreeIndex & index;
    const MarkRanges * readable_ranges = nullptr;
    bool text_index_read_postings = true;
    /// The read task of the index if the query reads its virtual columns.
    const IndexReadTask * index_read_task = nullptr;
    const MergeTreeReaderSettings & reader_settings;
    /// Set only for indexes analyzed on data read with `use_skip_indexes_prefetch`; null means no prefetch.
    IndexPrefetchBudget * prefetch_budget = nullptr;
};

}
