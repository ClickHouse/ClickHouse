#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/CollectionOfDerived.h>
#include <Common/PaddedSpan.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ColumnNumbers.h>
#include <Core/Types_fwd.h>

#include <memory>

namespace DB
{

class ChunkInfo
{
public:
    using Ptr = std::shared_ptr<ChunkInfo>;

    ChunkInfo() = default;
    ChunkInfo(const ChunkInfo&) = default;
    ChunkInfo(ChunkInfo&&) = default;

    [[nodiscard]] virtual Ptr clone() const = 0;
    [[nodiscard]] virtual Ptr merge(const Ptr & right) const
    {
        return right; // merge left into right by default returns right
    }
    virtual ~ChunkInfo() = default;
};


template <typename Derived>
class ChunkInfoCloneable : public ChunkInfo
{
    friend Derived;

private:
    ChunkInfoCloneable() = default;
    ChunkInfoCloneable(const ChunkInfoCloneable & other) = default;

public:
    [[nodiscard]] Ptr clone() const override
    {
        return std::static_pointer_cast<ChunkInfo>(std::make_shared<Derived>(*static_cast<const Derived*>(this)));
    }
};

/**
 * Chunk is a list of columns with the same length.
 * Chunk stores the number of rows in a separate field and supports invariant of equal column length.
 *
 * Chunk has move-only semantic. It's more lightweight than block cause doesn't store names, types and index_by_name.
 *
 * Chunk can have empty set of columns but non-zero number of rows. It helps when only the number of rows is needed.
 * Chunk can have columns with zero number of rows. It may happen, for example, if all rows were filtered.
 * Chunk is empty only if it has zero rows and empty list of columns.
 *
 * Any ChunkInfo may be attached to chunk.
 * It may be useful if additional info per chunk is needed. For example, bucket number for aggregated data.
**/

class Chunk
{
public:
    using ChunkInfoCollection = CollectionOfDerivedItems<ChunkInfo>;

    Chunk() = default;
    Chunk(const Chunk & other) = delete;
    Chunk(Chunk && other) noexcept
        : columns(std::move(other.columns))
        , num_rows(other.num_rows)
        , chunk_infos(std::move(other.chunk_infos))
    {
        other.num_rows = 0;
    }

    Chunk(Columns columns_, UInt64 num_rows_);
    Chunk(MutableColumns columns_, UInt64 num_rows_);

    Chunk & operator=(const Chunk & other) = delete;
    Chunk & operator=(Chunk && other) noexcept
    {
        columns = std::move(other.columns);
        chunk_infos = std::move(other.chunk_infos);
        num_rows = other.num_rows;
        other.num_rows = 0;
        return *this;
    }

    [[nodiscard]] Chunk clone() const;

    void swap(Chunk & other) noexcept
    {
        columns.swap(other.columns);
        std::swap(num_rows, other.num_rows);
        chunk_infos.swap(other.chunk_infos);
    }

    void clear()
    {
        num_rows = 0;
        columns.clear();
        chunk_infos.clear();
    }

    [[nodiscard]] const Columns & getColumns() const { return columns; }
    void setColumns(Columns columns_, UInt64 num_rows_);
    void setColumns(MutableColumns columns_, UInt64 num_rows_);
    Columns detachColumns();
    MutableColumns mutateColumns();
    /** Get empty columns with the same types as in block. */
    [[nodiscard]] MutableColumns cloneEmptyColumns() const;

    ChunkInfoCollection & getChunkInfos() { return chunk_infos; }
    [[nodiscard]] const ChunkInfoCollection & getChunkInfos() const { return chunk_infos; }
    void setChunkInfos(ChunkInfoCollection chunk_infos_) { chunk_infos = std::move(chunk_infos_); }

    [[nodiscard]] UInt64 getNumRows() const { return num_rows; }
    [[nodiscard]] UInt64 getNumColumns() const { return columns.size(); }
    [[nodiscard]] bool hasRows() const { return num_rows > 0; }
    [[nodiscard]] bool hasColumns() const { return !columns.empty(); }
    [[nodiscard]] bool empty() const { return !hasRows() && !hasColumns(); }
    explicit operator bool() const { return !empty(); }

    void addColumn(ColumnPtr column);
    void addColumn(size_t position, ColumnPtr column);
    void erase(size_t position);

    [[nodiscard]] UInt64 bytes() const;
    [[nodiscard]] UInt64 allocatedBytes() const;

    [[nodiscard]] std::string dumpStructure() const;

    /// Select a range of rows, preserving the chunk metadata.
    void cut(size_t start, size_t length);

    /// Filter the columns together so they keep sharing indexes. `result_size` must
    /// equal the number of selected rows, even for a chunk without columns.
    void filter(PaddedSpan<const UInt8> filter, size_t result_size);

    /// Scatter rows into new chunks. The caller decides which metadata applies to each part.
    [[nodiscard]] VectorWithMemoryTracking<Chunk> scatter(size_t num_parts, PaddedSpan<const UInt64> selector) const;

    void compactReplicatedColumns();

    void append(const Chunk & chunk);
    void append(const Chunk & chunk, size_t from, size_t length); // append rows [from, from+length) of chunk

private:
    Columns columns;
    UInt64 num_rows = 0;
    ChunkInfoCollection chunk_infos;

    void checkNumRowsIsConsistent();
};

using Chunks = VectorWithMemoryTracking<Chunk>;

/// AsyncInsert needs two kinds of information:
/// - offsets of different sub-chunks
/// - tokens of different sub-chunks, which are assigned by setting `insert_deduplication_token`.
class AsyncInsertInfo : public ChunkInfoCloneable<AsyncInsertInfo>
{
public:
    AsyncInsertInfo() = default;
    AsyncInsertInfo(const AsyncInsertInfo & other) = default;
    AsyncInsertInfo(const VectorWithMemoryTracking<size_t> & offsets_, const VectorWithMemoryTracking<String> & tokens_)
        : offsets(offsets_)
        , tokens(tokens_)
    {}

    VectorWithMemoryTracking<size_t> offsets;
    VectorWithMemoryTracking<String> tokens;
};

using AsyncInsertInfoPtr = std::shared_ptr<AsyncInsertInfo>;

/// The size of a chunk before `removeSpecialColumnRepresentationsKeepingBytes` converted it. Result limits and quotas count it.
class ChunkBytesBeforeConversion : public ChunkInfoCloneable<ChunkBytesBeforeConversion>
{
public:
    explicit ChunkBytesBeforeConversion(size_t bytes_) : bytes(bytes_) {}
    size_t bytes;
};

/// Converts all columns to full serialization in chunk.
/// It's needed, when you have to access to the internals of the column,
/// or when you need to perform operation with two columns
/// and their structure must be equal (e.g. compareAt).
void convertToFullIfConst(Chunk & chunk);
void convertToFullIfSparse(Chunk & chunk);
void removeSpecialColumnRepresentations(Chunk & chunk);
void removeSpecialColumnRepresentationsKeepingBytes(Chunk & chunk);

/// Analog of materializeBlock: converts const columns to full and removes sparse/replicated representations.
void materializeChunk(Chunk & chunk);

/// Materializes only the specified columns, preserving the representations of the remaining columns.
void materializeChunk(Chunk & chunk, const ColumnNumbers & column_positions);

/// Creates a chunk with the same columns but makes them constants with a default value and a specified number of rows.
Chunk cloneConstWithDefault(const Chunk & chunk, size_t num_rows);

}
