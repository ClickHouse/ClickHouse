#pragma once

#include <Columns/IColumn.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/ICompressionCodec.h>
#include <Core/ColumnWithTypeAndName.h>
#include <Core/Field.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromVector.h>
#include <Interpreters/castColumn.h>
#include <base/defines.h>
#include <Common/Exception.h>
#include <Common/PODArray.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

/// ColumnBLOB is a special column type that stores a serialized and compressed version of another column.
/// Most of the `IColumn` methods are not applicable to it, thus they throw exceptions.
/// Used to offload the (de)serialization and (de)compression of columns to the pipeline threads instead of TCPHandler and remote connection threads.
/// Methods `toBLOB` and `fromBLOB` are used to convert between the original column and the BLOB representation.
/// See `MarshallBlocksTransform`, `UnmarshallBlocksTransform`, and `SerializationDetached`.
class ColumnBLOB final : public COWHelper<IColumnHelper<ColumnBLOB>, ColumnBLOB>
{
public:
    using BLOB = PODArray<char>;

private:
    friend class COWHelper<IColumnHelper<ColumnBLOB>, ColumnBLOB>;

    // The argument is supposed to be some ColumnBLOB's internal BLOB,
    // the return value is the reconstructed column.
    using FromBLOB = std::function<ColumnPtr(const BLOB &)>;

    ColumnBLOB(
        ColumnWithTypeAndName wrapped_column_, CompressionCodecPtr codec, UInt64 client_revision, const FormatSettings & format_settings)
        : rows(wrapped_column_.column->size())
        , wrapped_column(wrapped_column_.column)
    {
        chassert(wrapped_column);
        /// Keep the representation that was actually serialized into the BLOB: the kind stack announced on the
        /// wire is computed from the wrapped column, so it must not contain kinds that `getSerializationAndColumn`
        /// removed for the peer revision (e.g. a non-native `LowCardinality` column for a peer without the
        /// `LOW_CARDINALITY` kind).
        wrapped_column = toBLOB(blob, wrapped_column_, codec, client_revision, format_settings);
    }

    ColumnBLOB(FromBLOB task, ColumnPtr wrapped_column_, size_t rows_)
        : rows(rows_)
        , wrapped_column(std::move(wrapped_column_))
        , from_blob_task(std::move(task))
    {
        chassert(wrapped_column);
    }

    /// Empty receiving BLOB carrying only the nested template column; the BLOB bytes, row count and
    /// from_blob_task are filled in later by SerializationDetached during deserialization.
    explicit ColumnBLOB(ColumnPtr wrapped_column_)
        : rows(0)
        , wrapped_column(std::move(wrapped_column_))
    {
        chassert(wrapped_column);
    }

    /// Needed so that `IColumn::mutate` can clone a shared `ColumnBLOB` (e.g. in
    /// `RemoteQueryExecutor::adaptBlockStructure` when applying a deferred cast).
    /// `from_blob_task` must operate on its `BLOB` argument rather than capturing
    /// `this->blob`, otherwise the clone would re-read the original's data.
    ColumnBLOB(const ColumnBLOB & other)
        : COWHelper(other)
        , blob(other.blob.begin(), other.blob.end())
        , rows(other.rows)
        , wrapped_column(other.wrapped_column)
        , from_blob_task(other.from_blob_task)
    {
    }

public:
    const char * getFamilyName() const override { return "BLOB"; }

    size_t size() const override { return rows; }
    size_t byteSize() const override { return wrapped_column->byteSize() + blob.size(); }
    size_t allocatedBytes() const override { return wrapped_column->allocatedBytes() + blob.capacity(); }

    BLOB & getBLOB() { return blob; }
    const BLOB & getBLOB() const { return blob; }

    /// Set after the raw BLOB is read so that `size()` reports the number of rows in the block.
    void setRows(size_t rows_) { rows = rows_; }
    /// Install the task that reconstructs the original column from the BLOB (used later by `convertFrom`).
    void setFromBLOBTask(FromBLOB task) { from_blob_task = std::move(task); }

    const ColumnPtr & getWrappedColumn() const
    {
        chassert(wrapped_column);
        return wrapped_column;
    }

    MutableColumnPtr cloneEmpty() const override
    {
        chassert(wrapped_column);
        return wrapped_column->cloneEmpty();
    }

    ColumnPtr convertFrom() const
    {
        chassert(from_blob_task);
        return from_blob_task(blob);
    }

    ColumnPtr convertToFullColumnIfDetached() const override { return convertFrom(); }

    /// Creates serialized and compressed blob from the source column.
    /// Returns the column in the representation that was written, adjusted for `client_revision`.
    static ColumnPtr toBLOB(
        BLOB & blob,
        ColumnWithTypeAndName wrapped_column,
        CompressionCodecPtr codec,
        UInt64 client_revision,
        const FormatSettings & format_settings)
    {
        WriteBufferFromVector<BLOB> wbuf(blob);
        CompressedWriteBuffer compressed_buffer(wbuf, codec);
        /// The type announced on the wire gets the state version of a versioned aggregate function derived from the negotiated revision,
        /// and the reader parses the payload according to the announced type, so derive it the same way as `NativeWriter::write` does.
        NativeWriter::setAggregateFunctionStateVersions(wrapped_column.type, client_revision);
        auto [serialization, _, column_to_write] = NativeWriter::getSerializationAndColumn(client_revision, wrapped_column);
        NativeWriter::writeData(
            *serialization, column_to_write, compressed_buffer, &format_settings, 0, column_to_write->size(), client_revision);
        compressed_buffer.finalize();
        return column_to_write;
    }

    /// Decompresses and deserializes the blob into the source column.
    static ColumnPtr fromBLOB(
        const BLOB & blob,
        MutableColumnPtr nested,
        SerializationPtr nested_serialization,
        size_t rows,
        const FormatSettings * format_settings)
    {
        ReadBufferFromMemory rbuf(blob.data(), blob.size());
        CompressedReadBuffer decompressed_buffer(rbuf);
        /// The blob is received from another server, which compresses it with a network codec, see `toBLOB`.
        decompressed_buffer.refuseGatedCodecs();
        chassert(nested->empty());
        NativeReader::readData(*nested_serialization, *nested, decompressed_buffer, format_settings, rows, nullptr, nullptr);
        return nested;
    }

    void addCast(DataTypePtr from, DataTypePtr to)
    {
        chassert(from_blob_task);
        from_blob_task = [from_task = std::move(from_blob_task), from, to](const BLOB & blob_arg)
        {
            ColumnWithTypeAndName col;
            col.column = from_task(blob_arg);
            col.type = from;
            return castColumn(col, to);
        };
    }

    /// All other methods throw the exception.

    TypeIndex getDataType() const override { throwInapplicable(); }
    Field operator[](size_t) const override { throwInapplicable(); }
    void get(size_t, Field &) const override { throwInapplicable(); }
    void getValueNameImpl(WriteBufferFromOwnString &, size_t, const Options &) const override { throwInapplicable(); }
    std::string_view getDataAt(size_t) const override { throwInapplicable(); }
    bool supportsGetDataAt() const override { return false; }
    bool isDefaultAt(size_t) const override { throwInapplicable(); }
    bool hasOnlyTypeDefaults() const override { throwInapplicable(); }
    void insert(const Field &) override { throwInapplicable(); }
    bool tryInsert(const Field &) override { throwInapplicable(); }
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    void insertRangeFrom(const IColumn &, size_t, size_t) override { throwInapplicable(); }
#else
    void doInsertRangeFrom(const IColumn &, size_t, size_t) override { throwInapplicable(); }
#endif
    void insertData(const char *, size_t) override { throwInapplicable(); }
    void insertDefault() override { throwInapplicable(); }
    void popBack(size_t) override { throwInapplicable(); }
    std::string_view serializeValueIntoArena(size_t, Arena &, char const *&, const IColumn::SerializationSettings *) const override { throwInapplicable(); }
    char * serializeValueIntoMemory(size_t, char *, const IColumn::SerializationSettings *) const override { throwInapplicable(); }
    void deserializeAndInsertFromArena(ReadBuffer &, const IColumn::SerializationSettings *) override { throwInapplicable(); }
    void updateHashWithValue(size_t, SipHash &) const override { throwInapplicable(); }
    void computeHashInto(size_t, size_t, UInt32 *, bool) const override { throwInapplicable(); }
    void updateHashFast(SipHash &) const override { throwInapplicable(); }

    ColumnPtr filter(FilterView, ssize_t) const override { throwInapplicable(); }
    void filter(FilterView) override { throwInapplicable(); }
    void expand(FilterView, bool) override { throwInapplicable(); }
    ColumnPtr permute(PermutationView, size_t) const override { throwInapplicable(); }
    ColumnPtr index(const IColumn &, size_t) const override { throwInapplicable(); }
#if !defined(DEBUG_OR_SANITIZER_BUILD)
    int compareAt(size_t, size_t, const IColumn &, int) const override { throwInapplicable(); }
#else
    int doCompareAt(size_t, size_t, const IColumn &, int) const override { throwInapplicable(); }
#endif
    void compareColumn(const IColumn &, size_t, PaddedPODArray<UInt64> *, PaddedPODArray<Int8> &, int, int) const override
    {
        throwInapplicable();
    }
    bool hasEqualValues() const override { throwInapplicable(); }
    void getPermutation(IColumn::PermutationSortDirection, IColumn::PermutationSortStability, size_t, int, Permutation &) const override
    {
        throwInapplicable();
    }
    void updatePermutation(
        IColumn::PermutationSortDirection, IColumn::PermutationSortStability, size_t, int, Permutation &, EqualRanges &) const override
    {
        throwInapplicable();
    }
    ColumnPtr replicate(OffsetsView) const override { throwInapplicable(); }
    VectorWithMemoryTracking<MutableColumnPtr> scatter(size_t, SelectorView) const override { throwInapplicable(); }
    void gather(ColumnGathererStream &) override { throwInapplicable(); }
    void getExtremes(Field &, Field &, size_t, size_t) const override { throwInapplicable(); }
    size_t byteSizeAt(size_t) const override { throwInapplicable(); }
    double getRatioOfDefaultRows(double) const override { throwInapplicable(); }
    UInt64 getNumberOfDefaultRows() const override { throwInapplicable(); }
    void getIndicesOfNonDefaultRows(Offsets &, size_t, size_t) const override { throwInapplicable(); }

    bool hasDynamicStructure() const override { throwInapplicable(); }
    void takeExactDynamicStructureFrom(const IColumn &) override { throwInapplicable(); }
    void chooseDynamicStructureForMerge(const VectorWithMemoryTracking<ColumnPtr> &, std::optional<size_t>) override { throwInapplicable(); }
    void fixDynamicStructure() override { throwInapplicable(); }

private:
    /// Compressed and serialized representation of the wrapped column.
    BLOB blob;

    size_t rows;
    ColumnPtr wrapped_column;

    /// Set only in cast of "from" conversion
    FromBLOB from_blob_task;

    [[noreturn]] void throwInapplicable() const
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ColumnBLOB should be converted to a regular column before usage");
    }
};

[[nodiscard]] inline Block convertBLOBColumns(const Block & block)
{
    Block res;
    res.info = block.info;
    for (const auto & elem : block)
    {
        ColumnWithTypeAndName column = elem;
        if (const auto * col = typeid_cast<const ColumnBLOB *>(column.column.get()))
            column.column = col->convertFrom();
        res.insert(std::move(column));
    }
    return res;
}
}
