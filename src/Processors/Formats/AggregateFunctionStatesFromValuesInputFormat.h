#pragma once

#include <Formats/FormatSettings.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Formats/IInputFormat.h>


namespace DB
{

/** Implements `aggregate_function_input_format = 'value'` and `'array'` uniformly for every input format.
  *
  * The underlying format is asked to parse a different header: every `AggregateFunction(f, T...)` in it is replaced
  * with the type of the values that `f` aggregates - `T` (or `Tuple(T...)` when there are several arguments), or
  * `Array` of it in the `array` mode. The format reads these values exactly as it reads a column of that type,
  * so the representation is whatever is native for the format: a JSON number or array, a CSV field, a RowBinary
  * or a Parquet value, and so on. This processor then builds the aggregate function states from the values
  * and outputs chunks of the original header. The replacement is applied recursively inside `Array`, `Tuple` and `Map`.
  *
  * Everything that callers may do with an input format is forwarded to the underlying one.
  */
class AggregateFunctionStatesFromValuesInputFormat final : public IInputFormat
{
public:
    using Mode = FormatSettings::AggregateFunctionInputFormat;

    /// The header the underlying format has to parse instead of `header`,
    /// or nullopt if `header` has no `AggregateFunction` columns and the underlying format can be used as is.
    static std::optional<Block> getHeaderToParse(const Block & header, Mode mode);

    AggregateFunctionStatesFromValuesInputFormat(SharedHeader header_, ReadBuffer * in_, InputFormatPtr underlying_, Mode mode_);

    String getName() const override { return "AggregateFunctionStatesFromValuesInputFormat"; }

    Chunk read() override;

    void resetParser() override;
    void setReadBuffer(ReadBuffer & in_) override;
    void resetReadBuffer() override;
    void setBucketsToRead(const FileBucketInfoPtr & buckets_to_read) override { underlying->setBucketsToRead(buckets_to_read); }
    const BlockMissingValues * getMissingValues() const override { return underlying->getMissingValues(); }
    const BlockMissingValues * getOmittedValues() const override { return underlying->getOmittedValues(); }
    void setRowsReadBefore(size_t rows) override { underlying->setRowsReadBefore(rows); }
    void setHeaderRowsReadBefore(size_t rows) override { underlying->setHeaderRowsReadBefore(rows); }
    /// `generate` of this wrapper bypasses `IInputFormat::generate`, so the diagnostic has to be attached
    /// by the underlying format, which parses the values and throws the parse errors.
    void setParseErrorDiagnosticProvider(std::function<String(std::optional<size_t>)> provider) override
    {
        underlying->setParseErrorDiagnosticProvider(std::move(provider));
    }
    [[nodiscard]] std::optional<size_t> getRowsReachedOnParseError() const override { return underlying->getRowsReachedOnParseError(); }
    void setSerializationHints(const SerializationInfoByName & hints) override { underlying->setSerializationHints(hints); }
    void setMapColumnsReadByOneSide(const NameSet & by_keys, const NameSet & by_values) override
    {
        underlying->setMapColumnsReadByOneSide(by_keys, by_values);
    }
    void setBytesPerRowAddedAfterReading(size_t bytes) override { underlying->setBytesPerRowAddedAfterReading(bytes); }
    size_t getApproxBytesReadForChunk() const override { return underlying->getApproxBytesReadForChunk(); }
    size_t getNumSkippedRowsWithErrors() const override { return underlying->getNumSkippedRowsWithErrors(); }
    size_t getApproxRowsReadForChunk() const override { return underlying->getApproxRowsReadForChunk(); }
    std::pair<size_t, size_t> getApproxRowsAndBytesReadAfterLastChunk() const override
    {
        return underlying->getApproxRowsAndBytesReadAfterLastChunk();
    }
    std::optional<size_t> getApproxTotalRowsToRead() const override { return underlying->getApproxTotalRowsToRead(); }
    void needOnlyCount() override { underlying->needOnlyCount(); }
    void setQueryParameters(const NameToNameMap & parameters) override { underlying->setQueryParameters(parameters); }
    std::optional<std::pair<VectorWithMemoryTracking<size_t>, size_t>> getMatchedBuckets() const override { return underlying->getMatchedBuckets(); }
    VectorWithMemoryTracking<std::pair<size_t, Field>> getTopKBestValuesOfBuckets() const override { return underlying->getTopKBestValuesOfBuckets(); }
    bool isTopKFilterApplied() const override { return underlying->isTopKFilterApplied(); }
    [[nodiscard]] bool isJoinRuntimeFilterApplied() const override { return underlying->isJoinRuntimeFilterApplied(); }
    bool isMinMaxFromStatisticsApplied() const override { return underlying->isMinMaxFromStatisticsApplied(); }
    void cacheFilterColumnStatistics() override { underlying->cacheFilterColumnStatistics(); }

protected:
    /// The underlying format already annotates the exceptions with the file name, no need to do it twice.
    Chunk generate() override { return read(); }
    void onCancel() noexcept override { underlying->cancel(); }

private:
    InputFormatPtr underlying;
    /// Connected to the output port of the underlying format, which is driven by this processor and is not a part of the pipeline.
    InputPort port;
    Mode mode;
};

}
