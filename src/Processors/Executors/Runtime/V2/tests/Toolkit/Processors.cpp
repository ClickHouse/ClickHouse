#include <Processors/Executors/Runtime/V2/tests/Toolkit/Processors.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/ISimpleTransform.h>
#include <Processors/ISink.h>
#include <Processors/ISource.h>
#include <Common/Wyrd/Testing/ExclusiveScope.h>

namespace DB::Runtime::V2
{

namespace
{

class NumbersSource : public ISource
{
public:
    NumbersSource(UInt64 first_value_, size_t count_, std::function<void(size_t)> before_chunk_)
        : ISource(makeHeader(), /*enable_auto_progress=*/ false)
        , first_value(first_value_)
        , count(count_)
        , before_chunk(std::move(before_chunk_))
        , scope("NumbersSource")
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "NumbersSource";
    }

    Status prepare() override
    {
        auto section = scope.enter("prepare");
        return ISource::prepare();
    }

    void work() override
    {
        auto section = scope.enter("work");
        ISource::work();
    }

protected:
    Chunk generate() override
    {
        if (produced == count)
            return {};

        if (before_chunk)
            before_chunk(produced);

        const UInt64 value = first_value + produced;
        produced += 1;
        return makeChunk(value);
    }

private:
    const UInt64 first_value;
    const size_t count;
    const std::function<void(size_t)> before_chunk;
    size_t produced = 0;
    Wyrd::ExclusiveScope scope;
};

class PassTransform : public ISimpleTransform
{
public:
    explicit PassTransform(std::function<void(Chunk &)> transform_chunk_)
        : ISimpleTransform(makeHeader(), makeHeader(), /*skip_empty_chunks_=*/ false)
        , transform_chunk(std::move(transform_chunk_))
        , scope("PassTransform")
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "PassTransform";
    }

    Status prepare() override
    {
        auto section = scope.enter("prepare");
        return ISimpleTransform::prepare();
    }

    void work() override
    {
        auto section = scope.enter("work");
        ISimpleTransform::work();
    }

    void transform(Chunk & chunk) override
    {
        if (transform_chunk)
            transform_chunk(chunk);
    }

private:
    const std::function<void(Chunk &)> transform_chunk;
    Wyrd::ExclusiveScope scope;
};

class CollectingSink : public ISink
{
public:
    explicit CollectingSink(std::function<void(UInt64)> on_chunk_)
        : ISink(makeHeader())
        , on_chunk(std::move(on_chunk_))
        , scope("CollectingSink")
    {
    }

    [[nodiscard]] String getName() const override
    {
        return "CollectingSink";
    }

    Status prepare() override
    {
        auto section = scope.enter("prepare");
        return ISink::prepare();
    }

    void work() override
    {
        auto section = scope.enter("work");
        ISink::work();
    }

    [[nodiscard]] const VectorWithMemoryTracking<UInt64> & getReceived() const
    {
        return received_values;
    }

protected:
    void consume(Chunk chunk) override
    {
        const UInt64 value = chunk.getColumns().front()->getUInt(0);
        if (on_chunk)
            on_chunk(value);

        received_values.push_back(value);
    }

private:
    const std::function<void(UInt64)> on_chunk;
    VectorWithMemoryTracking<UInt64> received_values;
    Wyrd::ExclusiveScope scope;
};

}

SharedHeader makeHeader()
{
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(ColumnUInt64::create(), std::make_shared<DataTypeUInt64>(), "value")});
}

Chunk makeChunk(UInt64 value)
{
    Columns columns;
    columns.emplace_back(ColumnUInt64::create(1, value));
    return Chunk(std::move(columns), 1);
}

ProcessorPtr makeSource(UInt64 first_value, size_t count, std::function<void(size_t)> before_chunk)
{
    return std::make_shared<NumbersSource>(first_value, count, std::move(before_chunk));
}

ProcessorPtr makeTransform(std::function<void(Chunk &)> transform_chunk)
{
    return std::make_shared<PassTransform>(std::move(transform_chunk));
}

ProcessorPtr makeSink(std::function<void(UInt64)> on_chunk)
{
    return std::make_shared<CollectingSink>(std::move(on_chunk));
}

VectorWithMemoryTracking<UInt64> received(const IProcessor & sink)
{
    return dynamic_cast<const CollectingSink &>(sink).getReceived();
}

}
