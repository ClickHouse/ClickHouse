#pragma once

#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>
#include <IO/SharedThreadPools.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/threadPoolCallbackRunner.h>

#include <optional>

namespace DB
{

template <typename Sketch, typename Key>
class PuffinColumnSketches
{
public:
    using Finished = std::optional<MapWithMemoryTracking<Key, String>>;

    explicit PuffinColumnSketches(LoggerPtr log_)
        : log(std::move(log_))
        , runner(
              (getFormatEncodingThreadPool().initializeWithDefaultSettingsIfNotInitialized(), getFormatEncodingThreadPool().get()),
              ThreadName::FORMAT_ENCODER)
    {
    }

    void addColumn(size_t position, Key key, const DataTypePtr & type)
    {
        if (Sketch::isSupportedType(type))
            sketches.push_back({position, std::move(key), Sketch(type)});
    }

    /// One task per column, running while the writer goes on with the next chunk, which waits for them here.
    /// A failure must not fail the write, so it only stops the sketches from being published.
    void update(const Columns & columns)
    {
        try
        {
            runner.waitForAllToFinishAndRethrowFirstError();
            if (failed)
                return;
            /// Makes the append in `enqueueAndKeepTrack` non-allocating, so a scheduled task is always tracked.
            runner.reserve(sketches.size());
            for (auto & column_sketch : sketches)
            {
                runner.enqueueAndKeepTrack([&column_sketch, column = columns[column_sketch.position]]
                {
                    column_sketch.sketch.update(*column);
                });
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot update the column sketches, no statistics will be written");
            failed = true;
        }
    }

    /// The serialized compact sketch of each column by its key, or nothing if an update failed.
    Finished finish()
    {
        runner.waitForAllToFinishAndRethrowFirstError();
        if (failed)
            return {};
        MapWithMemoryTracking<Key, String> result;
        for (const auto & column : sketches)
            result.emplace(column.key, column.sketch.serialize().bytes);
        return result;
    }

private:
    struct ColumnSketch
    {
        size_t position;
        Key key;
        Sketch sketch;
    };

    const LoggerPtr log;
    VectorWithMemoryTracking<ColumnSketch> sketches;
    bool failed = false;
    /// Declared after `sketches`, so its destructor waits for the tasks updating them first.
    ThreadPoolCallbackRunnerLocal<void> runner;
};

}
