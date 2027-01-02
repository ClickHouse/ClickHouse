#include <Formats/FormatParserSharedResources.h>
#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/KeyCondition.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/inplaceBlockConversions.h>

namespace DB
{

namespace Setting
{
    extern const SettingsMaxThreads max_download_threads;
    extern const SettingsMaxThreads max_parsing_threads;
}

FormatParserSharedResources::FormatParserSharedResources(const Settings & settings, size_t num_streams_)
    : max_parsing_threads(settings[Setting::max_parsing_threads])
    , max_io_threads(settings[Setting::max_download_threads])
    , num_streams(num_streams_)
    , default_expressions_sets(createDefaultExpressionsSets())
{
}

FormatParserSharedResourcesPtr FormatParserSharedResources::singleThreaded(const Settings & settings, size_t num_streams_)
{
    auto parser_shared_resources = std::make_shared<FormatParserSharedResources>(settings, num_streams_);
    parser_shared_resources->parseInReadingThreads();
    return parser_shared_resources;
}

void FormatParserSharedResources::parseInReadingThreads()
{
    chassert(parsing_runner.isDisabled());
    max_parsing_threads = 1;
}


void FormatParserSharedResources::finishStream()
{
    num_streams.fetch_sub(1, std::memory_order_relaxed);
}

size_t FormatParserSharedResources::getParsingThreadsPerReader() const
{
    size_t n = num_streams.load(std::memory_order_relaxed);
    n = std::max(n, 1uz);
    return max_parsing_threads / n + (max_parsing_threads % n != 0);
}

size_t FormatParserSharedResources::getIOThreadsPerReader() const
{
    size_t n = num_streams.load(std::memory_order_relaxed);
    n = std::max(n, 1uz);
    return max_io_threads / n + (max_io_threads % n != 0);
}

void FormatParserSharedResources::initOnce(std::function<void()> f)
{
    callOnce(init_flag, init_exception, f);
}

void FormatParserSharedResources::initOpaqueOnce(std::function<void()> f)
{
    callOnce(opaque_init_flag, opaque_init_exception, f);
}

void FormatParserSharedResources::callOnce(std::once_flag & flag, std::exception_ptr & exception, const std::function<void()> & f)
{
    std::call_once(
        flag,
        [&]
        {
            if (exception)
                std::rethrow_exception(copyMutableException(exception));

            try
            {
                f();
            }
            catch (...)
            {
                /// See `FormatFilterInfo::initKeyConditionOnce`: keep the stored exception
                /// an immutable template and hand each caller (including this one) a
                /// private copy, so concurrent `addMessage` up the stack cannot race.
                exception = std::current_exception();
                std::rethrow_exception(copyMutableException(exception));
            }
        });
}

}
