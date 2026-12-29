#include <Processors/QueryPlan/Substrait/ReadFromSubstraitBackend.h>

#if USE_SUBSTRAIT

#include <Columns/ColumnConst.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/PeekableReadBuffer.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Processors/Formats/IInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Processors/ISource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/StorageFile.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

namespace DB
{

namespace Setting
{
extern const SettingsNonZeroUInt64 max_block_size;
}

namespace ErrorCodes
{
extern const int INCORRECT_DATA;
}

namespace
{

/// A body that ends when the connection closes cannot be told from one that was cut short.
bool hasBodyLength(const Map & response_headers)
{
    return std::ranges::any_of(
        response_headers,
        [](const Field & field)
        {
            const auto & header = field.safeGet<Tuple>();
            const auto & name = header.at(0).safeGet<String>();
            return Poco::icompare(name, "Content-Length") == 0
                || (Poco::icompare(name, "Transfer-Encoding") == 0 && Poco::icompare(header.at(1).safeGet<String>(), "chunked") == 0);
        });
}

/// Sends the plan to the backend on the first pull and returns the rows of its answer. The answer is an Arrow IPC stream.
class SubstraitBackendSource final : public ISource
{
public:
    SubstraitBackendSource(
        SharedHeader header_,
        String serialized_plan_,
        String backend_url_,
        ContextPtr context_,
        const ReadFromSubstraitBackend::Files & files)
        : ISource(std::move(header_))
        , serialized_plan(std::move(serialized_plan_))
        , backend_url(std::move(backend_url_))
        , context(std::move(context_))
    {
        for (const auto & file : files)
            file_holders.push_back(file->holdForExternalRead(context));
    }

    String getName() const override { return "SubstraitBackend"; }

protected:
    Chunk generate() override
    {
        if (!reader)
            start();

        Chunk chunk;
        while (reader->pull(chunk))
            if (chunk)
                return chunk;
        return {};
    }

private:
    void start()
    {
        backend = requestBackend();
        if (!hasBodyLength(backend->getResponseHeaders()))
            throw Exception(
                ErrorCodes::INCORRECT_DATA, "The backend must send its answer with `Content-Length` or with chunked transfer encoding");
        response = std::make_unique<PeekableReadBuffer>(*backend);

        pipeline = std::make_unique<QueryPipeline>(makeConvertingPipe(readBackendHeader()));
        reader = std::make_unique<PullingPipelineExecutor>(*pipeline);
    }

    /// The columns of the answer with the types that the backend gives.
    /// Reads the schema and goes back to the first byte of the answer, because the input format reads the schema too.
    Block readBackendHeader()
    {
        /// A column is `Nullable` when its Arrow field is, whatever the schema inference settings of the query say.
        auto format_settings = getFormatSettings(context);
        format_settings.schema_inference_make_columns_nullable = 2;

        Block backend_header;
        {
            PeekableReadBufferCheckpoint checkpoint(*response, /*auto_rollback_=*/true);
            const auto schema_reader = FormatFactory::instance().getSchemaReader("ArrowStream", *response, context, format_settings);
            for (const auto & column : schema_reader->readSchema())
                backend_header.insert({column.type->createColumn(), column.type, column.name});
        }

        if (backend_header.getNames() != getPort().getHeader().getNames())
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "The backend returned columns {}, the Substrait plan returns {}",
                backend_header.dumpNames(),
                getPort().getHeader().dumpNames());

        return backend_header;
    }

    /// Reads the answer with the types that the backend gives and converts the rows to the types of the plan.
    Pipe makeConvertingPipe(const Block & backend_header)
    {
        auto input = FormatFactory::instance().getInput(
            "ArrowStream", *response, backend_header, context, context->getSettingsRef()[Setting::max_block_size]);

        const auto & plan_header = getPort().getHeader();
        auto converting = ActionsDAG::makeConvertingActions(
            backend_header.getColumnsWithTypeAndName(),
            materializeBlock(plan_header).getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Position,
            context);

        /// A constant of the plan is an ordinary column in the answer. Its value is taken from the plan.
        auto & outputs = converting.getOutputs();
        for (size_t i = 0; i < outputs.size(); ++i)
        {
            const auto & column = plan_header.getByPosition(i);
            if (const auto * constant = typeid_cast<const ColumnConst *>(column.column.get()))
                outputs[i] = &converting.addColumn(constant->getPtr(), column.type, column.name);
        }
        converting.removeUnusedActions(/*allow_remove_inputs=*/false);

        auto convert = std::make_shared<ExpressionActions>(std::move(converting), ExpressionActionsSettings(context));

        Pipe pipe(std::move(input));
        pipe.addSimpleTransform([&](const SharedHeader & stream_header)
                                { return std::make_shared<ExpressionTransform>(stream_header, convert); });
        return pipe;
    }

    ReadWriteBufferFromHTTPPtr requestBackend() const
    {
        const auto & settings = context->getSettingsRef();

        /// A retry would run the whole query again.
        auto read_settings = context->getReadSettings();
        read_settings.http_settings.max_tries = 1;

        return BuilderRWBufferFromHTTP(Poco::URI(backend_url))
            .withConnectionGroup(HTTPConnectionGroupType::HTTP)
            .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
            .withSettings(read_settings)
            .withHeaders({{"Content-Type", "application/x-protobuf"}, {"X-ClickHouse-Query-Id", context->getCurrentQueryId()}})
            .withTimeouts(ConnectionTimeouts::getHTTPTimeouts(settings, context->getServerSettings()))
            .withHostFilter(&context->getRemoteHostFilter())
            .withOutCallback([this](WriteBuffer & out) { out.write(serialized_plan.data(), serialized_plan.size()); })
            .withOutCallbackFixedContentLength(serialized_plan.size())
            .withDelayInit(false)
            .create(Poco::Net::HTTPBasicCredentials{});
    }

    String serialized_plan;
    String backend_url;
    ContextPtr context;
    VectorWithMemoryTracking<std::shared_ptr<const void>> file_holders;

    ReadWriteBufferFromHTTPPtr backend;
    std::unique_ptr<PeekableReadBuffer> response;
    std::unique_ptr<QueryPipeline> pipeline;
    std::unique_ptr<PullingPipelineExecutor> reader;
};

}

ReadFromSubstraitBackend::ReadFromSubstraitBackend(
    SharedHeader output_header_, substrait::Plan plan_, String backend_url_, ContextPtr context_, Files files_)
    : ISourceStep(std::move(output_header_))
    , plan(std::move(plan_))
    , backend_url(std::move(backend_url_))
    , context(std::move(context_))
    , files(std::move(files_))
{
}

void ReadFromSubstraitBackend::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.init(Pipe(std::make_shared<SubstraitBackendSource>(getOutputHeader(), plan.SerializeAsString(), backend_url, context, files)));
}

QueryPlanStepPtr ReadFromSubstraitBackend::clone() const { return std::make_unique<ReadFromSubstraitBackend>(*this); }

}

#endif
