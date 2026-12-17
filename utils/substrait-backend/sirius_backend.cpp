#include <nanoarrow/nanoarrow.h>
#include <nanoarrow/nanoarrow_ipc.h>

#if !SIRIUS_BACKEND_FAKE_ENGINE
#include <sirius/ffi.hpp>
#endif

#include <cerrno>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <string>
#include <boost/asio/buffer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address_v4.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/write.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http.hpp>

namespace asio = boost::asio;
namespace http = boost::beast::http;
using tcp = asio::ip::tcp;

/// A small HTTP server around the Sirius engine. It serves one query at a time.
namespace
{

constexpr size_t max_plan_bytes = 256 * 1024 * 1024;

[[noreturn]] void fail(const std::string & what) { throw std::runtime_error(what); }

void checkArrow(ArrowErrorCode code, const char * what, const ArrowError * error = nullptr)
{
    if (code == NANOARROW_OK)
        return;
    std::string message = std::string(what) + ": " + std::strerror(code);
    if (error && error->message[0])
        message += std::string(" (") + error->message + ")";
    fail(message);
}

/// `execute` runs a Substrait plan and fills `stream` with the result. The caller releases the stream.
#if SIRIUS_BACKEND_FAKE_ENGINE

/// Answers every plan with one row with one `Int64` column, the size of the plan.
struct Engine
{
    explicit Engine(const std::string &) { }

    void execute(const std::string & plan, ArrowArrayStream & stream)
    {
        ArrowSchema schema;
        ArrowSchemaInit(&schema);
        checkArrow(ArrowSchemaSetTypeStruct(&schema, 1), "ArrowSchemaSetTypeStruct");
        checkArrow(ArrowSchemaSetType(schema.children[0], NANOARROW_TYPE_INT64), "ArrowSchemaSetType");
        checkArrow(ArrowSchemaSetName(schema.children[0], "plan_bytes"), "ArrowSchemaSetName");

        ArrowArray array;
        checkArrow(ArrowArrayInitFromSchema(&array, &schema, nullptr), "ArrowArrayInitFromSchema");
        checkArrow(ArrowArrayStartAppending(&array), "ArrowArrayStartAppending");
        checkArrow(ArrowArrayAppendInt(array.children[0], static_cast<int64_t>(plan.size())), "ArrowArrayAppendInt");
        checkArrow(ArrowArrayFinishElement(&array), "ArrowArrayFinishElement");
        checkArrow(ArrowArrayFinishBuildingDefault(&array, nullptr), "ArrowArrayFinishBuildingDefault");

        checkArrow(ArrowBasicArrayStreamInit(&stream, &schema, 1), "ArrowBasicArrayStreamInit");
        ArrowBasicArrayStreamSetArray(&stream, 0, &array);
    }
};

#else

struct Engine
{
    explicit Engine(const std::string & config_path)
        : context(config_path.empty() ? std::make_unique<sirius::ffi::Context>() : std::make_unique<sirius::ffi::Context>(config_path))
    {
    }

    void execute(const std::string & plan, ArrowArrayStream & stream)
    {
        context->execute_substrait(plan, reinterpret_cast<std::uintptr_t>(&stream));
    }

    std::unique_ptr<sirius::ffi::Context> context;
};

#endif

/// The body of the request, a serialized `substrait.Plan`.
std::string readPlan(tcp::socket & socket)
{
    boost::beast::flat_buffer buffer;
    http::request_parser<http::string_body> parser;
    parser.body_limit(max_plan_bytes);
    http::read(socket, buffer, parser);

    auto request = parser.release();
    if (request.method() != http::verb::post)
        fail("only POST is supported, got: " + std::string(request.method_string()));
    if (request.body().empty())
        fail("the request has no plan");

    const std::string query_id(request["X-ClickHouse-Query-Id"]);
    std::fprintf(stderr, "query %s: plan of %zu bytes\n", query_id.c_str(), request.body().size());
    return std::move(request.body());
}

ArrowErrorCode
writeToSocket(ArrowIpcOutputStream * stream, const void * buf, int64_t buf_size_bytes, int64_t * size_written_out, ArrowError * error)
{
    /// An empty chunk would end the body.
    boost::system::error_code code;
    if (buf_size_bytes > 0)
        asio::write(
            *static_cast<tcp::socket *>(stream->private_data),
            http::make_chunk(asio::buffer(buf, static_cast<size_t>(buf_size_bytes))),
            code);
    if (code)
    {
        ArrowErrorSet(error, "%s", code.message().c_str());
        return EIO;
    }
    *size_written_out = buf_size_bytes;
    return NANOARROW_OK;
}

void releaseOutput(ArrowIpcOutputStream * stream) { stream->release = nullptr; }

void handle(tcp::socket & socket, Engine & engine)
{
    ArrowArrayStream result;
    result.release = nullptr;

    try
    {
        engine.execute(readPlan(socket), result);
    }
    catch (const std::exception & e)
    {
        std::fprintf(stderr, "failed: %s\n", e.what());
        http::response<http::string_body> response{http::status::internal_server_error, 11};
        response.set(http::field::content_type, "text/plain");
        response.keep_alive(false);
        response.body() = e.what();
        response.prepare_payload();
        http::write(socket, response);
        return;
    }

    /// The body is chunked. A body without its last chunk tells the client that the answer was cut short.
    http::response<http::empty_body> header{http::status::ok, 11};
    header.set(http::field::content_type, "application/vnd.apache.arrow.stream");
    header.chunked(true);
    header.keep_alive(false);
    http::response_serializer<http::empty_body> serializer{header};
    http::write_header(socket, serializer);

    ArrowIpcOutputStream output;
    output.write = &writeToSocket;
    output.release = &releaseOutput;
    output.private_data = &socket;

    ArrowIpcWriter writer;
    checkArrow(ArrowIpcWriterInit(&writer, &output), "ArrowIpcWriterInit");

    /// The status line is already sent, so a failure here leaves the body without its last chunk.
    ArrowError error;
    ArrowErrorInit(&error);
    const ArrowErrorCode code = ArrowIpcWriterWriteArrayStream(&writer, &result, &error);
    ArrowIpcWriterReset(&writer);
    if (result.release)
        result.release(&result);
    checkArrow(code, "cannot write the result", &error);
    asio::write(socket, http::make_chunk_last());
}

}

int main(int argc, char ** argv)
{
    if (argc < 2 || argc > 3)
    {
        std::fprintf(stderr, "Usage: %s <port> [<sirius config file>]\n", argv[0]);
        return 2;
    }
    const auto port = static_cast<uint16_t>(std::atoi(argv[1]));
    const std::string config_path = argc == 3 ? argv[2] : "";

    try
    {
        Engine engine(config_path);
        asio::io_context io;
        tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), port));
        std::fprintf(stderr, "listening on 127.0.0.1:%u\n", static_cast<unsigned>(port));

        while (true)
        {
            tcp::socket socket(io);
            acceptor.accept(socket);
            try
            {
                handle(socket, engine);
            }
            catch (const std::exception & e)
            {
                std::fprintf(stderr, "connection failed: %s\n", e.what());
            }
        }
    }
    catch (const std::exception & e)
    {
        std::fprintf(stderr, "fatal: %s\n", e.what());
        return 1;
    }
}
