#include <gtest/gtest.h>

#include <Core/ProtocolDefines.h>
#include <Core/Settings.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/NativeWriter.h>
#include <Interpreters/ClientInfo.h>
#include <Storages/Distributed/Defines.h>
#include <Storages/Distributed/DistributedAsyncInsertHeader.h>
#include <Common/config_version.h>
#include <Common/logger_useful.h>

#include <city.h>

#include <filesystem>
#include <unistd.h>

using namespace DB;

namespace
{

/// The checksum of the header, as `DistributedSink` writes it: two little-endian numbers.
void writeHeaderChecksum(std::string_view header, WriteBuffer & out)
{
    const auto checksum = CityHash_v1_0_2::CityHash128(header.data(), header.size());
    writeBinaryLittleEndian(checksum.low64, out);
    writeBinaryLittleEndian(checksum.high64, out);
}

/// A queue file in the current layout, carrying an embedded `ClientInfo` with the given version.
void writeCurrentLayout(WriteBuffer & out, const String & query, UInt64 version_major, UInt64 version_minor, UInt64 version_patch)
{
    ClientInfo client_info;
    client_info.query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
    client_info.interface = ClientInfo::Interface::TCP;
    client_info.initial_address = Poco::Net::SocketAddress("127.0.0.1:9000");
    client_info.client_version_major = version_major;
    client_info.client_version_minor = version_minor;
    client_info.client_version_patch = version_patch;
    client_info.client_tcp_protocol_version = version_major == 0 ? 0 : DBMS_TCP_PROTOCOL_VERSION;

    WriteBufferFromOwnString header_buf;
    writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, header_buf);
    writeStringBinary(query, header_buf);
    Settings settings;
    settings.write(header_buf);
    client_info.write(header_buf, DBMS_TCP_PROTOCOL_VERSION, /*with_trailing_fields=*/ false);
    header_buf.finalize();

    const std::string_view header = header_buf.stringView();
    writeVarUInt(DBMS_DISTRIBUTED_SIGNATURE_HEADER, out);
    writeStringBinary(header, out);
    writeHeaderChecksum(header, out);
}

/// Serializes a queue file with `write_layout`, then reads it back through `DistributedAsyncInsertHeader::read`.
template <typename WriteLayout>
DistributedAsyncInsertHeader roundTrip(const String & name, WriteLayout && write_layout)
{
    const auto path = std::filesystem::temp_directory_path()
        / fmt::format("gtest_distributed_async_insert_header.{}.{}.bin", getpid(), name);

    {
        WriteBufferFromFile out(path);
        write_layout(out);
        out.finalize();
    }

    ReadBufferFromFile in(path);
    DistributedAsyncInsertHeader header = DistributedAsyncInsertHeader::read(in, getLogger("gtest_distributed_async_insert_header"));
    std::filesystem::remove(path);
    return header;
}

}

/// A server-initiated query context of an older server (a `Buffer` flush, a streaming consumer, an
/// asynchronous insert flush) wrote a zero version in the embedded `ClientInfo`. The zero version must be
/// replaced with this server's own, or the receiving shard would treat the initiator as a pre-23.3 server
/// and apply legacy compatibility downgrades.
TEST(DistributedAsyncInsertHeader, FillsZeroVersionForCurrentLayout)
{
    const auto header = roundTrip("current_zero", [](WriteBuffer & out) { writeCurrentLayout(out, "INSERT INTO t VALUES", 0, 0, 0); });

    EXPECT_EQ(header.insert_query, "INSERT INTO t VALUES");
    EXPECT_EQ(header.client_info.client_version_major, VERSION_MAJOR);
    EXPECT_EQ(header.client_info.client_version_minor, VERSION_MINOR);
    EXPECT_EQ(header.client_info.client_version_patch, VERSION_PATCH);
    EXPECT_EQ(header.client_info.client_tcp_protocol_version, DBMS_TCP_PROTOCOL_VERSION);
}

/// The embedded `ClientInfo` layout of the queue-file header is frozen: fields added after the freeze
/// (`client_agent`, `is_internal`, `current_roles`, `http_handler_name`, `http_request_url`, `http_host`,
/// `tls_sni`) must not be serialized with `with_trailing_fields = false`, or an older binary draining the file
/// would misinterpret the fields that follow the embedded `ClientInfo` - starting with `rows` and `bytes`.
TEST(DistributedAsyncInsertHeader, HTTPHandlerFieldsDoNotShiftEmbeddedLayout)
{
    const auto header = roundTrip("http_handler_frozen_layout", [](WriteBuffer & out)
    {
        ClientInfo client_info;
        client_info.query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
        client_info.interface = ClientInfo::Interface::HTTP;
        client_info.http_method = ClientInfo::HTTPMethod::POST;
        client_info.initial_address = Poco::Net::SocketAddress("127.0.0.1:9000");
        client_info.http_handler_name = "some_handler";
        client_info.http_request_url = "/some/url";
        client_info.http_host = "some.host:8443";
        client_info.tls_sni = "some.host";

        WriteBufferFromOwnString header_buf;
        writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, header_buf);
        writeStringBinary("INSERT INTO t VALUES", header_buf);
        Settings settings;
        settings.write(header_buf);
        client_info.write(header_buf, DBMS_TCP_PROTOCOL_VERSION, /*with_trailing_fields=*/ false);
        writeVarUInt(123, header_buf);
        writeVarUInt(456, header_buf);
        writeStringBinary("", header_buf);
        header_buf.finalize();

        const std::string_view header_data = header_buf.stringView();
        writeVarUInt(DBMS_DISTRIBUTED_SIGNATURE_HEADER, out);
        writeStringBinary(header_data, out);
        writeHeaderChecksum(header_data, out);
    });

    /// `rows` and `bytes` immediately follow the embedded `ClientInfo`; they parse correctly only if the
    /// fields added after the freeze were suppressed from it.
    EXPECT_EQ(header.rows, 123u);
    EXPECT_EQ(header.bytes, 456u);
    EXPECT_TRUE(header.client_info.http_handler_name.empty());
    EXPECT_TRUE(header.client_info.http_request_url.empty());
    EXPECT_TRUE(header.client_info.http_host.empty());
    EXPECT_TRUE(header.client_info.tls_sni.empty());
    /// A batch of a server that did not write this field may come from a secondary query of a client.
    EXPECT_TRUE(header.client_info.is_received_secondary_query);
}

/// The handler name, the request URL, the `Host` header and the TLS SNI still propagate through the queue
/// file - as trailing header fields, which older binaries safely ignore.
TEST(DistributedAsyncInsertHeader, HTTPHandlerFieldsPropagateAsTrailingFields)
{
    const auto header = roundTrip("http_handler_trailing", [](WriteBuffer & out)
    {
        ClientInfo client_info;
        client_info.query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
        client_info.interface = ClientInfo::Interface::HTTP;
        client_info.http_method = ClientInfo::HTTPMethod::POST;
        client_info.initial_address = Poco::Net::SocketAddress("127.0.0.1:9000");

        Block block;
        block.insert({DataTypeUInt64().createColumn(), DB::make_intrusive<DataTypeUInt64>(), "x"});

        WriteBufferFromOwnString header_buf;
        writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, header_buf);
        writeStringBinary("INSERT INTO t VALUES", header_buf);
        Settings settings;
        settings.write(header_buf);
        client_info.write(header_buf, DBMS_TCP_PROTOCOL_VERSION, /*with_trailing_fields=*/ false);
        writeVarUInt(1, header_buf);
        writeVarUInt(8, header_buf);
        writeStringBinary(block.dumpStructure(), header_buf);
        {
            NativeWriter header_stream{header_buf, DBMS_TCP_PROTOCOL_VERSION, std::make_shared<const Block>(block.cloneEmpty())};
            header_stream.write(block.cloneEmpty());
        }
        writeVarUInt(1, header_buf); /// shard_num
        writeStringBinary("test_cluster", header_buf);
        writeStringBinary("default.dist", header_buf);
        writeStringBinary("default.local", header_buf);
        writeStringBinary("", header_buf); /// client_agent
        writeBinary(false, header_buf); /// is_internal
        writeStringBinary("some_handler", header_buf);
        writeStringBinary("/some/url", header_buf);
        writeStringBinary("some.host:8443", header_buf);
        writeStringBinary("some.host", header_buf);
        writeBinary(false, header_buf); /// is_received_secondary_query
        header_buf.finalize();

        const std::string_view header_data = header_buf.stringView();
        writeVarUInt(DBMS_DISTRIBUTED_SIGNATURE_HEADER, out);
        writeStringBinary(header_data, out);
        writeHeaderChecksum(header_data, out);
    });

    EXPECT_EQ(header.client_info.http_handler_name, "some_handler");
    EXPECT_EQ(header.client_info.http_request_url, "/some/url");
    EXPECT_EQ(header.client_info.http_host, "some.host:8443");
    EXPECT_EQ(header.client_info.tls_sni, "some.host");
    EXPECT_FALSE(header.client_info.is_received_secondary_query);
}

/// A non-zero version identifies the real initiator and must be preserved as is.
TEST(DistributedAsyncInsertHeader, KeepsNonZeroVersion)
{
    const auto header = roundTrip("current_non_zero", [](WriteBuffer & out) { writeCurrentLayout(out, "INSERT INTO t VALUES", 23, 3, 1); });

    EXPECT_EQ(header.client_info.client_version_major, 23u);
    EXPECT_EQ(header.client_info.client_version_minor, 3u);
    EXPECT_EQ(header.client_info.client_version_patch, 1u);
    EXPECT_EQ(header.client_info.client_tcp_protocol_version, DBMS_TCP_PROTOCOL_VERSION);
}
