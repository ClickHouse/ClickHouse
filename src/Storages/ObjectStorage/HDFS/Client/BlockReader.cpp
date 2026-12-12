#include <Storages/ObjectStorage/HDFS/Client/BlockReader.h>
#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/isLocalAddress.h>
#include <Common/logger_useful.h>
#include <base/defines.h>
#include <base/unaligned.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <fcntl.h>
#include <limits>
#include <sys/socket.h>
#include <unistd.h>

#include <boost/algorithm/string/replace.hpp>


/// `BlockReaderFactory`, `BlockReaderRemote`, `BlockReaderLocal` and `BlockReaderLocalLegacy` in Hadoop.
/// The messages are of `datatransfer.proto` and `ClientDatanodeProtocol.proto`.
namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_READ_ALL_DATA;
    extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
    extern const int HDFS_ERROR;
    extern const int INCORRECT_DATA;
    extern const int NETWORK_ERROR;
}

namespace HDFS
{

namespace
{

constexpr auto DATANODE_PROTOCOL = "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol";

/// Closes a descriptor that was only read from, so there is nothing to lose on an error.
void closeDescriptor(int fd)
{
    [[maybe_unused]] const int result = ::close(fd);
    chassert(result == 0 || errno == EINTR);
}

/// `ClientDatanodeProtocol`, authenticated with the block token on a secure cluster. One attempt, the same as in libhdfs3.
/// `use_ip` is for the local datanode: the address that was checked to be local is used, not the host name,
/// which could resolve to another host, which then would return the paths of local files.
std::unique_ptr<RPCClient> createDatanodeRPCClient(const BlockReaderContext & context, const DatanodeInfo & datanode, const Token & token, bool use_ip)
{
    const String & host = context.settings->use_datanode_hostname && !use_ip ? datanode.host_name : datanode.ip_address;
    context.settings->checkDatanodeAddress(host, datanode.ipc_port);
    return std::make_unique<RPCClient>(host, static_cast<UInt16>(datanode.ipc_port), DATANODE_PROTOCOL, context.credentials,
        context.settings, token, /* connect_attempts= */ 1);
}

String describe(const ExtendedBlock & block, const DatanodeInfo & datanode)
{
    return fmt::format("block {}_{} on {}", block.block_id, block.generation_stamp, datanode.toString());
}

/// Reads a block over the network with `OP_READ_BLOCK`. The same as `BlockReaderRemote` in Hadoop.
class RemoteBlockReader : public BlockReader
{
public:
    RemoteBlockReader(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token, UInt64 offset, UInt64 length)
        : connection(datanode, *context.settings,
            context.settings->input_connect_timeout, context.settings->input_read_timeout, context.settings->input_write_timeout)
        , description(describe(block, datanode))
        , position(offset)
        , end(offset + length)
    {
        /// `OpReadBlockProto` of `datatransfer.proto`, the same as `Sender.readBlock` in Hadoop.
        String request;
        ProtobufWireWriter writer(request);
        serializeClientOperationHeader(writer, 1, block, token, context.client_name); /// header
        writer.writeVarint(2, offset); /// offset
        writer.writeVarint(3, length); /// len
        connection.sendRequest(DataTransferOp::ReadBlock, request);

        BlockOpResponse response = connection.receiveResponse();
        checkResponse(response, datanode, fmt::format("read the block {}_{}", block.block_id, block.generation_stamp));

        checksum_type = response.checksum_type;
        bytes_per_checksum = response.bytes_per_checksum;
        /// The datanode sends the checksum information also without checksums, so a response without it is invalid.
        if (bytes_per_checksum == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "No checksum information in the response for {}", description);
        /// The datanode starts from the beginning of the chunk that contains the offset.
        next_packet_offset = response.chunk_offset;
        if (next_packet_offset > offset || (bytes_per_checksum && offset - next_packet_offset >= bytes_per_checksum))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid chunk offset {} for the offset {} of {}", next_packet_offset, offset, description);
    }

    size_t read(char * to, size_t size) override
    {
        if (position == end)
        {
            finish();
            return 0;
        }

        while (packet_pos == packet.data.size())
            nextPacket();

        const size_t bytes = std::min({size, packet.data.size() - packet_pos, static_cast<size_t>(end - position)});
        memcpy(to, packet.data.data() + packet_pos, bytes);
        packet_pos += bytes;
        position += bytes;
        /// The same as in Hadoop: the status is sent as soon as the range is read, the caller may not read further.
        /// The data is already read and verified, so an error here is only logged, as in `BlockReaderRemote.sendReadResult`.
        if (position == end)
        {
            try
            {
                finish();
            }
            catch (...)
            {
                tryLogCurrentException(getLogger("HDFSBlockReader"), fmt::format("Cannot finish reading {}", description), LogsLevel::debug);
            }
        }
        return bytes;
    }

private:
    /// The same as `BlockReaderRemote.readNextPacket` in Hadoop.
    void nextPacket()
    {
        if (packet.header.last_packet_in_block)
            throw Exception(ErrorCodes::HDFS_ERROR, "Unexpected end of {} at the offset {}", description, position);

        packet = readPacket(connection.in());
        packet_pos = 0;
        if (packet.header.offset_in_block != static_cast<Int64>(next_packet_offset))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Packet at the offset {} of {}, expected {}", packet.header.offset_in_block, description, next_packet_offset);
        verifyChecksums(checksum_type, bytes_per_checksum, next_packet_offset, packet.data, packet.checksums, description);
        next_packet_offset += packet.data.size();

        /// Skip the data before the requested offset.
        const UInt64 packet_start = next_packet_offset - packet.data.size();
        if (packet_start < position)
            packet_pos = std::min<size_t>(position - packet_start, packet.data.size());
    }

    /// After the requested range, the datanode sends an empty last packet, and the client confirms
    /// that the data was received and its checksums were verified.
    /// The same as `BlockReaderRemote.readTrailingEmptyPacket` and `BlockReaderRemote.sendReadResult` in Hadoop.
    void finish()
    {
        if (finished)
            return;
        finished = true;

        while (!packet.header.last_packet_in_block)
        {
            packet = readPacket(connection.in());
            packet_pos = packet.data.size();
        }

        /// `ClientReadStatusProto` of `datatransfer.proto`.
        String status;
        ProtobufWireWriter writer(status);
        writer.writeVarint(1, static_cast<UInt64>(checksum_type == ChecksumType::Null ? DataTransferStatus::Success : DataTransferStatus::ChecksumOk)); /// status
        connection.sendMessage(status);
    }

    DataNodeConnection connection;
    const String description;
    ChecksumType checksum_type = ChecksumType::Null;
    UInt32 bytes_per_checksum = 0;

    UInt64 position;
    const UInt64 end;
    UInt64 next_packet_offset = 0;
    Packet packet;
    size_t packet_pos = 0;
    bool finished = false;
};


/// Owns a file descriptor.
class FileDescriptor
{
public:
    explicit FileDescriptor(int fd_ = -1) : fd(fd_) {}
    FileDescriptor(FileDescriptor && other) noexcept : fd(std::exchange(other.fd, -1)) {}
    ~FileDescriptor() { if (fd >= 0) closeDescriptor(fd); }

    [[nodiscard]] int get() const { return fd; }

private:
    int fd;
};

/// Reads a block from the files of the datanode: the data file and the meta file with a header and the checksums.
/// The same as `BlockReaderLocal` in Hadoop.
class LocalBlockReader : public BlockReader
{
public:
    LocalBlockReader(FileDescriptor data_fd_, FileDescriptor meta_fd_, UInt64 offset, UInt64 length, String description_)
        : data_fd(std::move(data_fd_))
        , meta_fd(std::move(meta_fd_))
        , description(std::move(description_))
        , position(offset)
        , end(offset + length)
    {
        /// The header of the meta file: the version (2 bytes), the checksum type (1 byte) and the bytes per checksum (4 bytes).
        /// The same as `BlockMetadataHeader` in Hadoop.
        char header[7];
        if (preadFull(meta_fd.get(), header, sizeof(header), 0) != sizeof(header))
            throw Exception(ErrorCodes::INCORRECT_DATA, "The meta file of {} is shorter than its header", description);
        const UInt16 version = unalignedLoadBigEndian<UInt16>(header);
        if (version != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported version {} of the meta file of {}", version, description);
        const auto type = static_cast<UInt8>(header[2]);
        if (type > 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown checksum type {} in the meta file of {}", static_cast<int>(type), description);
        checksum_type = static_cast<ChecksumType>(type);
        bytes_per_checksum = unalignedLoadBigEndian<UInt32>(header + 3);
        /// A chunk fits into a packet of the data transfer protocol.
        if (bytes_per_checksum == 0 || bytes_per_checksum > MAX_PACKET_SIZE)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bytes per checksum {} in the meta file of {}", bytes_per_checksum, description);
    }

    size_t read(char * to, size_t size) override
    {
        if (position == end)
            return 0;

        if (position < buffer_start || position >= buffer_start + buffer.size())
            fillBuffer();
        if (position < buffer_start || position >= buffer_start + buffer.size())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Cannot read the offset {} of {}: the local files are shorter", position, description);

        const size_t bytes = std::min({size, static_cast<size_t>(buffer_start + buffer.size() - position), static_cast<size_t>(end - position)});
        memcpy(to, buffer.data() + (position - buffer_start), bytes);
        position += bytes;
        return bytes;
    }

private:
    static constexpr size_t BUFFER_SIZE = 1024 * 1024;

    /// Reads and verifies the chunks from the one that contains the position. The checksums cover whole chunks,
    /// so the chunks are read whole, also beyond the end of the range, except the last chunk of the block.
    void fillBuffer()
    {
        const UInt64 chunk = position / bytes_per_checksum;
        const UInt64 start = chunk * bytes_per_checksum;
        const UInt64 chunks = std::max<UInt64>(1, BUFFER_SIZE / bytes_per_checksum);
        /// Without the overflow for a malformed length of the block.
        const UInt64 aligned_end = end % bytes_per_checksum == 0 || end > std::numeric_limits<UInt64>::max() - bytes_per_checksum
            ? end
            : end - end % bytes_per_checksum + bytes_per_checksum;
        const size_t size = std::min<UInt64>(chunks * bytes_per_checksum, aligned_end - start);

        buffer.resize(size);
        const size_t read = preadFull(data_fd.get(), buffer.data(), size, start);
        const size_t needed = std::min<UInt64>(size, end - start);
        if (read < needed)
            throw Exception(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "The data file of {} is shorter than expected: {} bytes at {}, expected {}",
                description, read, start, needed);
        buffer.resize(read);

        if (checksum_type != ChecksumType::Null)
        {
            String checksums((read + bytes_per_checksum - 1) / bytes_per_checksum * 4, '\0');
            if (preadFull(meta_fd.get(), checksums.data(), checksums.size(), 7 + chunk * 4) != checksums.size())
                throw Exception(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "The meta file of {} is shorter than expected", description);
            verifyChecksums(checksum_type, bytes_per_checksum, start, buffer, checksums, description);
        }
        buffer_start = start;
    }

    [[nodiscard]] size_t preadFull(int fd, char * to, size_t size, UInt64 offset) const
    {
        size_t done = 0;
        while (done < size)
        {
            ssize_t res = ::pread(fd, to + done, size - done, static_cast<off_t>(offset + done));
            if (res < 0)
            {
                if (errno == EINTR)
                    continue;
                throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read the local files of {}", description);
            }
            if (res == 0)
                break;
            done += res;
        }
        return done;
    }

    const FileDescriptor data_fd;
    const FileDescriptor meta_fd;
    const String description;
    ChecksumType checksum_type = ChecksumType::Null;
    UInt32 bytes_per_checksum = 0;

    UInt64 position;
    const UInt64 end;
    String buffer;
    UInt64 buffer_start = 0;
};


/// `REQUEST_SHORT_CIRCUIT_FDS`: the datanode sends the open data and meta files of the block over the Unix domain socket.
/// The same as `BlockReaderFactory.requestFileDescriptors` in Hadoop.
std::pair<FileDescriptor, FileDescriptor> requestShortCircuitFds(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    const String path = boost::replace_all_copy(context.settings->domain_socket_path, "_PORT", std::to_string(datanode.xfer_port));
    Poco::Net::StreamSocket socket(Poco::Net::SocketAddress::UNIX_LOCAL);
    connectSocket(socket, Poco::Net::SocketAddress(Poco::Net::SocketAddress::UNIX_LOCAL, path), context.settings->input_connect_timeout);
    socket.setReceiveTimeout(context.settings->input_read_timeout);
    socket.setSendTimeout(context.settings->input_write_timeout);

    /// `OpRequestShortCircuitAccessProto` of `datatransfer.proto`, as `Sender.requestShortCircuitFds` in Hadoop.
    String message;
    ProtobufWireWriter writer(message);
    serializeBaseHeader(writer, 1, block, token); /// header: BaseHeaderProto
    writer.writeVarint(2, 1); /// maxVersion
    const String request = serializeDataTransferRequest(DataTransferOp::RequestShortCircuitFds, message);
    for (size_t sent = 0; sent < request.size();)
        sent += socket.sendBytes(request.data() + sent, static_cast<int>(request.size() - sent));

    /// The response is read without buffering, because the file descriptors come with the byte after it.
    auto read_byte = [&]
    {
        char c = 0;
        if (socket.receiveBytes(&c, 1) != 1)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Unexpected end of the data from the Unix domain socket {}", path);
        return static_cast<UInt8>(c);
    };
    UInt64 size = 0;
    for (size_t shift = 0;; shift += 7)
    {
        if (shift >= 35)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed response from the Unix domain socket {}", path);
        const UInt8 byte = read_byte();
        size |= static_cast<UInt64>(byte & 0x7F) << shift;
        if (!(byte & 0x80))
            break;
    }
    if (size > MAX_MESSAGE_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too large response of size {} from the Unix domain socket {}", size, path);
    String response_data;
    for (size_t i = 0; i < size; ++i)
        response_data.push_back(static_cast<char>(read_byte()));
    BlockOpResponse response;
    response.parse(response_data);
    checkResponse(response, datanode, "request the files of a block for the short-circuit read");

    char byte = 0;
    iovec iov{.iov_base = &byte, .iov_len = 1};
    alignas(cmsghdr) char control[CMSG_SPACE(2 * sizeof(int))] = {};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);

#ifdef MSG_CMSG_CLOEXEC
    /// The descriptors are not inherited by the processes that other threads start in the meantime.
    constexpr int flags = MSG_CMSG_CLOEXEC;
#else
    constexpr int flags = 0;
#endif
    ssize_t res = 0;
    do
        res = ::recvmsg(socket.impl()->sockfd(), &msg, flags);
    while (res < 0 && errno == EINTR);
    if (res < 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot receive the file descriptors from the Unix domain socket {}", path);

    int fds[2] = {-1, -1};
    size_t received = 0;
    /// The datanode sends one control message with the two descriptors.
    if (cmsghdr * cmsg = CMSG_FIRSTHDR(&msg); cmsg && cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SCM_RIGHTS)
    {
        const size_t count = (cmsg->cmsg_len - CMSG_LEN(0)) / sizeof(int);
        for (size_t i = 0; i < count; ++i)
        {
            int fd = -1;
            memcpy(&fd, CMSG_DATA(cmsg) + i * sizeof(int), sizeof(int));
            if (received < 2)
                fds[received] = fd;
            else
                closeDescriptor(fd);
            ++received;
        }
    }
    FileDescriptor data(fds[0]);
    FileDescriptor meta(fds[1]);
    if (received != 2)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Received {} file descriptors from the Unix domain socket {}, expected 2", received, path);
#ifndef MSG_CMSG_CLOEXEC
    ::fcntl(data.get(), F_SETFD, FD_CLOEXEC);
    ::fcntl(meta.get(), F_SETFD, FD_CLOEXEC);
#endif
    return {std::move(data), std::move(meta)};
}

/// `getBlockLocalPathInfo`: the datanode returns the paths of the files of the block.
/// The same as `BlockReaderLocalLegacy` in Hadoop.
std::pair<FileDescriptor, FileDescriptor> openLocalBlockFiles(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    auto rpc = createDatanodeRPCClient(context, datanode, token, /* use_ip= */ true);

    /// `GetBlockLocalPathInfoRequestProto` of `ClientDatanodeProtocol.proto`.
    String request;
    ProtobufWireWriter writer(request);
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { block.serialize(w); }); /// block: ExtendedBlockProto
    writeMessage(writer, 2, [&](ProtobufWireWriter & w) { token.serialize(w); }); /// token: TokenProto

    String data_path;
    String meta_path;
    const String response = rpc->call("getBlockLocalPathInfo", request, true);
    /// `GetBlockLocalPathInfoResponseProto` of `ClientDatanodeProtocol.proto`.
    MessageReader reader(response);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 2: data_path = reader.string(); break; /// localPath
            case 3: meta_path = reader.string(); break; /// localMetaPath
            default: reader.skip();
        }
    }

    FileDescriptor data(::open(data_path.c_str(), O_RDONLY | O_CLOEXEC));
    if (data.get() < 0)
        throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open the local data file {} of a block", data_path);
    FileDescriptor meta(::open(meta_path.c_str(), O_RDONLY | O_CLOEXEC));
    if (meta.get() < 0)
        throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open the local meta file {} of a block", meta_path);
    return {std::move(data), std::move(meta)};
}

bool isLocalDatanode(const DatanodeInfo & datanode)
{
    Poco::Net::IPAddress address;
    if (!Poco::Net::IPAddress::tryParse(datanode.ip_address, address))
        return false;
    return isLocalAddress(address);
}

}


/// The same choice of the reader as in `BlockReaderFactory.build` in Hadoop.
BlockReaderPtr openBlockReader(
    const BlockReaderContext & context,
    const DatanodeInfo & datanode,
    const ExtendedBlock & block,
    const Token & token,
    UInt64 offset,
    UInt64 length,
    bool allow_local)
{
    const auto & settings = *context.settings;
    const bool can_read_locally = !settings.domain_socket_path.empty() || (settings.use_legacy_local_block_reader && !context.credentials.use_kerberos);
    if (allow_local && settings.short_circuit_read && can_read_locally && isLocalDatanode(datanode))
    {
        try
        {
            auto [data_fd, meta_fd] = settings.domain_socket_path.empty()
                ? openLocalBlockFiles(context, datanode, block, token)
                : requestShortCircuitFds(context, datanode, block, token);
            return std::make_unique<LocalBlockReader>(std::move(data_fd), std::move(meta_fd), offset, length, describe(block, datanode));
        }
        catch (...)
        {
            /// The same as in Hadoop: the short-circuit read is an optimization, and the datanode can refuse it.
            LOG_INFO(getLogger("HDFSBlockReader"), "Cannot read {} locally, reading it over the network: {}",
                describe(block, datanode), getCurrentExceptionMessage(false));
        }
    }
    return std::make_unique<RemoteBlockReader>(context, datanode, block, token, offset, length);
}

UInt64 getReplicaVisibleLength(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    auto rpc = createDatanodeRPCClient(context, datanode, token, /* use_ip= */ false);

    /// `GetReplicaVisibleLengthRequestProto` of `ClientDatanodeProtocol.proto`.
    String request;
    ProtobufWireWriter writer(request);
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { block.serialize(w); }); /// block: ExtendedBlockProto
    /// The field is `uint64`, but the datanode sends -1 for a replica that is being recovered.
    /// The field 1 is `length` of `GetReplicaVisibleLengthResponseProto`.
    const auto field = getVarintField(rpc->call("getReplicaVisibleLength", request, true), 1);
    if (!field)
        throw Exception(ErrorCodes::INCORRECT_DATA, "HDFS datanode {} returned no length of the replica of the block {}", datanode.toString(), block.block_id);
    const auto length = static_cast<Int64>(*field);
    if (length < 0)
        throw Exception(ErrorCodes::HDFS_ERROR, "HDFS datanode {} does not know the length of the replica of the block {}, which is being recovered",
            datanode.toString(), block.block_id);
    return static_cast<UInt64>(length);
}

void readFully(BlockReader & reader, char * to, size_t size, const String & description)
{
    size_t done = 0;
    while (done < size)
    {
        const size_t bytes = reader.read(to + done, size - done);
        if (bytes == 0)
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "Unexpected end of {}", description);
        done += bytes;
    }
}

}

}
