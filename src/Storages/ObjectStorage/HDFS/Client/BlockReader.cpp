#include <Storages/ObjectStorage/HDFS/Client/BlockReader.h>
#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/isLocalAddress.h>
#include <Common/logger_useful.h>
#include <base/defines.h>
#include <base/unaligned.h>

#include <Poco/Net/IPAddress.h>

#include <fcntl.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <boost/algorithm/string/replace.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_OPEN_FILE;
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

String describe(const ExtendedBlock & block, const DatanodeInfo & datanode)
{
    return fmt::format("block {}_{} on {}", block.block_id, block.generation_stamp, datanode.toString());
}

/// Reads a block over the network with `OP_READ_BLOCK`.
class RemoteBlockReader : public BlockReader
{
public:
    RemoteBlockReader(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token, UInt64 offset, UInt64 length)
        : connection(datanode, context.settings->use_datanode_hostname,
            context.settings->input_connect_timeout, context.settings->input_read_timeout, context.settings->input_write_timeout)
        , description(describe(block, datanode))
        , position(offset)
        , end(offset + length)
    {
        String request;
        ProtobufWireWriter writer(request);
        serializeClientOperationHeader(writer, 1, block, token, context.client_name);
        writer.writeVarint(2, offset);
        writer.writeVarint(3, length);
        connection.sendRequest(DataTransferOp::ReadBlock, request);

        BlockOpResponse response = connection.receiveResponse();
        checkResponse(response, datanode, fmt::format("read the block {}_{}", block.block_id, block.generation_stamp));

        checksum_type = response.checksum_type;
        bytes_per_checksum = response.bytes_per_checksum;
        if (checksum_type != ChecksumType::Null && bytes_per_checksum == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bytes per checksum 0 for {}", description);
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
        return bytes;
    }

private:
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

        String status;
        ProtobufWireWriter writer(status);
        writer.writeVarint(1, static_cast<UInt64>(checksum_type == ChecksumType::Null ? DataTransferStatus::Success : DataTransferStatus::ChecksumOk));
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

    int get() const { return fd; }

private:
    int fd;
};

/// Reads a block from the files of the datanode: the data file and the meta file with a header and the checksums.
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
        char header[7];
        preadFull(meta_fd.get(), header, sizeof(header), 0);
        const UInt16 version = unalignedLoadBigEndian<UInt16>(header);
        if (version != 1)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unsupported version {} of the meta file of {}", version, description);
        const auto type = static_cast<UInt8>(header[2]);
        if (type > 2)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown checksum type {} in the meta file of {}", static_cast<int>(type), description);
        checksum_type = static_cast<ChecksumType>(type);
        bytes_per_checksum = unalignedLoadBigEndian<UInt32>(header + 3);
        if (bytes_per_checksum == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid bytes per checksum 0 in the meta file of {}", description);
    }

    size_t read(char * to, size_t size) override
    {
        if (position == end)
            return 0;

        if (position < buffer_start || position >= buffer_start + buffer.size())
            fillBuffer();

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
        const UInt64 aligned_end = (end + bytes_per_checksum - 1) / bytes_per_checksum * bytes_per_checksum;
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

    size_t preadFull(int fd, char * to, size_t size, UInt64 offset) const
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


void setTimeout(int fd, int option, Poco::Timespan timeout)
{
    timeval tv{.tv_sec = static_cast<time_t>(timeout.totalSeconds()), .tv_usec = static_cast<suseconds_t>(timeout.useconds())};
    if (::setsockopt(fd, SOL_SOCKET, option, &tv, sizeof(tv)) != 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot set the timeout of a Unix domain socket");
}

void writeFull(int fd, std::string_view data, const String & path)
{
    while (!data.empty())
    {
        ssize_t res = ::write(fd, data.data(), data.size());
        if (res < 0)
        {
            if (errno == EINTR)
                continue;
            throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot write to the Unix domain socket {}", path);
        }
        data.remove_prefix(res);
    }
}

UInt8 readByte(int fd, const String & path)
{
    while (true)
    {
        char c = 0;
        ssize_t res = ::read(fd, &c, 1);
        if (res == 1)
            return static_cast<UInt8>(c);
        if (res < 0 && errno == EINTR)
            continue;
        if (res == 0)
            throw Exception(ErrorCodes::NETWORK_ERROR, "Unexpected end of the data from the Unix domain socket {}", path);
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot read from the Unix domain socket {}", path);
    }
}

/// `REQUEST_SHORT_CIRCUIT_FDS`: the datanode sends the open data and meta files of the block over the Unix domain socket.
std::pair<FileDescriptor, FileDescriptor> requestShortCircuitFds(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    const String path = boost::replace_all_copy(context.settings->domain_socket_path, "_PORT", std::to_string(datanode.xfer_port));

    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    if (path.size() >= sizeof(address.sun_path))
        throw Exception(ErrorCodes::NETWORK_ERROR, "The path of the Unix domain socket {} is too long", path);
    memcpy(address.sun_path, path.data(), path.size());

    FileDescriptor socket(::socket(AF_UNIX, SOCK_STREAM, 0));
    if (socket.get() < 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot create a Unix domain socket");
    ::fcntl(socket.get(), F_SETFD, FD_CLOEXEC);
    setTimeout(socket.get(), SO_RCVTIMEO, context.settings->input_read_timeout);
    setTimeout(socket.get(), SO_SNDTIMEO, context.settings->input_write_timeout);
    if (::connect(socket.get(), reinterpret_cast<const sockaddr *>(&address), sizeof(address)) != 0)
        throw ErrnoException(ErrorCodes::NETWORK_ERROR, "Cannot connect to the Unix domain socket {}", path);

    String message;
    ProtobufWireWriter writer(message);
    serializeBaseHeader(writer, 1, block, token);
    writer.writeVarint(2, 1); /// maxVersion

    String request;
    request.push_back(static_cast<char>(DATA_TRANSFER_VERSION >> 8));
    request.push_back(static_cast<char>(DATA_TRANSFER_VERSION & 0xFF));
    request.push_back(static_cast<char>(DataTransferOp::RequestShortCircuitFds));
    ProtobufWireWriter::appendRawVarint(request, message.size());
    request += message;
    writeFull(socket.get(), request, path);

    /// The response is read without buffering, because the file descriptors come with the byte after it.
    UInt64 size = 0;
    for (size_t shift = 0;; shift += 7)
    {
        if (shift >= 35)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed response from the Unix domain socket {}", path);
        UInt8 byte = readByte(socket.get(), path);
        size |= static_cast<UInt64>(byte & 0x7F) << shift;
        if (!(byte & 0x80))
            break;
    }
    String response_data;
    for (size_t i = 0; i < size; ++i)
        response_data.push_back(static_cast<char>(readByte(socket.get(), path)));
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

    ssize_t res = 0;
    do
        res = ::recvmsg(socket.get(), &msg, 0);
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
    ::fcntl(data.get(), F_SETFD, FD_CLOEXEC);
    ::fcntl(meta.get(), F_SETFD, FD_CLOEXEC);
    return {std::move(data), std::move(meta)};
}

/// `getBlockLocalPathInfo`: the datanode returns the paths of the files of the block.
std::pair<FileDescriptor, FileDescriptor> openLocalBlockFiles(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    RPCClient rpc(datanode.ip_address, static_cast<UInt16>(datanode.ipc_port), DATANODE_PROTOCOL, context.credentials,
        context.settings, token, /* connect_attempts= */ 1);

    String request;
    ProtobufWireWriter writer(request);
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { block.serialize(w); });
    writeMessage(writer, 2, [&](ProtobufWireWriter & w) { token.serialize(w); });

    String data_path;
    String meta_path;
    const String response = rpc.call("getBlockLocalPathInfo", request, true);
    MessageReader reader(response);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 2: data_path = reader.string(); break;
            case 3: meta_path = reader.string(); break;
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
        catch (const Exception & e)
        {
            /// The same as in Hadoop: the short-circuit read is an optimization, and the datanode can refuse it.
            LOG_INFO(getLogger("HDFSBlockReader"), "Cannot read {} locally, reading it over the network: {}", describe(block, datanode), e.message());
        }
    }
    return std::make_unique<RemoteBlockReader>(context, datanode, block, token, offset, length);
}

UInt64 getReplicaVisibleLength(const BlockReaderContext & context, const DatanodeInfo & datanode, const ExtendedBlock & block, const Token & token)
{
    RPCClient rpc(datanode.ip_address, static_cast<UInt16>(datanode.ipc_port), DATANODE_PROTOCOL, context.credentials,
        context.settings, token, /* connect_attempts= */ 1);

    String request;
    ProtobufWireWriter writer(request);
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { block.serialize(w); });

    UInt64 length = 0;
    const String response = rpc.call("getReplicaVisibleLength", request, true);
    MessageReader reader(response);
    while (reader.next())
    {
        if (reader.field() == 1)
            length = reader.varint();
        else
            reader.skip();
    }
    return length;
}

}

}
