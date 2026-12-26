#pragma once

#include <IO/ProtobufWire.h>
#include <base/types.h>

#include <optional>
#include <string>
#include <string_view>
#include <Common/VectorWithMemoryTracking.h>


/// The messages of the HDFS protocols that the client uses: Hadoop IPC, `ClientNamenodeProtocol`,
/// `ClientDatanodeProtocol` and the data transfer protocol. The definitions are in Hadoop:
/// hadoop-common-project/hadoop-common/src/main/proto/{RpcHeader,IpcConnectionContext,ProtobufRpcEngine,Security}.proto
/// hadoop-hdfs-project/hadoop-hdfs-client/src/main/proto/{hdfs,ClientNamenodeProtocol,ClientDatanodeProtocol,datatransfer}.proto
///
/// Only the messages and the fields that are used are represented. The parsers skip the unknown fields,
/// so the client works with both Hadoop 2 and Hadoop 3. The serializers write all `required` fields,
/// because the servers reject messages without them.
///
/// The messages are hand-written protobuf, see `ProtobufWireReader` and `ProtobufWireWriter` in IO/ProtobufWire.h.
/// The field numbers and names come from the .proto files of Hadoop:
/// https://github.com/apache/hadoop/tree/rel/release-3.4.1/hadoop-common-project/hadoop-common/src/main/proto
/// https://github.com/apache/hadoop/tree/rel/release-3.4.1/hadoop-hdfs-project/hadoop-hdfs-client/src/main/proto
/// Everything else (framing, retries, pipeline logic) follows the Java client, whose classes are named next to the code.

namespace DB::HDFS
{

/// Reads the fields of a message one by one:
///     MessageReader reader(data);
///     while (reader.next())
///         switch (reader.field()) { case 1: x = reader.varint(); break; default: reader.skip(); }
/// Throws `INCORRECT_DATA` if a field has an unexpected wire type.
class MessageReader
{
public:
    explicit MessageReader(std::string_view data) : reader(data) {}
    /// The reader points into the data, which must outlive it.
    explicit MessageReader(String && data) = delete;

    bool next() { return reader.nextField(field_number, wire_type); }
    [[nodiscard]] UInt32 field() const { return field_number; }

    UInt64 varint();
    Int64 signedVarint();
    bool boolean() { return varint() != 0; }
    UInt64 fixed64();
    UInt32 fixed32();
    std::string_view bytes();
    String string() { return String(bytes()); }
    /// A repeated varint field, packed or not.
    void repeatedVarint(VectorWithMemoryTracking<UInt64> & out);
    void skip() { reader.skip(wire_type); }

private:
    void expect(ProtobufWireReader::WireType expected) const;

    ProtobufWireReader reader;
    UInt32 field_number = 0;
    ProtobufWireReader::WireType wire_type = ProtobufWireReader::VARINT;
};

/// Returns the last value of a message field, or nothing if there is no such field.
/// The result points into the data, so the data must not be a temporary.
std::optional<std::string_view> getField(const String & data, UInt32 field);
std::optional<std::string_view> getField(String && data, UInt32 field) = delete;
/// Returns the last value of a varint field, or nothing if there is no such field.
std::optional<UInt64> getVarintField(std::string_view data, UInt32 field);

/// Appends a nested message: `writeMessage(writer, 3, [&](ProtobufWireWriter & w) { ... });`
template <typename F>
void writeMessage(ProtobufWireWriter & writer, UInt32 field, F && serialize)
{
    std::string nested;
    ProtobufWireWriter nested_writer(nested);
    serialize(nested_writer);
    writer.writeBytes(field, nested);
}

/// `TokenProto`: a delegation or block access token. In `Security.proto`.
struct Token
{
    String identifier;
    String password;
    String kind;
    String service;

    void parse(std::string_view data);
    void serialize(ProtobufWireWriter & writer) const;
};

/// `ExtendedBlockProto` of `hdfs.proto`.
struct ExtendedBlock
{
    String pool_id;
    UInt64 block_id = 0;
    UInt64 generation_stamp = 0;
    UInt64 num_bytes = 0;

    void parse(std::string_view data);
    void serialize(ProtobufWireWriter & writer) const;
};

/// `DatanodeIDProto` and the part of `DatanodeInfoProto` that is used. In `hdfs.proto`.
struct DatanodeInfo
{
    String ip_address;
    String host_name;
    String datanode_uuid;
    UInt32 xfer_port = 0;
    UInt32 info_port = 0;
    UInt32 ipc_port = 0;
    UInt32 info_secure_port = 0;
    String location;

    void parse(std::string_view data);
    /// Serializes `DatanodeInfoProto`.
    void serialize(ProtobufWireWriter & writer) const;
    /// Serializes `DatanodeIDProto`.
    void serializeID(ProtobufWireWriter & writer) const;

    bool operator==(const DatanodeInfo & other) const { return datanode_uuid == other.datanode_uuid && ip_address == other.ip_address && xfer_port == other.xfer_port; }
    [[nodiscard]] String toString() const;
};

/// `LocatedBlockProto`. For erasure-coded files it describes a block group, with the index of
/// the internal block on each location in `block_indices` and a token for each location in `block_tokens`.
/// The message is in `hdfs.proto`.
struct LocatedBlock
{
    ExtendedBlock block;
    UInt64 offset = 0;
    VectorWithMemoryTracking<DatanodeInfo> locations;
    bool corrupt = false;
    Token token;
    VectorWithMemoryTracking<String> storage_ids;
    VectorWithMemoryTracking<UInt8> block_indices;
    VectorWithMemoryTracking<Token> block_tokens;

    void parse(std::string_view data);
};

/// `ErasureCodingPolicyProto`. The id 0 is the replication, the ids of the system policies are filled with their schemas.
/// The message is in `hdfs.proto`.
struct ErasureCodingPolicy
{
    UInt32 id = 0;
    String name;
    String codec;
    UInt32 data_units = 0;
    UInt32 parity_units = 0;
    UInt32 cell_size = 0;

    [[nodiscard]] bool isErasureCoded() const { return id != 0; }

    void parse(std::string_view data);
};

/// `LocatedBlocksProto` of `hdfs.proto`.
struct LocatedBlocks
{
    UInt64 file_length = 0;
    VectorWithMemoryTracking<LocatedBlock> blocks;
    bool under_construction = false;
    std::optional<LocatedBlock> last_block;
    bool is_last_block_complete = false;
    std::optional<ErasureCodingPolicy> ec_policy;
    /// The file is in an encryption zone (`fileEncryptionInfo`), which is not supported.
    bool encrypted = false;

    void parse(std::string_view data);
};

/// `HdfsFileStatusProto` of `hdfs.proto`.
struct FileStatus
{
    /// `HdfsFileStatusProto.FileType`
    enum class Type : UInt8
    {
        Directory = 1,
        File = 2,
        Symlink = 3,
    };

    Type type = Type::File;
    /// The name of the file relative to the listed directory, or empty for `getFileInfo`.
    String path;
    UInt64 length = 0;
    UInt32 permission = 0;
    String owner;
    String group;
    /// Milliseconds since the epoch.
    UInt64 modification_time = 0;
    UInt64 access_time = 0;
    UInt32 replication = 0;
    UInt64 block_size = 0;
    UInt64 file_id = 0;
    std::optional<ErasureCodingPolicy> ec_policy;
    /// The file is in an encryption zone (`fileEncryptionInfo`), which is not supported.
    bool encrypted = false;

    [[nodiscard]] bool isDirectory() const { return type == Type::Directory; }

    void parse(std::string_view data);
};

/// `ChecksumTypeProto` of `hdfs.proto`.
enum class ChecksumType : UInt8
{
    Null = 0,
    CRC32 = 1,
    CRC32C = 2,
};

/// `Status` of the data transfer protocol. In `datatransfer.proto`.
enum class DataTransferStatus : UInt8
{
    Success = 0,
    Error = 1,
    ErrorChecksum = 2,
    ErrorInvalid = 3,
    ErrorExists = 4,
    ErrorAccessToken = 5,
    ChecksumOk = 6,
    ErrorUnsupported = 7,
    OOBRestart = 8,
    InProgress = 12,
};

/// `BlockOpResponseProto` of `datatransfer.proto`.
struct BlockOpResponse
{
    DataTransferStatus status = DataTransferStatus::Error;
    String first_bad_link;
    String message;
    /// From `readOpChecksumInfo`.
    ChecksumType checksum_type = ChecksumType::Null;
    UInt32 bytes_per_checksum = 0;
    UInt64 chunk_offset = 0;

    void parse(std::string_view data);
};

/// `PacketHeaderProto` of `datatransfer.proto`.
struct PacketHeader
{
    Int64 offset_in_block = 0;
    Int64 seqno = 0;
    bool last_packet_in_block = false;
    Int32 data_length = 0;
    bool sync_block = false;

    void parse(std::string_view data);
    void serialize(ProtobufWireWriter & writer) const;
};

/// `PipelineAckProto` of `datatransfer.proto`.
struct PipelineAck
{
    Int64 seqno = 0;
    VectorWithMemoryTracking<DataTransferStatus> statuses;

    void parse(std::string_view data);
};

/// The opcodes of the data transfer protocol. The same as `Op` in Hadoop.
enum class DataTransferOp : UInt8
{
    WriteBlock = 80,
    ReadBlock = 81,
    TransferBlock = 86,
    RequestShortCircuitFds = 87,
};

/// The version of the data transfer protocol, which is the first field of every request to a datanode.
/// The same as `DataTransferProtocol.DATA_TRANSFER_VERSION` in Hadoop.
constexpr UInt16 DATA_TRANSFER_VERSION = 28;

/// `OpWriteBlockProto.BlockConstructionStage` of `datatransfer.proto`.
enum class BlockConstructionStage : UInt8
{
    PipelineSetupAppend = 0,
    PipelineSetupAppendRecovery = 1,
    DataStreaming = 2,
    PipelineSetupStreamingRecovery = 3,
    PipelineClose = 4,
    PipelineCloseRecovery = 5,
    PipelineSetupCreate = 6,
    TransferRbw = 7,
    TransferFinalized = 8,
};

/// Serializes `BaseHeaderProto` with the block and its token. In `datatransfer.proto`.
void serializeBaseHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token);

/// Serializes `ClientOperationHeaderProto`. In `datatransfer.proto`.
void serializeClientOperationHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token, const String & client_name);

String toString(DataTransferStatus status);

}
