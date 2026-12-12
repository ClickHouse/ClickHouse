#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>

#include <Common/Exception.h>

#include <fmt/format.h>


/// The messages of `hdfs.proto` and `datatransfer.proto`, and `TokenProto` of `Security.proto`.
/// In Hadoop, they are converted from and to the Java classes by `PBHelperClient`.
namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}

namespace HDFS
{

void MessageReader::expect(ProtobufWireReader::WireType expected) const
{
    if (wire_type != expected)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Unexpected wire type {} of the field {} in a message from HDFS, expected {}",
            static_cast<int>(wire_type), field_number, static_cast<int>(expected));
}

UInt64 MessageReader::varint()
{
    expect(ProtobufWireReader::VARINT);
    return reader.readVarint();
}

Int64 MessageReader::signedVarint()
{
    expect(ProtobufWireReader::VARINT);
    return reader.readSignedVarint();
}

UInt64 MessageReader::fixed64()
{
    expect(ProtobufWireReader::FIXED64);
    return reader.readFixed64();
}

UInt32 MessageReader::fixed32()
{
    expect(ProtobufWireReader::FIXED32);
    return reader.readFixed32();
}

std::string_view MessageReader::bytes()
{
    expect(ProtobufWireReader::LENGTH_DELIMITED);
    return reader.readBytes();
}

void MessageReader::repeatedVarint(VectorWithMemoryTracking<UInt64> & out)
{
    if (!reader.readRepeatedVarint(wire_type, out))
        expect(ProtobufWireReader::VARINT);
}


std::optional<std::string_view> getField(const String & data, UInt32 field)
{
    std::optional<std::string_view> result;
    MessageReader reader(data);
    while (reader.next())
    {
        if (reader.field() == field)
            result = reader.bytes();
        else
            reader.skip();
    }
    return result;
}

std::optional<UInt64> getVarintField(std::string_view data, UInt32 field)
{
    std::optional<UInt64> result;
    MessageReader reader(data);
    while (reader.next())
    {
        if (reader.field() == field)
            result = reader.varint();
        else
            reader.skip();
    }
    return result;
}

/// `TokenProto` of `Security.proto`.
void Token::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: identifier = reader.string(); break; /// identifier
            case 2: password = reader.string(); break; /// password
            case 3: kind = reader.string(); break; /// kind
            case 4: service = reader.string(); break; /// service
            default: reader.skip();
        }
    }
}

void Token::serialize(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, identifier); /// identifier
    writer.writeBytes(2, password); /// password
    writer.writeBytes(3, kind); /// kind
    writer.writeBytes(4, service); /// service
}


/// `ExtendedBlockProto` of `hdfs.proto`.
void ExtendedBlock::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: pool_id = reader.string(); break; /// poolId
            case 2: block_id = reader.varint(); break; /// blockId
            case 3: generation_stamp = reader.varint(); break; /// generationStamp
            case 4: num_bytes = reader.varint(); break; /// numBytes
            default: reader.skip();
        }
    }
}

void ExtendedBlock::serialize(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, pool_id); /// poolId
    writer.writeVarint(2, block_id); /// blockId
    writer.writeVarint(3, generation_stamp); /// generationStamp
    writer.writeVarint(4, num_bytes); /// numBytes
}


/// `DatanodeInfoProto` of `hdfs.proto`.
void DatanodeInfo::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: /// id: DatanodeIDProto
            {
                MessageReader id(reader.bytes());
                while (id.next())
                {
                    switch (id.field())
                    {
                        case 1: ip_address = id.string(); break; /// ipAddr
                        case 2: host_name = id.string(); break; /// hostName
                        case 3: datanode_uuid = id.string(); break; /// datanodeUuid
                        case 4: xfer_port = static_cast<UInt32>(id.varint()); break; /// xferPort
                        case 5: info_port = static_cast<UInt32>(id.varint()); break; /// infoPort
                        case 6: ipc_port = static_cast<UInt32>(id.varint()); break; /// ipcPort
                        case 7: info_secure_port = static_cast<UInt32>(id.varint()); break; /// infoSecurePort
                        default: id.skip();
                    }
                }
                break;
            }
            case 8: location = reader.string(); break; /// location
            default: reader.skip();
        }
    }
}

/// `DatanodeIDProto` of `hdfs.proto`.
void DatanodeInfo::serializeID(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, ip_address); /// ipAddr
    writer.writeBytes(2, host_name); /// hostName
    writer.writeBytes(3, datanode_uuid); /// datanodeUuid
    writer.writeVarint(4, xfer_port); /// xferPort
    writer.writeVarint(5, info_port); /// infoPort
    writer.writeVarint(6, ipc_port); /// ipcPort
    writer.writeVarint(7, info_secure_port); /// infoSecurePort
}

/// `DatanodeInfoProto` of `hdfs.proto`.
void DatanodeInfo::serialize(ProtobufWireWriter & writer) const
{
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { serializeID(w); }); /// id: DatanodeIDProto
    if (!location.empty())
        writer.writeBytes(8, location); /// location
}

String DatanodeInfo::toString() const
{
    return fmt::format("{}:{} ({})", ip_address, xfer_port, host_name);
}


/// `LocatedBlockProto` of `hdfs.proto`.
void LocatedBlock::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: block.parse(reader.bytes()); break; /// b: ExtendedBlockProto
            case 2: offset = reader.varint(); break; /// offset
            case 3: locations.emplace_back().parse(reader.bytes()); break; /// locs: DatanodeInfoProto
            case 4: corrupt = reader.boolean(); break; /// corrupt
            case 5: token.parse(reader.bytes()); break; /// blockToken: TokenProto
            case 8: storage_ids.push_back(reader.string()); break; /// storageIDs
            case 9: /// blockIndices
            {
                std::string_view indices = reader.bytes();
                block_indices.assign(indices.begin(), indices.end());
                break;
            }
            case 10: block_tokens.emplace_back().parse(reader.bytes()); break; /// blockTokens: TokenProto
            default: reader.skip();
        }
    }
}


namespace
{

/// The namenode sends only the ids of the system policies: `SystemErasureCodingPolicies` in Hadoop.
struct SystemErasureCodingPolicy
{
    UInt32 id;
    const char * name;
    const char * codec;
    UInt32 data_units;
    UInt32 parity_units;
};

constexpr SystemErasureCodingPolicy SYSTEM_EC_POLICIES[] =
{
    {1, "RS-6-3-1024k", "rs", 6, 3},
    {2, "RS-3-2-1024k", "rs", 3, 2},
    {3, "RS-LEGACY-6-3-1024k", "rs-legacy", 6, 3},
    {4, "XOR-2-1-1024k", "xor", 2, 1},
    {5, "RS-10-4-1024k", "rs", 10, 4},
};

}

/// `ErasureCodingPolicyProto` of `hdfs.proto`.
void ErasureCodingPolicy::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: name = reader.string(); break; /// name
            case 2: /// schema: ECSchemaProto
            {
                MessageReader schema(reader.bytes());
                while (schema.next())
                {
                    switch (schema.field())
                    {
                        case 1: codec = schema.string(); break; /// codecName
                        case 2: data_units = static_cast<UInt32>(schema.varint()); break; /// dataUnits
                        case 3: parity_units = static_cast<UInt32>(schema.varint()); break; /// parityUnits
                        default: schema.skip();
                    }
                }
                break;
            }
            case 3: cell_size = static_cast<UInt32>(reader.varint()); break; /// cellSize
            case 4: id = static_cast<UInt32>(reader.varint()); break; /// id
            default: reader.skip();
        }
    }

    /// The id 0 is the replication.
    if (id == 0 || data_units != 0)
        return;
    for (const auto & policy : SYSTEM_EC_POLICIES)
    {
        if (policy.id == id)
        {
            name = policy.name;
            codec = policy.codec;
            data_units = policy.data_units;
            parity_units = policy.parity_units;
            cell_size = 1024 * 1024; /// `SystemErasureCodingPolicies.DEFAULT_CELLSIZE`
            return;
        }
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unknown erasure coding policy {} without a schema from HDFS", id);
}


/// `LocatedBlocksProto` of `hdfs.proto`.
void LocatedBlocks::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: file_length = reader.varint(); break; /// fileLength
            case 2: blocks.emplace_back().parse(reader.bytes()); break; /// blocks: LocatedBlockProto
            case 3: under_construction = reader.boolean(); break; /// underConstruction
            case 4: last_block.emplace().parse(reader.bytes()); break; /// lastBlock: LocatedBlockProto
            case 5: is_last_block_complete = reader.boolean(); break; /// isLastBlockComplete
            case 6: encrypted = true; reader.skip(); break; /// fileEncryptionInfo
            case 7: ec_policy.emplace().parse(reader.bytes()); break; /// ecPolicy: ErasureCodingPolicyProto
            default: reader.skip();
        }
    }
}


/// `HdfsFileStatusProto` of `hdfs.proto`.
void FileStatus::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: /// fileType
            {
                UInt64 value = reader.varint();
                if (value < 1 || value > 3)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown file type {} in a file status from HDFS", value);
                type = static_cast<Type>(value);
                break;
            }
            case 2: path = reader.string(); break; /// path
            case 3: length = reader.varint(); break; /// length
            case 4: /// permission: FsPermissionProto of `acl.proto`
            {
                MessageReader perm(reader.bytes());
                while (perm.next())
                {
                    if (perm.field() == 1) /// perm
                        permission = static_cast<UInt32>(perm.varint());
                    else
                        perm.skip();
                }
                break;
            }
            case 5: owner = reader.string(); break; /// owner
            case 6: group = reader.string(); break; /// group
            case 7: modification_time = reader.varint(); break; /// modification_time
            case 8: access_time = reader.varint(); break; /// access_time
            case 10: replication = static_cast<UInt32>(reader.varint()); break; /// block_replication
            case 11: block_size = reader.varint(); break; /// blocksize
            case 13: file_id = reader.varint(); break; /// fileId
            case 15: encrypted = true; reader.skip(); break; /// fileEncryptionInfo
            case 17: ec_policy.emplace().parse(reader.bytes()); break; /// ecPolicy: ErasureCodingPolicyProto
            default: reader.skip();
        }
    }
}


/// `ChecksumTypeProto` of `hdfs.proto`.
static ChecksumType parseChecksumType(UInt64 value)
{
    if (value > 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown checksum type {} in a message from HDFS", value);
    return static_cast<ChecksumType>(value);
}

/// `Status` of `datatransfer.proto`.
static DataTransferStatus parseStatus(UInt64 value)
{
    /// Unknown statuses are errors.
    if (value > 12)
        return DataTransferStatus::Error;
    return static_cast<DataTransferStatus>(value);
}

/// `BlockOpResponseProto` of `datatransfer.proto`.
void BlockOpResponse::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: status = parseStatus(reader.varint()); break; /// status
            case 2: first_bad_link = reader.string(); break; /// firstBadLink
            case 4: /// readOpChecksumInfo: ReadOpChecksumInfoProto
            {
                MessageReader info(reader.bytes());
                while (info.next())
                {
                    switch (info.field())
                    {
                        case 1: /// checksum: ChecksumProto
                        {
                            MessageReader checksum(info.bytes());
                            while (checksum.next())
                            {
                                switch (checksum.field())
                                {
                                    case 1: checksum_type = parseChecksumType(checksum.varint()); break; /// type
                                    case 2: bytes_per_checksum = static_cast<UInt32>(checksum.varint()); break; /// bytesPerChecksum
                                    default: checksum.skip();
                                }
                            }
                            break;
                        }
                        case 2: chunk_offset = info.varint(); break; /// chunkOffset
                        default: info.skip();
                    }
                }
                break;
            }
            case 5: message = reader.string(); break; /// message
            default: reader.skip();
        }
    }
}


/// `PacketHeaderProto` of `datatransfer.proto`.
void PacketHeader::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: offset_in_block = static_cast<Int64>(reader.fixed64()); break; /// offsetInBlock
            case 2: seqno = static_cast<Int64>(reader.fixed64()); break; /// seqno
            case 3: last_packet_in_block = reader.boolean(); break; /// lastPacketInBlock
            case 4: data_length = static_cast<Int32>(reader.fixed32()); break; /// dataLen
            case 5: sync_block = reader.boolean(); break; /// syncBlock
            default: reader.skip();
        }
    }
}

void PacketHeader::serialize(ProtobufWireWriter & writer) const
{
    writer.writeFixed64(1, static_cast<UInt64>(offset_in_block)); /// offsetInBlock
    writer.writeFixed64(2, static_cast<UInt64>(seqno)); /// seqno
    writer.writeVarint(3, last_packet_in_block); /// lastPacketInBlock
    writer.writeFixed32(4, static_cast<UInt32>(data_length)); /// dataLen
    if (sync_block)
        writer.writeVarint(5, 1); /// syncBlock
}


/// `PipelineAckProto` of `datatransfer.proto`.
void PipelineAck::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: seqno = reader.signedVarint(); break; /// seqno
            case 2: /// reply
            {
                VectorWithMemoryTracking<UInt64> values;
                reader.repeatedVarint(values);
                for (UInt64 value : values)
                    statuses.push_back(parseStatus(value));
                break;
            }
            default: reader.skip();
        }
    }
}


/// `BaseHeaderProto` of `datatransfer.proto`.
void serializeBaseHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w)
    {
        writeMessage(w, 1, [&](ProtobufWireWriter & b) { block.serialize(b); }); /// block: ExtendedBlockProto
        writeMessage(w, 2, [&](ProtobufWireWriter & t) { token.serialize(t); }); /// token: TokenProto
    });
}

/// `ClientOperationHeaderProto` of `datatransfer.proto`.
void serializeClientOperationHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token, const String & client_name)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w)
    {
        serializeBaseHeader(w, 1, block, token); /// baseHeader: BaseHeaderProto
        w.writeBytes(2, client_name); /// clientName
    });
}

String toString(DataTransferStatus status)
{
    switch (status)
    {
        case DataTransferStatus::Success: return "SUCCESS";
        case DataTransferStatus::Error: return "ERROR";
        case DataTransferStatus::ErrorChecksum: return "ERROR_CHECKSUM";
        case DataTransferStatus::ErrorInvalid: return "ERROR_INVALID";
        case DataTransferStatus::ErrorExists: return "ERROR_EXISTS";
        case DataTransferStatus::ErrorAccessToken: return "ERROR_ACCESS_TOKEN";
        case DataTransferStatus::ChecksumOk: return "CHECKSUM_OK";
        case DataTransferStatus::ErrorUnsupported: return "ERROR_UNSUPPORTED";
        case DataTransferStatus::OOBRestart: return "OOB_RESTART";
        case DataTransferStatus::InProgress: return "IN_PROGRESS";
    }
    return fmt::format("status {}", static_cast<int>(status));
}

}

}
