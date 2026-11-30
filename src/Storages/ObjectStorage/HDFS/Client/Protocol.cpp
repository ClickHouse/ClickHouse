#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>

#include <Common/Exception.h>

#include <fmt/format.h>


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

void Token::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: identifier = reader.string(); break;
            case 2: password = reader.string(); break;
            case 3: kind = reader.string(); break;
            case 4: service = reader.string(); break;
            default: reader.skip();
        }
    }
}

void Token::serialize(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, identifier);
    writer.writeBytes(2, password);
    writer.writeBytes(3, kind);
    writer.writeBytes(4, service);
}


void ExtendedBlock::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: pool_id = reader.string(); break;
            case 2: block_id = reader.varint(); break;
            case 3: generation_stamp = reader.varint(); break;
            case 4: num_bytes = reader.varint(); break;
            default: reader.skip();
        }
    }
}

void ExtendedBlock::serialize(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, pool_id);
    writer.writeVarint(2, block_id);
    writer.writeVarint(3, generation_stamp);
    writer.writeVarint(4, num_bytes);
}


void DatanodeInfo::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1:
            {
                MessageReader id(reader.bytes());
                while (id.next())
                {
                    switch (id.field())
                    {
                        case 1: ip_address = id.string(); break;
                        case 2: host_name = id.string(); break;
                        case 3: datanode_uuid = id.string(); break;
                        case 4: xfer_port = static_cast<UInt32>(id.varint()); break;
                        case 5: info_port = static_cast<UInt32>(id.varint()); break;
                        case 6: ipc_port = static_cast<UInt32>(id.varint()); break;
                        case 7: info_secure_port = static_cast<UInt32>(id.varint()); break;
                        default: id.skip();
                    }
                }
                break;
            }
            case 8: location = reader.string(); break;
            default: reader.skip();
        }
    }
}

void DatanodeInfo::serializeID(ProtobufWireWriter & writer) const
{
    writer.writeBytes(1, ip_address);
    writer.writeBytes(2, host_name);
    writer.writeBytes(3, datanode_uuid);
    writer.writeVarint(4, xfer_port);
    writer.writeVarint(5, info_port);
    writer.writeVarint(6, ipc_port);
    writer.writeVarint(7, info_secure_port);
}

void DatanodeInfo::serialize(ProtobufWireWriter & writer) const
{
    writeMessage(writer, 1, [&](ProtobufWireWriter & w) { serializeID(w); });
    if (!location.empty())
        writer.writeBytes(8, location);
}

String DatanodeInfo::toString() const
{
    return fmt::format("{}:{} ({})", ip_address, xfer_port, host_name);
}


void LocatedBlock::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: block.parse(reader.bytes()); break;
            case 2: offset = reader.varint(); break;
            case 3: locations.emplace_back().parse(reader.bytes()); break;
            case 4: corrupt = reader.boolean(); break;
            case 5: token.parse(reader.bytes()); break;
            case 8: storage_ids.push_back(reader.string()); break;
            case 9:
            {
                std::string_view indices = reader.bytes();
                block_indices.assign(indices.begin(), indices.end());
                break;
            }
            case 10: block_tokens.emplace_back().parse(reader.bytes()); break;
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

void ErasureCodingPolicy::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: name = reader.string(); break;
            case 2:
            {
                MessageReader schema(reader.bytes());
                while (schema.next())
                {
                    switch (schema.field())
                    {
                        case 1: codec = schema.string(); break;
                        case 2: data_units = static_cast<UInt32>(schema.varint()); break;
                        case 3: parity_units = static_cast<UInt32>(schema.varint()); break;
                        default: schema.skip();
                    }
                }
                break;
            }
            case 3: cell_size = static_cast<UInt32>(reader.varint()); break;
            case 4: id = static_cast<UInt32>(reader.varint()); break;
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
            cell_size = 1024 * 1024;
            return;
        }
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unknown erasure coding policy {} without a schema from HDFS", id);
}


void LocatedBlocks::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: file_length = reader.varint(); break;
            case 2: blocks.emplace_back().parse(reader.bytes()); break;
            case 3: under_construction = reader.boolean(); break;
            case 4: last_block.emplace().parse(reader.bytes()); break;
            case 5: is_last_block_complete = reader.boolean(); break;
            case 6: encrypted = true; reader.skip(); break;
            case 7: ec_policy.emplace().parse(reader.bytes()); break;
            default: reader.skip();
        }
    }
}


void FileStatus::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1:
            {
                UInt64 value = reader.varint();
                if (value < 1 || value > 3)
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown file type {} in a file status from HDFS", value);
                type = static_cast<Type>(value);
                break;
            }
            case 2: path = reader.string(); break;
            case 3: length = reader.varint(); break;
            case 4:
            {
                MessageReader perm(reader.bytes());
                while (perm.next())
                {
                    if (perm.field() == 1)
                        permission = static_cast<UInt32>(perm.varint());
                    else
                        perm.skip();
                }
                break;
            }
            case 5: owner = reader.string(); break;
            case 6: group = reader.string(); break;
            case 7: modification_time = reader.varint(); break;
            case 8: access_time = reader.varint(); break;
            case 10: replication = static_cast<UInt32>(reader.varint()); break;
            case 11: block_size = reader.varint(); break;
            case 13: file_id = reader.varint(); break;
            case 15: encrypted = true; reader.skip(); break;
            case 17: ec_policy.emplace().parse(reader.bytes()); break;
            default: reader.skip();
        }
    }
}


static ChecksumType parseChecksumType(UInt64 value)
{
    if (value > 2)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown checksum type {} in a message from HDFS", value);
    return static_cast<ChecksumType>(value);
}

static DataTransferStatus parseStatus(UInt64 value)
{
    /// Unknown statuses are errors.
    if (value > 12)
        return DataTransferStatus::Error;
    return static_cast<DataTransferStatus>(value);
}

void BlockOpResponse::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: status = parseStatus(reader.varint()); break;
            case 2: first_bad_link = reader.string(); break;
            case 4:
            {
                MessageReader info(reader.bytes());
                while (info.next())
                {
                    switch (info.field())
                    {
                        case 1:
                        {
                            MessageReader checksum(info.bytes());
                            while (checksum.next())
                            {
                                switch (checksum.field())
                                {
                                    case 1: checksum_type = parseChecksumType(checksum.varint()); break;
                                    case 2: bytes_per_checksum = static_cast<UInt32>(checksum.varint()); break;
                                    default: checksum.skip();
                                }
                            }
                            break;
                        }
                        case 2: chunk_offset = info.varint(); break;
                        default: info.skip();
                    }
                }
                break;
            }
            case 5: message = reader.string(); break;
            default: reader.skip();
        }
    }
}


void PacketHeader::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: offset_in_block = static_cast<Int64>(reader.fixed64()); break;
            case 2: seqno = static_cast<Int64>(reader.fixed64()); break;
            case 3: last_packet_in_block = reader.boolean(); break;
            case 4: data_length = static_cast<Int32>(reader.fixed32()); break;
            case 5: sync_block = reader.boolean(); break;
            default: reader.skip();
        }
    }
}

void PacketHeader::serialize(ProtobufWireWriter & writer) const
{
    writer.writeFixed64(1, static_cast<UInt64>(offset_in_block));
    writer.writeFixed64(2, static_cast<UInt64>(seqno));
    writer.writeVarint(3, last_packet_in_block);
    writer.writeFixed32(4, static_cast<UInt32>(data_length));
    if (sync_block)
        writer.writeVarint(5, 1);
}


void PipelineAck::parse(std::string_view data)
{
    MessageReader reader(data);
    while (reader.next())
    {
        switch (reader.field())
        {
            case 1: seqno = reader.signedVarint(); break;
            case 2:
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


void serializeBaseHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w)
    {
        writeMessage(w, 1, [&](ProtobufWireWriter & b) { block.serialize(b); });
        writeMessage(w, 2, [&](ProtobufWireWriter & t) { token.serialize(t); });
    });
}

void serializeClientOperationHeader(ProtobufWireWriter & writer, UInt32 field, const ExtendedBlock & block, const Token & token, const String & client_name)
{
    writeMessage(writer, field, [&](ProtobufWireWriter & w)
    {
        serializeBaseHeader(w, 1, block, token);
        w.writeBytes(2, client_name);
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
