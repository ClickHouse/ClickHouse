#include <Backups/BackupStreamFormat.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <array>


namespace DB
{

namespace ErrorCodes
{
    extern const int BACKUP_DAMAGED;
    extern const int BACKUP_VERSION_NOT_SUPPORTED;
}

namespace BackupStreamFormat
{

static_assert(MAGIC.size() == 16);
static_assert(END_MARKER.size() == 16);

void writeHeader(const Header & header, WriteBuffer & out)
{
    out.write(MAGIC.data(), MAGIC.size());
    writeVarUInt(VERSION, out);
    writeUUIDBinary(header.backup_uuid, out);
    writeVarUInt(static_cast<UInt64>(header.timestamp), out);
    writeVarUInt(header.files.size(), out);

    for (const auto & file : header.files)
    {
        writeStringBinary(file.name, out);
        writeVarUInt(file.size, out);
        writeBinaryLittleEndian(file.checksum, out);
        writeBinary(static_cast<UInt8>(file.encrypted_by_disk ? ENCRYPTED_BY_DISK : 0), out);
    }
}

Header readHeader(ReadBuffer & in, const String & backup_name_for_logging)
{
    std::array<char, MAGIC.size()> magic{};
    const size_t magic_size = in.read(magic.data(), magic.size());
    if (std::string_view(magic.data(), magic_size) != MAGIC)
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED, "Backup {}: The stream does not start with the signature of a backup", backup_name_for_logging);

    UInt64 version = 0;
    readVarUInt(version, in);
    if (version == 0 || version > VERSION)
        throw Exception(
            ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED,
            "Backup {}: The stream has the version {} of the format, and this server reads the versions up to {}",
            backup_name_for_logging,
            version,
            VERSION);

    Header header;
    readUUIDBinary(header.backup_uuid, in);

    UInt64 timestamp = 0;
    readVarUInt(timestamp, in);
    header.timestamp = static_cast<time_t>(timestamp);

    UInt64 num_files = 0;
    readVarUInt(num_files, in);

    /// The number comes from another server, so nothing is allocated for it in advance.
    for (UInt64 i = 0; i != num_files; ++i)
    {
        File file;
        readStringBinary(file.name, in, MAX_FILE_NAME_SIZE);
        readVarUInt(file.size, in);
        readBinaryLittleEndian(file.checksum, in);

        UInt8 flags = 0;
        readBinary(flags, in);
        if (flags & ~ALL_FLAGS)
            throw Exception(
                ErrorCodes::BACKUP_VERSION_NOT_SUPPORTED,
                "Backup {}: The file {} has unknown flags {} in the stream",
                backup_name_for_logging,
                std::string_view(file.name),
                static_cast<UInt32>(flags));
        file.encrypted_by_disk = flags & ENCRYPTED_BY_DISK;

        header.files.push_back(std::move(file));
    }

    return header;
}

void writeEndMarker(WriteBuffer & out)
{
    out.write(END_MARKER.data(), END_MARKER.size());
}

void readEndMarker(ReadBuffer & in, const String & backup_name_for_logging)
{
    std::array<char, END_MARKER.size()> marker{};
    const size_t marker_size = in.read(marker.data(), marker.size());
    if (std::string_view(marker.data(), marker_size) != END_MARKER)
        throw Exception(
            ErrorCodes::BACKUP_DAMAGED,
            "Backup {}: The stream does not end where the list of its files tells: it was cut or damaged",
            backup_name_for_logging);
}

}

}
