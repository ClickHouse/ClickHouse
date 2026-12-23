#include <Common/Kerberos/Keytab.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>

#include <IO/ReadBufferFromFile.h>

#include <base/clickhouseGetEnv.h>
#include <base/unaligned.h>

#include <algorithm>
#include <climits>

#include <openssl/crypto.h>
#include <sys/stat.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_FSTAT;
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_SIZE_COMPRESSED;
    extern const int UNKNOWN_FORMAT_VERSION;
}

}

namespace DB::Kerberos
{

namespace
{

/// Keytabs are small, the limit only protects against a wrong file.
constexpr size_t MAX_KEYTAB_SIZE = 16 * 1024 * 1024;

/// Bounds checked reader of big-endian integers and byte strings.
class Reader
{
public:
    explicit Reader(std::string_view data_) : data(data_) {}

    size_t remaining() const { return data.size() - position; }

    UInt16 readUInt16()
    {
        require(2);
        UInt16 value = unalignedLoadBigEndian<UInt16>(data.data() + position);
        position += 2;
        return value;
    }

    UInt32 readUInt32()
    {
        require(4);
        UInt32 value = unalignedLoadBigEndian<UInt32>(data.data() + position);
        position += 4;
        return value;
    }

    UInt8 readUInt8()
    {
        require(1);
        return static_cast<UInt8>(data[position++]);
    }

    /// Reads the bytes after checking them against what remains, so nothing is allocated for a lying length.
    String readString(size_t size)
    {
        require(size);
        String result(data.substr(position, size));
        position += size;
        return result;
    }

private:
    void require(size_t size) const
    {
        if (size > remaining())
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: unexpected end of data");
    }

    std::string_view data;
    size_t position = 0;
};

String readFileWithLimit(const String & path)
{
    ReadBufferFromFile in(path);

    struct stat file_stat;
    if (::fstat(in.getFD(), &file_stat) != 0)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSTAT, path, "Cannot stat keytab file {}", path);
    if (!S_ISREG(file_stat.st_mode))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Keytab {} is not a regular file", path);
    if (static_cast<UInt64>(file_stat.st_size) > MAX_KEYTAB_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Keytab file {} is larger than {} bytes", path, MAX_KEYTAB_SIZE);

    String content;
    content.resize(static_cast<size_t>(file_stat.st_size));
    /// A file that shrank since `fstat` gives a clean exception from `readStrict`; one that grew is read only up to its old size.
    try
    {
        in.readStrict(content.data(), content.size());
    }
    catch (...)
    {
        OPENSSL_cleanse(content.data(), content.size());
        throw;
    }
    return content;
}

/// Parses one record, which is limited to `record` bytes.
KeytabEntry parseEntry(std::string_view record)
{
    Reader reader(record);
    KeytabEntry entry;

    UInt16 component_count = reader.readUInt16();
    if (component_count == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: principal without components");

    /// Every component needs at least 3 bytes (length and one byte), so the count cannot exceed the record.
    if (static_cast<size_t>(component_count) * 3 > reader.remaining())
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: too many principal components");

    auto read_data = [&]() -> String
    {
        UInt16 size = reader.readUInt16();
        if (size == 0)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: empty principal name part");
        return reader.readString(size);
    };

    entry.principal.realm = read_data();
    entry.principal.components.reserve(component_count);
    for (UInt16 i = 0; i < component_count; ++i)
        entry.principal.components.push_back(read_data());

    entry.principal.type = static_cast<Int32>(reader.readUInt32());
    entry.timestamp = reader.readUInt32();
    entry.kvno = reader.readUInt8();
    entry.key.type = static_cast<Int16>(reader.readUInt16());

    UInt16 key_size = reader.readUInt16();
    if (key_size == 0)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: empty key");
    entry.key.value = reader.readString(key_size);

    /// The 32-bit key version overrides the 8-bit one if four bytes remain and the value is not zero.
    /// A zero is zero fill of a record that replaced a hole.
    if (reader.remaining() >= 4)
    {
        UInt32 full_kvno = reader.readUInt32();
        if (full_kvno != 0)
            entry.kvno = full_kvno;
    }
    return entry;
}

bool isNameOfFileType(std::string_view type)
{
    return type == "FILE" || type == "WRFILE";
}

bool matchesKeyVersion(const KeytabEntry & entry, UInt32 kvno)
{
    return kvno == 0 || entry.kvno == 0 || entry.kvno == kvno;
}

}

Keytab::~Keytab()
{
    for (auto & entry : entries)
        OPENSSL_cleanse(entry.key.value.data(), entry.key.value.size());
}

Keytab Keytab::loadFromFile(const String & name)
{
    std::string_view path = name;
    size_t colon = path.find(':');
    /// A name starting with a slash is always a path, as in MIT.
    if (colon != std::string_view::npos && !path.starts_with('/'))
    {
        std::string_view type = path.substr(0, colon);
        if (!isNameOfFileType(type))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "Unsupported keytab type '{}' in '{}', only FILE keytabs are supported", type, name);
        path = path.substr(colon + 1);
    }
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty keytab file name in '{}'", name);

    String content = readFileWithLimit(String(path));
    try
    {
        Keytab result = parse(content);
        OPENSSL_cleanse(content.data(), content.size());
        return result;
    }
    catch (Exception & e)
    {
        OPENSSL_cleanse(content.data(), content.size());
        e.addMessage("while reading keytab {}", String(path));
        throw;
    }
}

Keytab Keytab::parse(std::string_view bytes)
{
    if (bytes.size() > MAX_KEYTAB_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_SIZE_COMPRESSED, "Keytab is larger than {} bytes", MAX_KEYTAB_SIZE);

    Reader header(bytes);
    if (bytes.size() < 2 || header.readUInt8() != 5)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not a keytab file: the first byte must be 5");

    UInt8 version = header.readUInt8();
    if (version == 1)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Keytab format version 0x0501 (native byte order, obsolete) is not supported, re-create the keytab in the version 0x0502");
    if (version != 2)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported keytab format version 0x05{:02x}", static_cast<UInt32>(version));

    Keytab result;
    size_t position = 2;
    while (position < bytes.size())
    {
        Reader length_reader(bytes.substr(position));
        Int32 length = static_cast<Int32>(length_reader.readUInt32());
        position += 4;

        /// A zero length is the end of the entries, as in MIT; anything after it is ignored.
        if (length == 0)
            break;

        /// A negative length is a hole of that many bytes.
        if (length == INT_MIN)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: invalid record length");
        size_t record_size = length < 0 ? static_cast<size_t>(-static_cast<Int64>(length)) : static_cast<size_t>(length);
        if (record_size > bytes.size() - position)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Malformed keytab: record of {} bytes exceeds the file", record_size);

        if (length > 0)
            result.entries.push_back(parseEntry(bytes.substr(position, record_size)));
        position += record_size;
    }
    return result;
}

VectorWithMemoryTracking<PrincipalName> Keytab::getPrincipals() const
{
    VectorWithMemoryTracking<PrincipalName> result;
    for (const auto & entry : entries)
    {
        if (std::find(result.begin(), result.end(), entry.principal) == result.end())
            result.push_back(entry.principal);
    }
    return result;
}

VectorWithMemoryTracking<const KeytabEntry *> Keytab::findKeys(const PrincipalName & principal, Int32 enctype, UInt32 kvno) const
{
    VectorWithMemoryTracking<const KeytabEntry *> exact;
    VectorWithMemoryTracking<const KeytabEntry *> truncated;
    for (const auto & entry : entries)
    {
        if (!(entry.principal == principal) || !isSupportedEncryptionType(entry.key.type))
            continue;
        if (enctype != 0 && entry.key.type != enctype)
            continue;
        if (matchesKeyVersion(entry, kvno))
            exact.push_back(&entry);
        else if (entry.kvno < 256 && entry.kvno == (kvno & 0xff))
            truncated.push_back(&entry);
    }

    auto result = exact.empty() ? std::move(truncated) : std::move(exact);
    std::stable_sort(result.begin(), result.end(), [](const KeytabEntry * left, const KeytabEntry * right)
    {
        return left->kvno > right->kvno;
    });
    return result;
}

VectorWithMemoryTracking<const KeytabEntry *> Keytab::findAllKeys(Int32 enctype, UInt32 kvno) const
{
    VectorWithMemoryTracking<const KeytabEntry *> result;
    for (const auto & entry : entries)
    {
        if (isSupportedEncryptionType(entry.key.type) && (enctype == 0 || entry.key.type == enctype) && matchesKeyVersion(entry, kvno))
            result.push_back(&entry);
    }
    std::stable_sort(result.begin(), result.end(), [](const KeytabEntry * left, const KeytabEntry * right)
    {
        return left->kvno > right->kvno;
    });
    return result;
}

VectorWithMemoryTracking<Int32> Keytab::getEncryptionTypes(const PrincipalName & principal) const
{
    VectorWithMemoryTracking<Int32> result;
    for (const auto & entry : entries)
    {
        if (entry.principal == principal && std::find(result.begin(), result.end(), entry.key.type) == result.end())
            result.push_back(entry.key.type);
    }
    return result;
}

bool Keytab::hasSupportedKey(const PrincipalName & principal) const
{
    return std::any_of(entries.begin(), entries.end(), [&](const KeytabEntry & entry)
    {
        return entry.principal == principal && isSupportedEncryptionType(entry.key.type);
    });
}

bool Keytab::hasAnySupportedKey() const
{
    return std::any_of(entries.begin(), entries.end(), [](const KeytabEntry & entry)
    {
        return isSupportedEncryptionType(entry.key.type);
    });
}

String resolveDefaultKeytabName(std::string_view configured_default)
{
    if (const char * from_environment = clickhouseGetEnv("KRB5_KTNAME"); from_environment && *from_environment)
        return from_environment;
    if (!configured_default.empty())
        return String(configured_default);
    return "FILE:/etc/krb5.keytab";
}

}
