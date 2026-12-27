#include <Storages/MergeTree/Distributed/DistributedMergeTreeRemoteIO.h>

#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <IO/ReadBufferFromFileBase.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadPipeline.h>
#include <IO/ReadWriteBufferFromHTTP.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <Interpreters/Context.h>
#include <Server/HTTP/HTMLForm.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Common/NetException.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/NetException.h>
#include <Poco/URI.h>

#include <chrono>
#include <filesystem>


namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int FILE_DOESNT_EXIST;
    extern const int LOGICAL_ERROR;
    extern const int NO_SUCH_DATA_PART;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int UNSUPPORTED_METHOD;
}

namespace
{

/// The files that are not larger are returned along with the list of the files of a part.
constexpr UInt64 MAX_SIZE_OF_FILE_IN_LIST = 65536;

/// For how long a part that another replica has read is kept from being deleted.
constexpr UInt64 USED_PART_TIMEOUT_MS = 300 * 1000;

constexpr UInt64 LIST_FORMAT_VERSION = 1;

UInt64 nowMilliseconds()
{
    return static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch()).count());
}

struct FileOfPart
{
    String path;
    UInt64 size = 0;
};

void collectFilesOfPart(const IDataPartStorage & storage, const String & prefix, VectorWithMemoryTracking<FileOfPart> & files)
{
    for (auto it = storage.iterate(); it->isValid(); it->next())
    {
        const String name = it->name();
        if (it->isFile())
        {
            files.push_back(FileOfPart{.path = prefix + name, .size = storage.getFileSize(name)});
        }
        else
        {
            /// The only directories inside a part are its projections.
            auto projection_storage = storage.getProjection(name);
            collectFilesOfPart(*projection_storage, prefix + name + "/", files);
        }
    }
}

/// The path of a file inside a part comes from another server.
void checkPathInPart(const String & path)
{
    const fs::path fs_path(path);
    bool is_valid = !path.empty() && fs_path.is_relative();
    for (const auto & component : fs_path)
        is_valid &= component != ".." && component != ".";

    if (!is_valid)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid path of a file inside a data part: '{}'", path);
}

Poco::URI makeURI(const DistributedMergeTreeRemoteIOAddress & address, const String & part_name, Poco::URI::QueryParameters parameters)
{
    Poco::URI uri;
    uri.setScheme(address.scheme);
    uri.setHost(address.host);
    uri.setPort(address.port);

    parameters.emplace_back("endpoint", address.endpoint_id);
    parameters.emplace_back("part", part_name);
    /// The handler of the interserver server requires the parameter.
    parameters.emplace_back("compress", "false");
    uri.setQueryParameters(parameters);

    return uri;
}

ReadWriteBufferFromHTTPPtr makeRequest(
    const DistributedMergeTreeRemoteIOAddress & address, const Poco::URI & uri, const Poco::Net::HTTPBasicCredentials & credentials, ReadSettings read_settings)
{
    /// A request is not repeated by the buffer: a part that the replica does not have anymore is not going to appear,
    /// and the caller reads the part from another replica.
    read_settings.http_settings.max_tries = 1;

    return BuilderRWBufferFromHTTP(uri)
        .withConnectionGroup(HTTPConnectionGroupType::HTTP)
        .withBypassProxy(true)
        .withMethod(Poco::Net::HTTPRequest::HTTP_POST)
        .withTimeouts(address.timeouts)
        .withSettings(read_settings)
        .withBufSize(read_settings.remote_fs_settings.buffer_size)
        .withDelayInit(true)
        .create(credentials);
}

void setCredentials(Poco::Net::HTTPBasicCredentials & credentials, const DistributedMergeTreeRemoteIOAddress & address)
{
    if (!address.user.empty())
    {
        credentials.setUsername(address.user);
        credentials.setPassword(address.password);
    }
}

void readRangeOfFileOfRemotePart(
    const DistributedMergeTreeRemoteIOAddress & address, const String & part_name, const String & file,
    size_t offset, size_t size, char * to, const ReadSettings & read_settings)
{
    const auto uri = makeURI(address, part_name, {{"action", "read"}, {"file", file}, {"offset", toString(offset)}, {"length", toString(size)}});
    Poco::Net::HTTPBasicCredentials credentials;
    setCredentials(credentials, address);
    auto in = makeRequest(address, uri, credentials, read_settings);
    in->readStrict(to, size);
}

/// A file of a part of another replica. Every refill of the buffer reads a range of the file by a function:
/// it is a request to the replica, or a copy from the memory if the content of the file is already known.
class ReadBufferFromFileOfRemotePart final : public ReadBufferFromFileBase
{
public:
    using RangeReader = std::function<void(size_t offset, size_t size, char * to)>;

    ReadBufferFromFileOfRemotePart(String file_name_, size_t file_size_, size_t buffer_size, bool use_external_buffer_, RangeReader reader_)
        : ReadBufferFromFileBase(use_external_buffer_ ? 0 : std::min<size_t>(buffer_size, std::max<size_t>(file_size_, 1)), nullptr, 0, file_size_)
        , file_name(std::move(file_name_))
        , size_of_file(file_size_)
        , use_external_buffer(use_external_buffer_)
        , reader(std::move(reader_))
    {
    }

    bool nextImpl() override
    {
        const size_t end = read_until_position ? std::min(*read_until_position, size_of_file) : size_of_file;
        if (offset >= end)
            return false;

        /// Without own memory the caller sets the memory before every refill.
        char * to = internal_buffer.begin();
        const size_t capacity = internal_buffer.size();
        if (!capacity)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "There is no memory to read the file {} of a part of another replica into", file_name);

        const size_t size = std::min(capacity, end - offset);
        reader(offset, size, to);

        working_buffer = Buffer(to, to + size);
        offset += size;
        return true;
    }

    off_t seek(off_t off, int whence) override
    {
        if (whence != SEEK_SET)
            throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed");

        if (off < 0 || static_cast<size_t>(off) > size_of_file)
            throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position {} is out of bounds of the file {} of {} bytes", off, file_name, size_of_file);

        const size_t new_offset = static_cast<size_t>(off);

        /// The position is inside the data that is already read.
        if (!working_buffer.empty() && new_offset + working_buffer.size() >= offset && new_offset <= offset)
        {
            pos = working_buffer.end() - (offset - new_offset);
            return off;
        }

        working_buffer.resize(0);
        pos = working_buffer.begin();
        offset = new_offset;
        return off;
    }

    off_t getPosition() override { return static_cast<off_t>(offset - available()); }
    size_t getFileOffsetOfBufferEnd() const override { return offset; }
    String getFileName() const override { return file_name; }

    void setReadUntilPosition(size_t position) override { read_until_position = position; }
    void setReadUntilEnd() override { read_until_position.reset(); }
    bool supportsRightBoundedReads() const override { return true; }
    bool supportsExternalBufferMode() const override { return use_external_buffer; }

private:
    const String file_name;
    const size_t size_of_file;
    const bool use_external_buffer;
    const RangeReader reader;

    /// The offset in the file of the end of the data in the buffer.
    size_t offset = 0;
    std::optional<size_t> read_until_position;
};

class DirectoryOfRemotePartIterator final : public IDirectoryIterator
{
public:
    DirectoryOfRemotePartIterator(String directory_, std::vector<String> names_)
        : directory(std::move(directory_)), names(std::move(names_))
    {
    }

    void next() override { ++index; }
    [[nodiscard]] bool isValid() const override { return index < names.size(); }
    [[nodiscard]] String path() const override { return (fs::path(directory) / names[index]).string(); }
    [[nodiscard]] String name() const override { return names[index]; }

private:
    const String directory;
    const std::vector<String> names;
    size_t index = 0;
};

/// The names of the files and of the directories that are directly inside the directory of the part.
std::vector<String> getNamesInDirectory(const DistributedMergeTreeRemotePartFiles & files, const String & directory_in_part)
{
    const String prefix = directory_in_part.empty() ? String() : directory_in_part + "/";

    SetWithMemoryTracking<String> names;
    for (const auto & [path, _] : files.files)
    {
        if (!path.starts_with(prefix))
            continue;

        const size_t end = path.find('/', prefix.size());
        names.insert(path.substr(prefix.size(), end == String::npos ? String::npos : end - prefix.size()));
    }

    return {names.begin(), names.end()};
}

}


DistributedMergeTreeRemoteIOService::DistributedMergeTreeRemoteIOService(MergeTreeData & data_)
    : data(data_)
{
}

std::string DistributedMergeTreeRemoteIOService::getEndpointId(const std::string & node_id)
{
    return "DistributedMergeTreeRemoteIO:" + node_id;
}

MergeTreeData::DataPartPtr DistributedMergeTreeRemoteIOService::getPart(const String & part_name)
{
    const UInt64 now_ms = nowMilliseconds();

    {
        std::lock_guard lock(mutex);
        auto it = used_parts.find(part_name);
        if (it != used_parts.end())
        {
            it->second.last_used_ms = now_ms;
            return it->second.part;
        }
    }

    /// An outdated part is read as well: the replica that reads it has decided what to read by the common set of parts
    /// as it was at some moment, and the part could be replaced after that.
    auto part = data.getPartIfExists(part_name, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});
    if (!part)
    {
        /// The replica that reads the part can know about a part that an `INSERT` of this replica is adding right now.
        data.waitForPartBeingAdded(part_name, /*until_in_working_set=*/ true);
        part = data.getPartIfExists(part_name, {MergeTreeDataPartState::Active, MergeTreeDataPartState::Outdated});
    }
    if (!part)
        throw Exception(ErrorCodes::NO_SUCH_DATA_PART, "The replica does not have the part {}", part_name);

    std::lock_guard lock(mutex);
    auto [it, _] = used_parts.emplace(part_name, UsedPart{.part = part, .last_used_ms = now_ms});
    it->second.last_used_ms = now_ms;
    return it->second.part;
}

void DistributedMergeTreeRemoteIOService::releaseUnusedParts()
{
    const UInt64 now_ms = nowMilliseconds();

    /// The parts are destroyed without the mutex.
    VectorWithMemoryTracking<MergeTreeData::DataPartPtr> released_parts;
    {
        std::lock_guard lock(mutex);
        for (auto it = used_parts.begin(); it != used_parts.end();)
        {
            if (it->second.last_used_ms + USED_PART_TIMEOUT_MS < now_ms)
            {
                released_parts.push_back(std::move(it->second.part));
                it = used_parts.erase(it);
            }
            else
                ++it;
        }
    }
}

void DistributedMergeTreeRemoteIOService::processQuery(
    const String & /*principal*/, const HTMLForm & params, ReadBufferPtr /*body*/, WriteBuffer & out, HTTPServerResponse & /*response*/)
{
    const String action = params.get("action");
    const String part_name = params.get("part");

    const auto part = getPart(part_name);
    const auto & storage = part->getDataPartStorage();
    const auto read_settings = data.getContext()->getReadSettings();

    if (action == "list")
    {
        VectorWithMemoryTracking<FileOfPart> files;
        collectFilesOfPart(storage, "", files);

        writeVarUInt(LIST_FORMAT_VERSION, out);
        writeVarUInt(static_cast<UInt64>(part->modification_time), out);
        writeVarUInt(files.size(), out);

        for (const auto & file : files)
        {
            writeStringBinary(file.path, out);
            writeVarUInt(file.size, out);

            const bool with_content = file.size <= MAX_SIZE_OF_FILE_IN_LIST;
            writeBinary(with_content, out);
            if (with_content)
            {
                String content;
                if (file.size)
                {
                    auto in = storage.readFile(file.path, read_settings, file.size);
                    readStringUntilEOF(content, *in);
                }
                writeStringBinary(content, out);
            }
        }
    }
    else if (action == "read")
    {
        const String file = params.get("file");
        const size_t offset = parse<size_t>(params.get("offset"));
        const size_t length = parse<size_t>(params.get("length"));

        checkPathInPart(file);

        auto in = storage.readFile(file, read_settings, length);
        in->seek(offset, SEEK_SET);
        copyData(*in, out, length);
    }
    else
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown action '{}' of the remote IO of a DistributedMergeTree table", action);
    }
}


DistributedMergeTreeRemotePartFiles listFilesOfRemotePart(
    const DistributedMergeTreeRemoteIOAddress & address, const String & part_name, const ReadSettings & read_settings)
{
    const auto uri = makeURI(address, part_name, {{"action", "list"}});
    Poco::Net::HTTPBasicCredentials credentials;
    setCredentials(credentials, address);
    auto in = makeRequest(address, uri, credentials, read_settings);

    UInt64 format_version = 0;
    readVarUInt(format_version, *in);
    if (format_version != LIST_FORMAT_VERSION)
        throw Exception(ErrorCodes::UNKNOWN_FORMAT_VERSION,
            "Unknown format version {} of the list of the files of the part {} of the replica {}", format_version, part_name, address.replica);

    DistributedMergeTreeRemotePartFiles res;

    UInt64 modification_time = 0;
    readVarUInt(modification_time, *in);
    res.modification_time = static_cast<time_t>(modification_time);

    UInt64 num_files = 0;
    readVarUInt(num_files, *in);

    for (UInt64 i = 0; i < num_files; ++i)
    {
        String path;
        readStringBinary(path, *in);
        checkPathInPart(path);

        DistributedMergeTreeRemotePartFiles::File file;
        readVarUInt(file.size, *in);

        bool with_content = false;
        readBinary(with_content, *in);
        if (with_content)
        {
            String content;
            readStringBinary(content, *in);
            file.content = std::make_shared<const String>(std::move(content));
        }

        res.files.emplace(std::move(path), std::move(file));
    }

    assertEOF(*in);
    return res;
}


void DistributedMergeTreeUnreachableReplicas::add(const String & replica)
{
    const UInt64 now_ms = nowMilliseconds();

    std::lock_guard lock(mutex);
    std::erase_if(replicas, [&](const auto & elem) { return elem.second + TIME_MS < now_ms; });
    replicas[replica] = now_ms;
}

void DistributedMergeTreeUnreachableReplicas::remove(const String & replica)
{
    std::lock_guard lock(mutex);
    replicas.erase(replica);
}

NameSet DistributedMergeTreeUnreachableReplicas::get() const
{
    const UInt64 now_ms = nowMilliseconds();

    NameSet res;
    std::lock_guard lock(mutex);
    for (const auto & [replica, failed_ms] : replicas)
        if (failed_ms + TIME_MS >= now_ms)
            res.insert(replica);
    return res;
}

bool DistributedMergeTreeUnreachableReplicas::isCurrentExceptionAboutConnection()
{
    try
    {
        throw;
    }
    catch (const NetException &)
    {
        return true;
    }
    catch (const Poco::Net::NetException &)
    {
        return true;
    }
    catch (const Poco::TimeoutException &)
    {
        return true;
    }
    catch (...)
    {
        return false;
    }
}


DiskDistributedMergeTreeRemotePart::DiskDistributedMergeTreeRemotePart(
    const String & root_path_,
    DistributedMergeTreeRemoteIOAddress address_,
    const String & part_name_,
    DistributedMergeTreeRemotePartFiles files_,
    DistributedMergeTreeUnreachableReplicasPtr unreachable_replicas_)
    : IDisk("remote_replica_" + address_.replica)
    , root_path(root_path_)
    , address(std::move(address_))
    , part_name(part_name_)
    , files(std::move(files_))
    , unreachable_replicas(std::move(unreachable_replicas_))
{
}

std::optional<String> DiskDistributedMergeTreeRemotePart::getPathInPart(const String & path) const
{
    String normalized = fs::path(path).lexically_normal().string();
    while (!normalized.empty() && normalized.back() == '/')
        normalized.pop_back();
    while (!normalized.empty() && normalized.front() == '/')
        normalized.erase(0, 1);

    if (normalized == part_name)
        return String();

    if (normalized.starts_with(part_name + "/"))
        return normalized.substr(part_name.size() + 1);

    return {};
}

void DiskDistributedMergeTreeRemotePart::throwReadOnly() const
{
    throw Exception(ErrorCodes::UNSUPPORTED_METHOD,
        "The part {} is read from the replica {}, it cannot be changed", part_name, address.replica);
}

ReservationPtr DiskDistributedMergeTreeRemotePart::reserve(UInt64)
{
    throwReadOnly();
}

ReservationPtr DiskDistributedMergeTreeRemotePart::reserve(UInt64, const ReservationConstraints &)
{
    throwReadOnly();
}

bool DiskDistributedMergeTreeRemotePart::existsFile(const String & path) const
{
    const auto path_in_part = getPathInPart(path);
    return path_in_part && files.files.contains(*path_in_part);
}

bool DiskDistributedMergeTreeRemotePart::existsDirectory(const String & path) const
{
    const auto path_in_part = getPathInPart(path);
    if (!path_in_part)
        return false;

    return path_in_part->empty() || !getNamesInDirectory(files, *path_in_part).empty();
}

bool DiskDistributedMergeTreeRemotePart::existsFileOrDirectory(const String & path) const
{
    return existsFile(path) || existsDirectory(path);
}

size_t DiskDistributedMergeTreeRemotePart::getFileSize(const String & path) const
{
    const auto path_in_part = getPathInPart(path);
    if (path_in_part)
    {
        auto it = files.files.find(*path_in_part);
        if (it != files.files.end())
            return it->second.size;
    }

    throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "There is no file {} in the part {} of the replica {}", path, part_name, address.replica);
}

void DiskDistributedMergeTreeRemotePart::createDirectory(const String & path)
{
    if (!existsDirectory(path))
        throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::createDirectories(const String & path)
{
    if (!existsDirectory(path))
        throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::moveDirectory(const String &, const String &)
{
    throwReadOnly();
}

DirectoryIteratorPtr DiskDistributedMergeTreeRemotePart::iterateDirectory(const String & path) const
{
    std::vector<String> names;
    listFiles(path, names);
    return std::make_unique<DirectoryOfRemotePartIterator>(path, std::move(names));
}

void DiskDistributedMergeTreeRemotePart::createFile(const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::moveFile(const String &, const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::replaceFile(const String &, const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::listFiles(const String & path, std::vector<String> & file_names) const
{
    file_names.clear();
    if (const auto path_in_part = getPathInPart(path))
        file_names = getNamesInDirectory(files, *path_in_part);
}

void DiskDistributedMergeTreeRemotePart::prepareRead(
    const String & path, const ReadSettings & settings, std::optional<size_t> /*read_hint*/, ReadPipeline & pipeline) const
{
    const auto path_in_part = getPathInPart(path);
    auto it = path_in_part ? files.files.find(*path_in_part) : files.files.end();
    if (it == files.files.end())
        throw Exception(ErrorCodes::FILE_DOESNT_EXIST, "There is no file {} in the part {} of the replica {}", path, part_name, address.replica);

    const size_t file_size = it->second.size;
    const String full_path = (fs::path(root_path) / path).string();

    ReadBufferFromFileOfRemotePart::RangeReader range_reader;
    if (const auto content = it->second.content)
    {
        range_reader = [content](size_t offset, size_t size, char * to)
        {
            if (offset + size > content->size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "A range of a file of a part of another replica is out of the file");
            memcpy(to, content->data() + offset, size);
        };
    }
    else
    {
        range_reader = [address_copy = address, part_name_copy = part_name, file = *path_in_part, settings,
            failed = read_failed, unreachable = unreachable_replicas](size_t offset, size_t size, char * to)
        {
            try
            {
                readRangeOfFileOfRemotePart(address_copy, part_name_copy, file, offset, size, to, settings);
            }
            catch (...)
            {
                /// The replica has stopped or it does not have the part anymore. This read fails,
                /// and the part is opened again for the next ones, from a replica that has it.
                failed->store(true, std::memory_order_relaxed);
                if (DistributedMergeTreeUnreachableReplicas::isCurrentExceptionAboutConnection())
                    unreachable->add(address_copy.replica);
                throw;
            }
        };
    }

    auto creator = [full_path, file_size, reader = std::move(range_reader)](
        const StoredObject &, const ReadSettings & read_settings, bool use_external_buffer, bool /*restrict_seek*/)
        -> std::unique_ptr<ReadBufferFromFileBase>
    {
        return std::make_unique<ReadBufferFromFileOfRemotePart>(
            full_path, file_size, read_settings.remote_fs_settings.buffer_size, use_external_buffer, reader);
    };

    pipeline.setSource(std::move(creator), StoredObjects{StoredObject(full_path, path, file_size)}, settings);
}

std::unique_ptr<WriteBufferFromFileBase> DiskDistributedMergeTreeRemotePart::writeFile(const String &, size_t, WriteMode, const WriteSettings &)
{
    throwReadOnly();
}

Strings DiskDistributedMergeTreeRemotePart::getBlobPath(const String &) const
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::writeFileUsingBlobWritingFunction(const String &, WriteMode, WriteBlobFunction &&)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::removeFile(const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::removeFileIfExists(const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::removeDirectory(const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::removeRecursive(const String &)
{
    throwReadOnly();
}

void DiskDistributedMergeTreeRemotePart::setLastModified(const String &, const Poco::Timestamp &)
{
    throwReadOnly();
}

Poco::Timestamp DiskDistributedMergeTreeRemotePart::getLastModified(const String &) const
{
    return Poco::Timestamp::fromEpochTime(files.modification_time);
}

time_t DiskDistributedMergeTreeRemotePart::getLastChanged(const String &) const
{
    return files.modification_time;
}

void DiskDistributedMergeTreeRemotePart::setReadOnly(const String &)
{
}

void DiskDistributedMergeTreeRemotePart::createHardLink(const String &, const String &)
{
    throwReadOnly();
}

DataSourceDescription DiskDistributedMergeTreeRemotePart::getDataSourceDescription() const
{
    DataSourceDescription description;
    description.type = DataSourceType::ObjectStorage;
    description.object_storage_type = ObjectStorageType::None;
    description.metadata_type = MetadataStorageType::None;
    description.description = "DistributedMergeTreeRemotePart";
    return description;
}

}
