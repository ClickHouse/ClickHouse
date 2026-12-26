#include <base/pathToString.h>
#include <Common/Exception.h>
#include <Common/TerminalSize.h>
#include <Common/filesystemHelpers.h>
#include <Common/re2.h>

#include <IO/ReadHelpers.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadSettings.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromHTTP.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/copyData.h>
#include <Disks/IO/createReadBufferFromFileBase.h>

#include <Poco/URI.h>

#include <boost/program_options.hpp>
#include <filesystem>
#include <iostream>

namespace fs = std::filesystem;

#define EXTRACT_PATH_PATTERN ".*\\/store/(.*)"


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

/*
 * A tool to collect table data files on local fs as is (into current directory or into path from --output-dir option).
 * If test-mode option is added, files will be put by given url via PUT request.
 */

/// The destination is a URL in test mode, so it must never be given `std::filesystem::path`
/// semantics: joining it as a path mangles the URL on Windows. Both modes therefore keep the
/// destination in plain string space and only the local filesystem operations convert to a path.
static String joinDestinationPath(const String & base, const String & suffix)
{
    if (base.empty())
        return suffix;
    if (suffix.empty())
        return base;
    if (base.ends_with('/'))
        return base + suffix;
    return base + "/" + suffix;
}

/// In test mode the destination is a URL and `Poco::URI` percent-decodes whatever path it is
/// given. Physical file names already carry `%XX` produced by `escapeForFileName` - a hyphen in
/// a quoted column name becomes `%2D` - so the relative path has to be percent-encoded before
/// it becomes part of the URL, otherwise the file would be uploaded under its decoded name.
static String encodeUrlPath(const String & path)
{
    String encoded;
    /// `/` stays a separator; `%` is illegal in a URL and is encoded by `Poco::URI::encode` itself.
    Poco::URI::encode(path, "?#", encoded);
    return encoded;
}

static void processFile(const fs::path & file_path, const String & dst_path, bool test_mode, bool link, WriteBuffer & metadata_buf)
{
    String remote_path;
    RE2::FullMatch(pathToGenericString(file_path), EXTRACT_PATH_PATTERN, &remote_path);
    bool is_directory = fs::is_directory(file_path);

    /// `loadFiles` of the web disk reads the name with `readEscapedString`.
    writeEscapedString(pathToString(file_path.filename()), metadata_buf);
    writeChar('\t', metadata_buf);
    writeBoolText(is_directory, metadata_buf);
    if (!is_directory)
    {
        writeChar('\t', metadata_buf);
        writeIntText(fs::file_size(file_path), metadata_buf);
    }
    writeChar('\n', metadata_buf);

    if (is_directory)
        return;

    auto dst_file_path = joinDestinationPath(dst_path, test_mode ? encodeUrlPath(remote_path) : remote_path);

    if (link)
    {
        fs::create_symlink(file_path, pathFromString(dst_file_path));
    }
    else
    {
        ReadSettings read_settings{};
        read_settings.local_fs_settings.method = LocalFSReadMethod::pread;
        auto src_buf = createReadBufferFromFileBase(pathToGenericString(file_path), read_settings, fs::file_size(file_path));
        std::shared_ptr<WriteBuffer> dst_buf;

        /// test mode for integration tests.
        if (test_mode)
        {
            dst_buf = BuilderWriteBufferFromHTTP(Poco::URI(dst_file_path))
                          .withConnectionGroup(HTTPConnectionGroupType::HTTP)
                          .withMethod(Poco::Net::HTTPRequest::HTTP_PUT)
                          .create();
        }
        else
        {
            /// An output populated before with `--link` holds symlinks to the source files: opening one for writing
            /// would truncate the file it points to before it is read. Replace the symlink instead.
            const auto dst_fs_path = pathFromString(dst_file_path);
            if (FS::isSymlink(dst_fs_path))
                fs::remove(dst_fs_path);
            dst_buf = std::make_shared<WriteBufferFromFile>(dst_file_path);
        }

        copyData(*src_buf, *dst_buf);
        dst_buf->next();
        dst_buf->finalize();
    }
}


/// Uploads the files of a directory and writes its `.index`, then does the same for each subdirectory: the table
/// directory contains the parts, and a part contains the directories of its projections (`p.proj`).
static void processDirectory(const fs::path & directory_path, const String & dst_path, bool test_mode, bool link)
{
    String directory_prefix;
    RE2::FullMatch(pathToGenericString(directory_path), EXTRACT_PATH_PATTERN, &directory_prefix);

    std::shared_ptr<WriteBuffer> directory_meta;
    if (test_mode)
    {
        directory_meta = BuilderWriteBufferFromHTTP(Poco::URI(joinDestinationPath(joinDestinationPath(dst_path, encodeUrlPath(directory_prefix)), ".index")))
                            .withConnectionGroup(HTTPConnectionGroupType::HTTP)
                            .withMethod(Poco::Net::HTTPRequest::HTTP_PUT)
                            .create();
    }
    else
    {
        const auto directory_root = joinDestinationPath(dst_path, directory_prefix);
        fs::create_directories(pathFromString(directory_root));
        directory_meta = std::make_shared<WriteBufferFromFile>(joinDestinationPath(directory_root, ".index"));
    }

    fs::directory_iterator end;
    for (fs::directory_iterator it(directory_path); it != end; ++it)
    {
        processFile(it->path(), dst_path, test_mode, link, *directory_meta);
        if (it->is_directory())
            processDirectory(it->path(), dst_path, test_mode, link);
    }

    directory_meta->next();
    directory_meta->finalize();
}

static void processTableFiles(const fs::path & data_path, String dst_path, bool test_mode, bool link)
{
    std::cerr << "Data path: " << pathToString(data_path) << ", destination path: " << dst_path << std::endl;

    if (test_mode)
        dst_path = joinDestinationPath(dst_path, "store");
    else
    {
        const auto canonical_dst = fs::canonical(pathFromString(dst_path));
        const auto canonical_source = fs::canonical(data_path);

        /// Where `processDirectory` writes the files of `data_path`: the output directory with the part of the path
        /// after `store/` appended, so an output directory outside the source can still lead back into it (e.g. the
        /// parent of `store/table` with `table` appended). Resolved through the filesystem, as far as it exists, so
        /// that symlinks are seen through.
        String directory_prefix;
        RE2::FullMatch(pathToGenericString(data_path), EXTRACT_PATH_PATTERN, &directory_prefix);
        const auto destination_root = fs::weakly_canonical(canonical_dst / pathFromString(directory_prefix));

        /// Whether `path` is `base` or under it.
        auto is_within = [](const fs::path & path, const fs::path & base)
        {
            const auto relative = path.lexically_relative(base);
            return !relative.empty() && *relative.begin() != "..";
        };

        /// An output inside the source is copied into itself without end, as `processDirectory` creates its output
        /// before it lists its input; an output that is the source, or contains it, truncates the files it reads.
        if (is_within(canonical_dst, canonical_source) || is_within(destination_root, canonical_source)
            || is_within(canonical_source, destination_root))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The output {} overlaps the metadata path {}", pathToString(destination_root), pathToString(data_path));
        dst_path = pathToGenericString(canonical_dst);
    }

    processDirectory(data_path, dst_path, test_mode, link);
}
}

int mainEntryClickHouseStaticFilesDiskUploader(int argc, char ** argv);
int mainEntryClickHouseStaticFilesDiskUploader(int argc, char ** argv)
try
{
    using namespace DB;
    namespace po = boost::program_options;

    po::options_description description = createOptionsDescription("Allowed options", getTerminalWidth());
    description.add_options()
        ("help,h", "produce help message")
        ("metadata-path", po::value<std::string>(), "Metadata path (SELECT data_paths FROM system.tables WHERE name = 'table_name' AND database = 'database_name')")
        ("test-mode", "Use test mode, which will put data on given url via PUT")
        ("link", "Create symlinks instead of copying")
        ("url", po::value<std::string>(), "Web server url for test mode")
        ("output-dir", po::value<std::string>(), "Directory to put files in non-test mode");

    po::parsed_options parsed = po::command_line_parser(argc, argv).options(description).run();
    po::variables_map options;
    po::store(parsed, options);
    po::notify(options);

    if (options.empty() || options.contains("help"))
    {
        std::cout << description << std::endl;
        exit(0); // NOLINT(concurrency-mt-unsafe)
    }

    String metadata_path;

    if (options.contains("metadata-path"))
        metadata_path = options["metadata-path"].as<std::string>();
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "No metadata-path option passed");

    fs::path fs_path = fs::weakly_canonical(pathFromString(metadata_path));
    if (!fs::exists(fs_path))
    {
        std::cerr << fmt::format("Data path ({}) does not exist", pathToString(fs_path));
        return 1;
    }

    String root_path;
    auto test_mode = options.contains("test-mode");
    if (test_mode)
    {
        if (options.contains("url"))
            root_path = options["url"].as<std::string>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "No url option passed for test mode");
    }
    else
    {
        if (options.contains("output-dir"))
            root_path = options["output-dir"].as<std::string>();
        else
            root_path = pathToGenericString(fs::current_path());
    }

    processTableFiles(fs_path, root_path, test_mode, options.contains("link"));

    return 0;
}
catch (...)
{
    std::cerr << DB::getCurrentExceptionMessage(false) << '\n';
    return 1;
}
