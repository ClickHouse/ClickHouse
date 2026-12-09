#pragma once

#include <IO/Archives/IArchiveReader.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <memory>
#include <mutex>
#include <optional>


namespace DB
{
class ReadBuffer;
class ReadBufferFromFileBase;
class SeekableReadBuffer;

/** Implementation of IArchiveReader for reading zip archives.
  *
  * The central directory is read once when the archive is opened, and the entries are looked up in memory.
  * The data of an entry is read through a chain of buffers: a range of the archive, decryption, decompression.
  * The size and the CRC-32 of an entry are verified before its last bytes are returned, and so is
  * the authentication code of an entry that is encrypted with AES.
  *
  * Supported: the compression methods `store`, `deflate`, `bzip2`, `lzma`, `zstd` and `xz`; the Zip64 extensions;
  * the AES encryption of WinZip and the traditional encryption of PKWARE; archives with data before them
  * (self-extracting archives). Not supported: archives that are split into several volumes,
  * the strong encryption of PKWARE, encrypted central directories.
  */
class ZipArchiveReader : public IArchiveReader
{
public:
    /// Constructs an archive's reader that will read from a file in the local filesystem.
    explicit ZipArchiveReader(const String & path_to_archive_);

    /// Constructs an archive's reader that will read by making a read buffer by using
    /// a specified function.
    ZipArchiveReader(const String & path_to_archive_, const ReadArchiveFunction & archive_read_function_, UInt64 archive_size_);

    ~ZipArchiveReader() override;

    const std::string & getPath() const override;

    /// Returns true if there is a specified file in the archive.
    bool fileExists(const String & filename) override;

    /// Returns the information about a file stored in the archive.
    FileInfo getFileInfo(const String & filename) override;

    /// Starts enumerating files in the archive.
    std::unique_ptr<FileEnumerator> firstFile() override;

    /// Starts reading a file from the archive. The function returns a read buffer,
    /// you can read that buffer to extract uncompressed data from the archive.
    /// Several read buffers can be used at the same time in parallel.
    /// If several files have the same name, the first of them in the central directory is read.
    /// A backslash in a name is the same as a slash.
    std::unique_ptr<ReadBufferFromFileBase> readFile(const String & filename, bool throw_on_not_found) override;
    std::unique_ptr<ReadBufferFromFileBase> readFile(NameFilter filter, bool throw_on_not_found) override;

    /// It's possible to convert a file enumerator to a read buffer and vice versa.
    std::unique_ptr<ReadBufferFromFileBase> readFile(std::unique_ptr<FileEnumerator> enumerator) override;
    std::unique_ptr<FileEnumerator> nextFile(std::unique_ptr<ReadBuffer> read_buffer) override;
    std::unique_ptr<FileEnumerator> currentFile(std::unique_ptr<ReadBuffer> read_buffer) override;

    Strings getAllFiles() override;
    Strings getAllFiles(NameFilter filter) override;

    /// Sets password used to decrypt the contents of the files in the archive.
    void setPassword(const String & password_) override;

private:
    class ReadBufferFromZipArchive;
    class FileEnumeratorImpl;

    /// A record of the central directory, with the Zip64 and the AES extra fields applied.
    struct Entry
    {
        /// The offsets are from the beginning of the archive.
        UInt64 local_header_offset = 0;
        UInt64 compressed_size = 0;
        UInt64 uncompressed_size = 0;
        /// Where the name is in `names`.
        UInt64 name_offset = 0;
        UInt32 crc32 = 0;
        UInt16 name_size = 0;
        UInt16 flags = 0;
        /// The real method of compression, even if the entry is encrypted with AES.
        UInt16 method = 0;
        UInt16 modification_time = 0;
        /// The version of the AES encryption, or zero if the entry is not encrypted with AES.
        UInt8 aes_version = 0;
        UInt8 aes_strength = 0;
    };

    /// A read buffer of the archive. The archive starts at the position `start_offset` of the buffer.
    struct ArchiveStream
    {
        std::unique_ptr<SeekableReadBuffer> buffer;
        UInt64 start_offset = 0;

        /// Reads exactly `size` bytes at `offset` from the beginning of the archive. Returns false if there are less.
        [[nodiscard]] bool readAt(UInt64 offset, char * to, size_t size) const;
    };

    ArchiveStream openArchiveStream();
    ArchiveStream acquireArchiveStream();
    void releaseArchiveStream(ArchiveStream && stream) noexcept;

    void readCentralDirectory();
    void parseCentralDirectory(ReadBuffer & in, UInt64 central_directory_size, UInt64 expected_num_entries, bool is_zip64, UInt64 offset_shift);

    [[nodiscard]] std::string_view getEntryName(size_t index) const;
    [[nodiscard]] FileInfo getEntryInfo(size_t index) const;
    std::optional<size_t> findEntry(std::string_view filename);
    String getPassword() const;

    [[noreturn]] void showError(const String & message) const;
    /// Called while handling an exception from reading the file `filename` of the archive: adds the names
    /// to the exception and rethrows it. The errors of the decoders become `CANNOT_UNPACK_ARCHIVE`.
    [[noreturn]] void rethrowWithFileName(std::string_view filename) const;

    const String path_to_archive;
    const ReadArchiveFunction archive_read_function;
    UInt64 archive_size = 0;

    /// The central directory. It does not change after the constructor.
    VectorWithMemoryTracking<Entry> entries;
    /// The names of all entries, one after another.
    PODArray<char> names;

    mutable std::mutex mutex;
    String password TSA_GUARDED_BY(mutex);
    /// The streams that are not in use at the moment: a stream is taken from here to read a file and returned after that.
    VectorWithMemoryTracking<ArchiveStream> free_streams TSA_GUARDED_BY(mutex);
    /// The indices of the entries ordered by name, to look up a file by its name. It is built when the first file is looked up.
    VectorWithMemoryTracking<UInt64> entries_by_name TSA_GUARDED_BY(mutex);
    bool entries_by_name_built TSA_GUARDED_BY(mutex) = false;
};

}
