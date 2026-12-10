#pragma once

#include <IO/Archives/IArchiveWriter.h>
#include <Common/PODArray.h>
#include <base/defines.h>
#include <mutex>


namespace DB
{
class WriteBuffer;
class WriteBufferFromFileBase;

/** Implementation of IArchiveWriter for writing zip archives.
  *
  * The archive is written sequentially, without seeks: the checksum and the sizes of a file are written
  * after its data (in a data descriptor) and to the central directory at the end of the archive.
  * The sizes and the offsets are in the Zip64 format, so there are no limits on the sizes and on the number of files.
  * If a password is set, the files are encrypted with AES-256 as WinZip does it (the names of the files are not encrypted).
  */
class ZipArchiveWriter : public IArchiveWriter
{
public:
    /// Constructs an archive that will be written as a file in the local filesystem.
    explicit ZipArchiveWriter(const String & path_to_archive_);

    /// Constructs an archive that will be written by using a specified `archive_write_buffer_`.
    ZipArchiveWriter(const String & path_to_archive_, std::unique_ptr<WriteBuffer> archive_write_buffer_);

    /// Call finalize() before destructing IArchiveWriter.
    ~ZipArchiveWriter() override;

    /// Starts writing a file to the archive. The function returns a write buffer,
    /// any data written to that buffer will be compressed and then put to the archive.
    /// You can keep only one such buffer at a time, a buffer returned by previous call
    /// of the function `writeFile()` should be destroyed before next call of `writeFile()`.
    /// The file gets to the archive when the buffer is finalized. If the buffer is canceled or destroyed
    /// without finalization, the archive will not have the file: what was written of it stays as unused bytes.
    std::unique_ptr<WriteBufferFromFileBase> writeFile(const String & filename) override;

    std::unique_ptr<WriteBufferFromFileBase> writeFile(const String & filename, size_t size) override;


    /// Returns true if there is an active instance of WriteBuffer returned by writeFile().
    /// This function should be used mostly for debugging purposes.
    bool isWritingFile() const override;

    /// Finalizes writing of the archive. This function must be always called at the end of writing.
    /// (Unless an error appeared and the archive is in fact no longer needed.)
    void finalize() override;

    void cancel() noexcept override;

    /// Supported compression methods.
    static constexpr const char kStore[] = "store";
    static constexpr const char kDeflate[] = "deflate";
    static constexpr const char kBzip2[] = "bzip2";
    static constexpr const char kLzma[] = "lzma";
    static constexpr const char kZstd[] = "zstd";
    static constexpr const char kXz[] = "xz";

    /// Some compression levels.
    enum class CompressionLevels : int8_t
    {
        kDefault = kDefaultCompressionLevel,
        kFast = 2,
        kNormal = 6,
        kBest = 9,
    };

    /// Sets compression method and level.
    /// Changing them will affect next file in the archive.
    /// With the level 0 the files are stored without compression, whatever the method is.
    void setCompression(const String & compression_method_, int compression_level_) override;

    /// Sets password. Only contents of the files are encrypted,
    /// names of files are not encrypted.
    /// Changing the password will affect next file in the archive.
    void setPassword(const String & password_) override;

    /// Utility functions.
    static int compressionMethodToInt(const String & compression_method_);
    static String intToCompressionMethod(int compression_method_);
    static void checkCompressionMethodIsEnabled(int compression_method_);
    static void checkEncryptionIsEnabled();

private:
    class WriteBufferFromZipArchive;

    /// What is known about a file when writing of it starts, and goes to the central directory when it ends.
    struct FileHeader
    {
        String name;
        /// From the beginning of the archive.
        UInt64 local_header_offset = 0;
        UInt16 version_needed = 0;
        UInt16 flags = 0;
        UInt16 method = 0;
        bool is_encrypted = false;
    };

    /// The file is added to the central directory after its data is written.
    void finishWritingFile(const FileHeader & header, UInt32 checksum, UInt64 compressed_size, UInt64 uncompressed_size);
    void endWritingFile() noexcept;

    const String path_to_archive;
    /// It is written without the mutex by the buffer of the file that is being written, and there is only one such buffer.
    std::unique_ptr<WriteBuffer> archive_write_buffer;
    /// The archive starts at this position of the buffer.
    UInt64 start_offset = 0;

    mutable std::mutex mutex;
    int compression_method TSA_GUARDED_BY(mutex); /// By default the compression method is "deflate".
    int compression_level TSA_GUARDED_BY(mutex) = kDefaultCompressionLevel;
    String password TSA_GUARDED_BY(mutex);
    /// The records of the central directory for the files that are written.
    PODArray<char> central_directory TSA_GUARDED_BY(mutex);
    UInt64 num_files TSA_GUARDED_BY(mutex) = 0;
    bool is_writing_file TSA_GUARDED_BY(mutex) = false;
    bool finalized TSA_GUARDED_BY(mutex) = false;
};

}
