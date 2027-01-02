#pragma once

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <Storages/KDB/KDBFiles.h>

#include <array>
#include <optional>


namespace DB::KDB
{

/// The codecs of a compressed file, by the numbers that kdb+ gives them.
enum class CompressionAlgorithm : uint8_t
{
    None = 0,
    /// The compression of the kdb+ IPC protocol.
    QIPC = 1,
    GZip = 2,
    Snappy = 3,
    LZ4 = 4,
    ZSTD = 5,
};

struct CompressionParams
{
    CompressionAlgorithm algorithm = CompressionAlgorithm::None;
    UInt8 level = 0;
    /// The content is compressed in blocks of this size, a power of two from 4 KiB to 1 MiB.
    UInt64 block_size = 1ULL << 17;
};

/// Reads or writes exactly `size` bytes at `offset` of an open file.
void readFileExact(int fd, const String & path, UInt64 offset, char * to, size_t size);
void writeFileExact(int fd, const String & path, UInt64 offset, const char * from, size_t size);

/// The size of an open file. Throws if it is not a regular file.
UInt64 getSizeOfRegularFile(int fd, const String & path);

/// True if the content starts like a compressed file does.
bool hasCompressedFileMagic(std::string_view content);

/// Parses the name of a codec: `none`, `q`, `gzip`, `snappy`, `lz4`, `zstd`.
CompressionAlgorithm parseCompressionAlgorithm(const String & name);

/// Checks the parameters of a new file and sets the default level if it is zero.
void validateCompressionParams(CompressionParams & params);

/// Where a compressed file keeps one block.
struct CompressedBlock
{
    UInt64 offset = 0;
    UInt32 size = 0;
    UInt32 algorithm = 0;
};

/// The description at the end of a compressed file.
struct CompressedFileInfo
{
    Int32 version = 0;
    CompressionParams params;
    UInt64 uncompressed_size = 0;
    VectorWithMemoryTracking<CompressedBlock> blocks;
};

/// Decompresses one block into exactly `uncompressed_size` bytes.
void decompressBlock(UInt32 algorithm, const char * src, size_t src_size, char * out, size_t uncompressed_size, const String & path);

/// Compresses one block into `out`. Returns false if that does not make it smaller: such a block is stored as it is.
bool compressBlock(const CompressionParams & params, const char * src, size_t src_size, PODArray<char> & out);


/** Random access to the content of a file.
  * If the file is compressed (it starts with `kxzipped`), the content is what it decompresses to,
  * and only the blocks that are asked for are decompressed.
  * `files` is where the file is: the local file system or an object storage.
  */
class FileReader
{
public:
    FileReader(const IFiles & files, const String & path_);
    ~FileReader();

    FileReader(const FileReader &) = delete;
    FileReader & operator=(const FileReader &) = delete;

    [[nodiscard]] const String & getPath() const { return path; }
    [[nodiscard]] UInt64 size() const { return content_size; }
    [[nodiscard]] bool isCompressed() const { return compressed.has_value(); }
    [[nodiscard]] const std::optional<CompressedFileInfo> & getCompressedFileInfo() const { return compressed; }

    /// Reads exactly `size` bytes from `offset`. Throws if the content is shorter than that.
    void read(UInt64 offset, char * to, size_t size);

    /// The same, and `to` becomes these bytes. This is how to read what is as large as the file tells: the whole file,
    /// an index, the values of the lists of some rows. A compressed file tells the size of its content itself, and it can tell
    /// much more than its blocks have, so the memory is taken block by block, as the blocks are decompressed:
    /// a file that promises more than it has ends with an exception at its first wrong block, not with the memory of the promise.
    void readTo(PODArray<char> & to, UInt64 offset, size_t size);

    /// Returns `size` bytes from `offset`. The pointer is valid until the next call of a method.
    const char * view(UInt64 offset, size_t size);

    /// Like `view`, but returns as many bytes as there are, up to `max_size`.
    std::string_view viewUpTo(UInt64 offset, size_t max_size);

    /// Asks for the size of a plain file again. The size is of the time when the file was opened, and what is read
    /// from the file later can be of another time, if an `INSERT` appends to the file: see `countRows`.
    /// A compressed file tells the size of its content itself, at its end, which is read when the file is opened.
    /// Nothing changes for an object of a storage: see `IReadableFile::refreshSize`.
    void refreshSize();

private:
    void checkRange(UInt64 offset, size_t size) const;
    void readFromFile(UInt64 offset, char * to, size_t size);
    void loadBlock(size_t index, char * to);
    [[nodiscard]] size_t blockContentSize(size_t index) const;

    String path;
    std::unique_ptr<IReadableFile> file;
    UInt64 file_size = 0;
    UInt64 content_size = 0;
    std::optional<CompressedFileInfo> compressed;

    /// The pages of the content that were used last: pieces of a plain file or blocks of a compressed one.
    /// More than one, because the rows of a mapped list refer to shared objects far from their own ones.
    struct Page
    {
        PODArray<char> data;
        UInt64 offset = 0;
        size_t size = 0;
        UInt64 last_used = 0;
    };

    [[nodiscard]] UInt64 pageSize() const;
    Page & getPage(UInt64 page_offset);

    std::array<Page, 4> pages;
    UInt64 use_counter = 0;

    PODArray<char> compressed_buffer;
    PODArray<char> scratch;
};


/** Appends to the content of a file, plain or compressed, or creates a file.
  * What is appended goes to the file in `finish`. `undo` brings the file back to how it was found,
  * also after `finish`; a file that was created is removed.
  */
class FileWriter
{
public:
    /// Opens a file to append to its content.
    explicit FileWriter(const String & path_);
    /// Creates a file. It must not exist.
    /// With `replace`, the file exists, and its content is replaced as a whole.
    FileWriter(const String & path_, const CompressionParams & params, bool replace = false);
    /// What was neither finished nor undone is undone: whatever owns the writer when an `INSERT` fails,
    /// a file that was created is removed and the bytes that were replaced are brought back.
    ~FileWriter();

    FileWriter(const FileWriter &) = delete;
    FileWriter & operator=(const FileWriter &) = delete;

    [[nodiscard]] const String & getPath() const { return path; }
    /// The size of the content with everything that is appended.
    [[nodiscard]] UInt64 size() const { return content_size; }
    [[nodiscard]] bool isCompressed() const { return compressed.has_value(); }

    void append(const char * data, size_t size);
    void append(const PODArray<char> & data) { append(data.data(), data.size()); }

    /// Replaces bytes of the content that was there. Only for a plain file; reverted by `undo`.
    /// Done at once, and after `removeIndex` by `finish`, when the index and the attribute are removed: the bytes are the ones
    /// of the header, and a header that tells about the new rows while the file has the index after the old ones
    /// would make the bytes of the index be read as these rows.
    void overwrite(UInt64 offset, const char * data, size_t size);

    /// Removes the index that follows the items of a vector with an attribute, and the attribute itself, which is one byte of the header.
    /// Only for a plain file. What is appended goes in place of the index. The file is changed by `finish`, so nothing has to be
    /// reverted if the `INSERT` fails before that; after that it is not reverted by `undo`: the index is not kept.
    void removeIndex(UInt64 new_size, UInt64 attribute_offset);

    void finish();
    void undo();

private:
    void writeToFile(UInt64 offset, const char * data, size_t size) const;
    void truncateFile(UInt64 size) const;

    String path;
    int fd = -1;
    /// The file did not exist.
    bool created = false;
    /// The content is written from scratch: the file did not exist or its content is replaced.
    bool fresh_content = false;
    bool finished = false;
    bool undone = false;

    struct IndexRemoval
    {
        UInt64 new_size = 0;
        UInt64 attribute_offset = 0;
    };
    /// What `removeIndex` asked for and `finish` does.
    std::optional<IndexRemoval> index_removal;
    /// The offset of the attribute whose index is removed already, until the attribute is removed as well.
    std::optional<UInt64> attribute_to_remove;
    void removeAttributeOfRemovedIndex();

    UInt64 original_file_size = 0;
    UInt64 content_size = 0;

    std::optional<CompressedFileInfo> compressed;
    /// From where the file is written: the end of a plain file; in a compressed file,
    /// the last block, if it is not full, or the description after the blocks.
    UInt64 write_offset = 0;
    /// The bytes of the file from `original_tail_offset`, as they were, for `undo`.
    UInt64 original_tail_offset = 0;
    PODArray<char> original_tail;

    struct Overwritten
    {
        UInt64 offset = 0;
        String bytes;
    };
    VectorWithMemoryTracking<Overwritten> overwritten;
    /// What `overwrite` was asked to write after `removeIndex`, for `finish`.
    VectorWithMemoryTracking<Overwritten> deferred_overwrites;

    PODArray<char> pending;
};

}
