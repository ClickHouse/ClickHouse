#pragma once

#include <base/types.h>
#include <Common/TransactionID.h>
#include <Columns/IColumn.h>

#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <variant>
#include <vector>

namespace roaring
{
class Roaring;
class Roaring64Map;
}

namespace DB
{

class ReadBuffer;
class WriteBuffer;

using BitmapVersion = CSN;

class DeleteBitmap;
using DeleteBitmapPtr = std::shared_ptr<DeleteBitmap>;
using ConstDeleteBitmapPtr = std::shared_ptr<const DeleteBitmap>;

struct DeleteRowsWithPart
{
    String part_name;
    DeleteBitmapPtr rows;
};

using DeleteRowsByPart = std::vector<DeleteRowsWithPart>;
using DeleteRowsByPartition = std::map<String, DeleteRowsByPart>;

constexpr CSN INVALID_CSN = Tx::UnknownCSN;
constexpr CSN UNBOUNDED_CSN = Tx::MaxCommittedCSN;

/** Per-part delete bitmap — row positions (within a part, 0-based) that are
  * logically deleted.
  *
  * The bitmap picks its underlying roaring representation dynamically: a
  * narrow `roaring::Roaring` while every set value fits in `UInt32`, then
  * auto-upgrades to `roaring::Roaring64Map` on the first value above. The
  * choice is internal — the public API is uniformly `UInt64`.
  *
  * Persistence: one file per bitmap version, named for the part it kills and
  * kept in the part that wrote it (see the naming block below). Format (all little-endian on the wire):
  *   magic(4) "RBM1" | version(4) | body_size(4) | body[body_size] | crc32(4)
  * `version` (`VERSION_R32` / `VERSION_R64`) selects which roaring layout
  * the body uses. CRC covers the LE-encoded magic + version + body_size +
  * body bytes — its bytes-on-disk, so the check is host-independent.
  *
  * Endian portability: header fields and `VERSION_R32` bodies are LE-explicit
  * and fully portable, like other MergeTree sidecars. `VERSION_R64` bodies are
  * not — croaring's `Roaring64Map::write` emits `map_size` and the per-bucket
  * high-32 keys host-native, so a cross-endian read fails loudly at `readSafe`
  * instead of mis-decoding.
  *
  * TODO(unique-key): move the R64 path to the C-API
  * `roaring64_bitmap_portable_serialize` and drop that limitation.
  */
class DeleteBitmap
{
public:
    DeleteBitmap();
    ~DeleteBitmap();

    DeleteBitmap(const DeleteBitmap &) = delete;
    DeleteBitmap & operator=(const DeleteBitmap &) = delete;
    DeleteBitmap(DeleteBitmap &&) noexcept;
    DeleteBitmap & operator=(DeleteBitmap &&) noexcept;

    /// True if `row` is set.
    [[nodiscard]] bool contains(UInt64 row) const;

    /// Zero `filter[row - begin]` for every set row in [`begin`, `begin` + `n`); returns how many rows that is.
    size_t clearInFilter(UInt64 begin, size_t n, UInt8 * filter) const;

    /// Set `row`.
    void add(UInt64 row);
    /// Set every entry of `rows`. Empty input is a no-op.
    void addMany(const std::vector<UInt64> & rows);
    /// In-place union: `*this |= other`.
    void merge(const DeleteBitmap & other);
    /// In-place difference: `*this -= other`
    void subtract(const DeleteBitmap & other);

    /// Number of set bits.
    [[nodiscard]] size_t cardinality() const;
    /// True if no bits are set.
    [[nodiscard]] bool empty() const;

    /// Rows per roaring container: the low 16 bits of a row. CRoaring keeps this internal.
    static constexpr UInt64 CONTAINER_ROWS = 1 << 16;

    /// |bitmap ∩ [begin, end)|. In 32-bit mode reads only the containers the range covers, not the ones before it.
    [[nodiscard]] size_t rangeCardinality(UInt64 begin, UInt64 end) const;

    /// All set row indices in ascending order. O(cardinality).
    [[nodiscard]] std::vector<UInt64> toVector() const;
    /// Call `visit` on every set row in ascending order, without materializing them.
    void forEach(const std::function<void(UInt64)> & visit) const;
    [[nodiscard]] IColumn::Permutation toPermutation() const;

    /// Portable-serialized size + a small entry overhead. Stable proxy for
    /// the on-disk `.rbm` cost; empty bitmap returns a small non-zero constant
    /// so cache weighting works.
    [[nodiscard]] size_t memoryUsage() const;

    /// Serialize to the on-disk format.
    void serialize(WriteBuffer & out) const;
    /// Deserialize; validates magic / version / declared body size / crc and
    /// throws on mismatch. Returned bitmap is independent of `in`.
    static std::unique_ptr<DeleteBitmap> deserialize(ReadBuffer & in);

    /// A bitmap file always sits in the part that WROTE it and is named for the part it kills:
    ///   staged   `<writer>/delete_bitmap_for_{target_part_name}.rbm`
    ///   carried  `<writer>/delete_bitmap_{csn}_for_{target_part_name}.rbm`
    ///
    /// A writer cannot name its own csn -- that arrives after the commit point -- so a staged
    /// bitmap takes its writer's `creation_csn`. A carried one was copied in from another part by
    /// a merge, so its version has to survive the copy, and the name is where it is kept.
    /// The csn leads the target because a part name ends in a number: with a trailing csn,
    /// `delete_bitmap_for_all_1_5_1_19.rbm` reads as either target `all_1_5_1` at 19 or target
    /// `all_1_5_1_19`.
    static std::string fileNameForStagedTarget(std::string_view target_part_name);
    static std::string fileNameForCarriedTarget(BitmapVersion csn, std::string_view target_part_name);

    /// True if `file_name` matches the canonical `delete_bitmap_for_{target}.rbm` form.
    static bool isStagedBitmapFile(std::string_view file_name);
    /// True if `file_name` matches the canonical `delete_bitmap_{csn}_for_{target}.rbm` form.
    static bool isCarriedBitmapFile(std::string_view file_name);

    /// Extract the target part name from `delete_bitmap_for_{target}.rbm`. Caller must have
    /// screened the name via `isStagedBitmapFile`; throws if `file_name` does not match.
    static std::string parseStagedTargetFromFileName(std::string_view file_name);

    struct CarriedName
    {
        BitmapVersion csn = 0;
        std::string target_part_name;
    };
    /// Split `delete_bitmap_{csn}_for_{target}.rbm`; same contract as the two above.
    static CarriedName parseCarriedFromFileName(std::string_view file_name);

    /// File-format constants. Exposed so tests can corrupt bytes deterministically.
    static constexpr UInt32 MAGIC = 0x314D4252; /// "RBM1" little-endian
    static constexpr UInt32 VERSION_R32 = 1;
    static constexpr UInt32 VERSION_R64 = 2;
    /// Fixed 12-byte header (magic | version | body_size); trailing 4-byte CRC.
    static constexpr size_t HEADER_SIZE = sizeof(UInt32) * 3;
    static constexpr size_t CRC_SIZE = sizeof(UInt32);

private:
    using R32Ptr = std::unique_ptr<roaring::Roaring>;
    using R64Ptr = std::unique_ptr<roaring::Roaring64Map>;
    /// `std::variant` makes the "exactly one representation active" invariant
    /// type-system enforced. `unique_ptr` keeps the roaring headers out of
    /// this file.
    std::variant<R32Ptr, R64Ptr> bitmap;

    [[nodiscard]] bool is64Bit() const;
    void upgradeTo64();
};

/// Counts a `DeleteBitmap`'s set rows before a given row below `rows_count`, from per-container counts taken once.
/// Borrows the bitmap.
class DeleteBitmapPrefixCounts
{
public:
    DeleteBitmapPrefixCounts(const DeleteBitmap & bitmap_, UInt64 rows_count);

    /// |bitmap ∩ [0, `row`)|, for `row` < `rows_count`.
    [[nodiscard]] UInt64 countBefore(UInt64 row) const;

private:
    const DeleteBitmap & bitmap;
    /// Set rows before each container, so a lookup reads only the container holding `row`; empty for an empty bitmap.
    std::vector<UInt64> before_container;
};

/// Result of a tolerant, non-throwing `.rbm` parse for inspection tooling
/// (`clickhouse-disk read-bitmap`): a malformed magic / version / CRC / body is
/// reported via the flags below rather than thrown. A failed stage leaves later
/// fields at their defaults with the matching `*_ok` / `decoded` flag clear.
struct DeleteBitmapInspection
{
    bool header_read = false; /// the 12-byte header was fully read
    bool magic_ok = false;
    UInt32 version = 0;
    UInt32 body_size = 0;
    bool body_read = false; /// the declared body bytes were fully present
    UInt32 crc_stored = 0;
    UInt32 crc_computed = 0;
    bool crc_ok = false;
    bool decoded = false; /// roaring readSafe succeeded
    std::string decode_error; /// when !decoded because readSafe threw, its message (else empty)
    UInt64 cardinality = 0; /// number of deleted rows
    bool has_minmax = false;
    UInt64 min_row = 0;
    UInt64 max_row = 0;
    std::vector<UInt64> sample; /// all set bits (ascending) when collect_values; else empty
};

/// Tolerantly parse a `.rbm` stream for inspection — never throws; returns what
/// parsed with the rest of the flags clear. `header_read == false` means too short
/// for even the 12-byte header. `collect_values` fills `sample` with every set bit.
DeleteBitmapInspection inspectDeleteBitmap(ReadBuffer & in, bool collect_values);

}
