#pragma once

#include <Common/ColumnsHashing/Hash128ManyRows.h>
#include <base/types.h>

#include <vector>


namespace DB
{

/// The tags of rows that an adaptive set hashes as a whole (see
/// `FingerprintEncoding::Kind::TaggedRowHashes`): a tag is a 32-bit cheap hash of the bytes that
/// `ColumnsHashing::hash128` hashes for a row, so equal rows get equal tags. A number adds its value, a
/// string or a `FixedString` its length, its first 16 bytes and, past 16 bytes, its last 16 bytes, and a NULL
/// only its flag. Rows that differ only between these windows share a tag.
///
/// Rows take two windows where long strings take three (see `longStringTag`): every probed row computes its
/// tag, and two windows already let far fewer absent rows share a tag with a key than the filter of tags lets
/// through.
class RowTags
{
public:
    explicit RowTags(const ColumnRawPtrs & key_columns);

    /// Whether the rows can carry tags: the key columns are numbers, `FixedString`, `String`, `Nullable` of
    /// these and tuples of these, whose bytes `hash128` hashes as they are.
    [[nodiscard]] bool canTag() const { return can_tag; }

    /// Sets `tags[i - begin]` to the tag of row `i` for the rows [begin, end). `seed` changes every tag.
    /// Requires `canTag`.
    void build(size_t begin, size_t end, UInt32 * __restrict tags, UInt64 seed) const;

private:
    using Part = ColumnsHashing::Hash128ManyRows::Part;

    /// Mixes the values of `part` for the rows [first_row, first_row + count) into `hashes`.
    static void mixPart(const Part & part, size_t first_row, size_t count, UInt64 * __restrict hashes);

    std::vector<Part> parts;
    bool can_tag = true;
};

}
