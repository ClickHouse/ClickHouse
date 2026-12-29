#pragma once

#include <Columns/ColumnNullable.h>
#include <Columns/IColumn.h>

#include <optional>
#include <vector>


namespace DB
{

class Set;
using Sizes = std::vector<size_t>;

/// Packs the columns of a fixed-size key into an unsigned integer. The build and the probes use the
/// same encoding, and index analysis can decode the keys back into the original columns.
class FingerprintEncoding
{
public:
    /// Whether the table method of the empty set packs its keys into a supported width.
    [[nodiscard]] static bool supports(const Set & set);

    /// The caller guarantees that `supports` holds.
    static FingerprintEncoding forSet(const Set & set);

    [[nodiscard]] size_t getBytes() const { return bytes; }

    /// The null map marks the rows to omit from the build. Probes keep every row.
    [[nodiscard]] ColumnPtr computeFingerprints(
        const ColumnRawPtrs & key_columns, size_t rows, std::optional<NullMapView> null_map) const;

    /// Appends the keys of `fingerprints` to `key_columns`.
    void decode(const IColumn & fingerprints, MutableColumns & key_columns) const;

private:
    size_t bytes = 0;

    /// The sizes of the key columns, which fixed-size keys pack into a fingerprint (see `Set::getKeySizes`).
    Sizes key_sizes;

    ColumnPtr (*compute_disk_set_keys)(const ColumnRawPtrs &, const Sizes &, size_t, std::optional<NullMapView>) = nullptr;

    void (*decode_fixed_size_keys)(const IColumn &, const Sizes &, MutableColumns &) = nullptr;
};

}
