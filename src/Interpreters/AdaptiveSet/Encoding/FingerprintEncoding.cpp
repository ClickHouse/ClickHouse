#include <Interpreters/AdaptiveSet/Encoding/FingerprintEncoding.h>

#include <Interpreters/DiskSet/Keys.h>
#include <Interpreters/Set.h>
#include <Interpreters/SetVariants.h>


namespace DB
{

bool FingerprintEncoding::supports(const Set & set)
{
    return set.getTable().callOnMethod([]<typename Method>(const Method &)
    {
        return set_method_has_fixed_size_keys<Method> && sizeof(DiskSetKey<Method>) >= sizeof(UInt32);
    });
}

FingerprintEncoding FingerprintEncoding::forSet(const Set & set)
{
    return set.getTable().callOnMethod([&]<typename Method>(const Method &) -> FingerprintEncoding
    {
        if constexpr (set_method_has_fixed_size_keys<Method>)
        {
            FingerprintEncoding encoding;
            encoding.bytes = sizeof(DiskSetKey<Method>);
            encoding.key_sizes = set.getKeySizes();
            encoding.compute_disk_set_keys = DB::computeDiskSetKeys<Method>;
            encoding.decode_fixed_size_keys = decodeFixedSizeKeys<DiskSetKey<Method>>;
            return encoding;
        }
        else
            UNREACHABLE();
    });
}

ColumnPtr FingerprintEncoding::computeFingerprints(
    const ColumnRawPtrs & key_columns, size_t rows, std::optional<NullMapView> null_map) const
{
    return compute_disk_set_keys(key_columns, key_sizes, rows, null_map);
}

void FingerprintEncoding::decode(const IColumn & fingerprints, MutableColumns & key_columns) const
{
    decode_fixed_size_keys(fingerprints, key_sizes, key_columns);
}

}
