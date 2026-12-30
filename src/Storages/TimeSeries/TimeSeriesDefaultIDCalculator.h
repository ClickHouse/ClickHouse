#pragma once

#include <Columns/IColumn_fwd.h>
#include <Common/PODArray.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>

#include <span>
#include <string_view>
#include <utility>


namespace DB
{

class DataTypeMap;
class IAST;

/// Calculates the identifiers of time series from their tags. The result is the same as the result of the default expression
/// for the type of the `id` column (see TimeSeriesID::tryGetDefaultExpression).
class TimeSeriesDefaultIDCalculator
{
public:
    /// Whether this class can replace `id_generator`: it must be the default expression, with a 128-bit hash of all the tags.
    static bool isSupported(
        const DataTypePtr & id_type, const IAST & id_generator, const IDataType & metric_name_type, const DataTypeMap & tags_type);

    explicit TimeSeriesDefaultIDCalculator(DataTypePtr id_type_);

    /// Adds a time series. The tags must be sorted by name, unique, without empty values, and must contain `__name__`.
    void add(std::span<const std::pair<std::string_view, std::string_view>> sorted_tags);

    /// Returns the `id` column with a row for each added time series.
    ColumnPtr finish();

private:
    /// Strings stored one after another, as in a `ColumnString`.
    struct Strings
    {
        PaddedPODArray<UInt8> chars;
        PaddedPODArray<UInt64> offsets;

        void add(std::string_view str);
        std::string_view get(size_t i) const;
        void hash(PaddedPODArray<UInt128> & result) const;
        void clear();
    };

    /// Calculates the identifiers of the time series of the current chunk.
    void flush();

    const DataTypePtr id_type;

    /// The current chunk. `name_indexes` contains for each tag the index of its name in `names`: consecutive time series mostly
    /// have the same names, and such a name is stored and hashed once.
    Strings names;
    Strings values;
    PaddedPODArray<UInt32> name_indexes;
    PaddedPODArray<UInt64> tags_offsets;

    PaddedPODArray<UInt128> name_hashes;
    PaddedPODArray<UInt128> tag_hashes;
    PaddedPODArray<UInt128> value_hashes;
    PaddedPODArray<UInt128> hashes;

    /// The first component of the identifiers, null if they are not tuples.
    MutableColumnPtr metric_name_hashes;
    MutableColumnPtr tags_hashes;
};

}
