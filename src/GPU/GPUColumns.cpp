#include <GPU/GPUColumns.h>

#if USE_GPU

#include <GPU/GPUDevice.h>
#include <GPU/GPUMemory.h>
#include <GPU/GPUTypeMapping.h>

#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeFixedArray.h>
#include <Common/Exception.h>
#include <Common/typeid_cast.h>

#include <cstring>
#include <vector>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace DB::GPU
{

std::optional<GPUElementType> columnTypeOf(const IDataType & type)
{
    if (isString(type))
        return GPUElementType::String;

    return elementTypeOf(type);
}

GPUElementType columnTypeOrThrow(const IDataType & type)
{
    if (const auto column_type = columnTypeOf(type))
        return *column_type;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Columns of {} are not supported on the GPU yet", type.getName());
}

namespace
{

/// The type of the elements of a (multidimensional) `FixedArray` and how many of them a value has; of another type, it and 1.
std::pair<const IDataType &, size_t> elementsOf(const IDataType & type)
{
    const IDataType * element = &type;
    size_t count = 1;
    while (const auto * array = typeid_cast<const DataTypeFixedArray *>(element))
    {
        count *= array->getArraySize();
        element = array->getNestedType().get();
    }
    return {*element, count};
}

}

GPUElementType uploadTypeOrThrow(const IDataType & type)
{
    if (isString(type))
        return GPUElementType::String;
    if (const auto element_type = keyElementTypeOf(type))
        return *element_type;
    if (const auto element_type = filterElementTypeOf(type))
        return *element_type;
    if (const auto * array = typeid_cast<const DataTypeFixedArray *>(&type))
    {
        const WhichDataType element(elementsOf(*array).first);
        if (element.isFloat32())
            return GPUElementType::Float32;
        if (element.isFloat64())
            return GPUElementType::Float64;
        if (element.isUInt8())
            return GPUElementType::UInt8;
        if (element.isInt8())
            return GPUElementType::Int8;
    }

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Columns of {} are not supported on the GPU yet", type.getName());
}

size_t uploadWidthOf(const IDataType & type)
{
    return elementsOf(type).second;
}

namespace
{

void checkNoNulls(const DeviceColumnView & view)
{
    if (view.null_mask)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A column from the device with a null mask, which nothing takes yet");
}

void fillFixed(IColumn & column, GPUElementType element_type, size_t rows, std::string_view values)
{
    if (values.size() != rows * sizeOf(element_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} bytes of {} values of {} bytes", values.size(), rows, sizeOf(element_type));

    if (auto * fixed_string = typeid_cast<ColumnFixedString *>(&column))
    {
        if (fixed_string->getN() != sizeOf(element_type) || !fixed_string->empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot put {}-byte values from the device into a column of {}", sizeOf(element_type), column.getName());
        auto & chars = fixed_string->getChars();
        chars.resize(values.size());
        memcpy(chars.data(), values.data(), values.size());
        return;
    }

    const HostColumnView to = resizeForElementType(column, rows, element_type);
    memcpy(to.data, values.data(), values.size());
}

void fillVariable(IColumn & column, size_t rows, std::string_view offsets, std::string_view chars)
{
    auto * strings = typeid_cast<ColumnString *>(&column);
    if (!strings || !strings->empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot put strings from the device into a column of {}", column.getName());

    if (rows == 0)
    {
        if (!offsets.empty() || !chars.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "{} bytes of offsets and {} bytes of chars for no strings", offsets.size(), chars.size());
        return;
    }

    if (offsets.size() != (rows + 1) * sizeof(UInt64))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} bytes of offsets for {} strings", offsets.size(), rows);

    const auto * from = reinterpret_cast<const UInt64 *>(offsets.data());
    /// The bytes may go on after the last string.
    if (from[0] != 0 || from[rows] > chars.size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Strings from the device run from {} to {} over {} bytes", from[0], from[rows], chars.size());

    for (size_t row = 0; row < rows; ++row)
        if (from[row + 1] < from[row])
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "String {} from the device ends at {}, before it starts at {}", row, from[row + 1], from[row]);

    auto & column_chars = strings->getChars();
    column_chars.resize(from[rows]);
    memcpy(column_chars.data(), chars.data(), from[rows]);

    auto & column_offsets = strings->getOffsets();
    column_offsets.resize(rows);
    memcpy(column_offsets.data(), from + 1, rows * sizeof(UInt64));
}

}

const DeviceFixedColumn & fixedOrThrow(const DeviceColumnView & view)
{
    checkNoNulls(view);
    if (view.kind != GPUColumnKind::Fixed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A column of kind {} where one of fixed-width values is expected", view.kind);
    if (view.fixed.width != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A column of {} elements in a row where one of one element is expected", view.fixed.width);
    return view.fixed;
}

void copyDeviceToHost(std::span<const DeviceColumnView> from, std::span<IColumn * const> to, cuda::stream_ref stream)
{
    if (from.size() != to.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} columns from the device into {} columns", from.size(), to.size());

    struct Landed
    {
        PinnedBuffer values;
        PinnedBuffer offsets;
    };
    std::vector<Landed> landed(from.size());

    waitOnFailure(stream, [&]
    {
        for (size_t i = 0; i < from.size(); ++i)
        {
            const DeviceColumnView & view = from[i];
            checkNoNulls(view);
            switch (view.kind)
            {
                case GPUColumnKind::Fixed:
                    appendFromDevice(landed[i].values, view.fixed.data, view.fixed.rows * sizeOf(view.fixed.element_type), stream);
                    break;
                case GPUColumnKind::Variable:
                    if (view.variable.rows == 0)
                        break;
                    appendFromDevice(
                        landed[i].offsets,
                        reinterpret_cast<const char *>(view.variable.offsets),
                        (view.variable.rows + 1) * sizeof(UInt64),
                        stream);
                    appendFromDevice(landed[i].values, view.variable.chars, view.variable.chars_bytes, stream);
                    break;
            }
        }
    });

    checkCuda(cudaStreamSynchronize(stream.get()), "Cannot wait for columns to be copied back from the device");

    for (size_t i = 0; i < from.size(); ++i)
    {
        const DeviceColumnView & view = from[i];
        switch (view.kind)
        {
            case GPUColumnKind::Fixed:
                fillFixed(*to[i], view.fixed.element_type, view.fixed.rows, bytesOf(landed[i].values));
                break;
            case GPUColumnKind::Variable:
                fillVariable(*to[i], view.variable.rows, bytesOf(landed[i].offsets), bytesOf(landed[i].values));
                break;
        }
    }
}

}

#endif
