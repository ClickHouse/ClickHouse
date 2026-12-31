#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>

#include <Columns/IColumn.h>
#include <DataTypes/IDataType.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB
{
class ICompressionCodec;
}

namespace DB::GPU
{

std::optional<GPUElementType> elementTypeOf(const IDataType & type);

/// The element type a column of a predicate on the device is compared as: that of `elementTypeOf`, and the integers that
/// `Date`, `Date32` and `DateTime` are stored as, which compare in the order of their values.
std::optional<GPUElementType> filterElementTypeOf(const IDataType & type);

std::optional<GPUCodec> codecOf(UInt8 method_byte);

/// Whether Tensor Engine expands blocks of the method on the device: `ALP` and `T64`, which `enable_adaptive_codec_selection`
/// chooses for floats and for integers.
bool isExpandedByTensorEngine(UInt8 method_byte);

/// Whether the device expands the blocks of `codec`: one of `GPUCodec`, or `ALP` or `T64`, alone or with one of those after it.
bool deviceExpands(const ICompressionCodec & codec);

GPUElementType sumResultTypeFor(GPUElementType element_type);

std::optional<GPUAggregationKind> aggregationOf(const String & aggregate_function_name);

/// Also a `FixedString` of 1, 2, 4 or 8 bytes, grouped by its bytes as an integer as wide.
std::optional<GPUElementType> keyElementTypeOf(const IDataType & type);

std::vector<GPUElementType> groupByKeysOrThrow(const DataTypes & key_types);

bool canAggregateOnDevice(
    const DataTypes & key_types,
    const DataTypes & argument_types,
    const DataTypes & result_types,
    const std::vector<GPUAggregationKind> & aggregations);

/// Whether `CudfGroupBy` aggregates as ClickHouse does, with keys or without: an aggregate of a column of `argument_type`, or
/// of none for a `count`, into `result_type`.
bool canGroupOnDevice(const IDataType * argument_type, const IDataType & result_type, GPUAggregationKind aggregation);

std::string_view rawValuesOf(const IColumn & column, size_t num_rows, size_t element_size);

HostColumnView resizeForElementType(IColumn & column, size_t num_rows, GPUElementType element_type);

}

#endif
