#pragma once

#include "config.h"

#if USE_VORTEX

#include <Processors/Formats/Impl/ArrowIPC/RecordBatchDecoder.h>

struct FFI_VortexColumnView;

namespace DB::Vortex
{

ArrowIPC::RecordBatchDecoder::DecodedColumns exportVortexColumns(
    const FFI_VortexColumnView & root,
    const ArrowIPC::ArrowSchema & schema,
    const FormatSettings & settings,
    const UnorderedMapWithMemoryTracking<String, DataTypePtr> & requested_types);

}

#endif
