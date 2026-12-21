#pragma once

#include "config.h"

#if USE_EMBEDDED_COMPILER

namespace llvm
{
class Module;
}

namespace DB
{

namespace RegexpJIT
{
struct BitstreamProgram;
}

/// Emits the function `regexp_bitstream`, a `JITRegexpBitstreamFunc` (see `CompileRegexp.h`), for `program`.
void emitRegexpBitstreamFunction(llvm::Module & module, const RegexpJIT::BitstreamProgram & program);

}

#endif
