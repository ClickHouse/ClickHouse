#pragma once

#include "config.h"

#if USE_ASMJIT

#include <Core/ColumnNumbers.h>
#include <Core/Types.h>
#include <DataTypes/IDataType.h>
#include <Interpreters/JIT/CompileDAG.h>
#include <Interpreters/JIT/ColumnData.h>

namespace DB
{

class IFunctionBase;

/** A prototype of the JIT compilation of expressions with asmjit instead of LLVM.
  *
  * A `CompileDAG` is compiled directly to a SIMD loop with the `ujit::UniCompiler` of asmjit, which emits the same
  * code for NEON on AArch64 and SSE/AVX on x86-64. Every value of the expression occupies one vector register,
  * and every iteration of the loop processes as many rows as the lanes of the widest type of the expression.
  *
  * Only numeric, non-`Nullable` types and a subset of functions are supported, see `isSupportedFunction`.
  * Without LLVM it is the only backend. With LLVM, it is chosen by the environment variable
  * `CLICKHOUSE_EXPRESSION_JIT_BACKEND=asmjit`.
  */
namespace AsmJIT
{

/// Whether the expressions are compiled with asmjit instead of LLVM.
bool isEnabled();

bool isSupportedType(const IDataType & type);

/// Whether a value of `from` is converted to `to` as `x != 0`, which the cast of a node of `CompileDAG` does not do.
bool isConversionToBool(const DataTypePtr & from, const DataTypePtr & to);

/// The arguments of `function` that are not compiled, such as the name of the type of `CAST`.
ColumnNumbers getArgumentsThatDontParticipateInCompilation(const IFunctionBase & function);

/// Whether `function`, applied to arguments of `argument_types`, is compiled by `compile`.
bool isSupportedFunction(const IFunctionBase & function, const DataTypes & argument_types);

struct CompiledExpression
{
    JITCompiledFunction function = nullptr;
    /// The start of the code, to release it.
    void * code = nullptr;
    size_t code_size = 0;
};

/// The compiled function reads and writes up to 15 bytes past the end of each column, inside the padding of `PaddedPODArray`.
CompiledExpression compile(const CompileDAG & dag);

void release(const CompiledExpression & expression);

}

}

#endif
