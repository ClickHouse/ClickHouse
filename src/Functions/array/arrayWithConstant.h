#pragma once
#include <memory>

namespace DB
{

class IFunctionBase;
class IFunctionOverloadResolver;
using FunctionOverloadResolverPtr = std::shared_ptr<IFunctionOverloadResolver>;

/// `arrayWithConstant` without the limit of 10^9 elements in a block for a value of zero bytes.
/// Not available in SQL: only for the sizes of existing arrays, when only `ARRAY JOIN` uses the result.
FunctionOverloadResolverPtr createInternalFunctionArrayWithConstantOfSizes();

/// `function` is built by `createInternalFunctionArrayWithConstantOfSizes`
bool isInternalFunctionArrayWithConstantOfSizes(const IFunctionBase & function);

}
