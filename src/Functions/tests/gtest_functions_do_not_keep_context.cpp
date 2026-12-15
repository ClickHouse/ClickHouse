#include <gtest/gtest.h>

#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunction.h>
#include <Interpreters/Context.h>

#include <algorithm>
#include <set>

using namespace DB;

namespace
{

/// Functions whose creator keeps a strong reference to the context that it received.
/// The list must only become shorter. Remove a name when its function stops keeping the context.
const std::set<String> functions_known_to_keep_context = {
    "L1Distance", "L1Norm", "L1Normalize", "L2Distance", "L2Norm", "L2Normalize", "L2SquaredDistance", "L2SquaredNorm",
    "LinfDistance", "LinfNorm", "LinfNormalize", "LpDistance", "LpNorm", "LpNormalize", "__bitBoolMaskAnd",
    "__bitBoolMaskOr", "__bitSwapLastTwo", "__bitWrapperFunc", "abs", "addDate", "addInterval", "addTupleOfIntervals",
    "aiClassify", "aiEmbed", "aiExtract", "aiFilter", "aiGenerate", "aiRedact", "aiSimilarity", "aiTranslate",
    "assignCentroid", "avg2", "bitAnd", "bitCount", "bitHammingDistance", "bitNot", "bitOr", "bitRotateLeft",
    "bitRotateRight", "bitShiftLeft", "bitShiftRight", "bitTest", "bitXor", "byteSwap", "colorOKLABToSRGB",
    "colorOKLCHToSRGB", "colorSRGBToOKLAB", "colorSRGBToOKLCH", "cosineDistance", "dictGet", "dictGetAll",
    "dictGetChildren", "dictGetDate", "dictGetDateOrDefault", "dictGetDateTime", "dictGetDateTimeOrDefault",
    "dictGetDescendants", "dictGetFloat32", "dictGetFloat32OrDefault", "dictGetFloat64", "dictGetFloat64OrDefault",
    "dictGetHierarchy", "dictGetIPv4", "dictGetIPv4OrDefault", "dictGetIPv6", "dictGetIPv6OrDefault", "dictGetInt16",
    "dictGetInt16OrDefault", "dictGetInt32", "dictGetInt32OrDefault", "dictGetInt64", "dictGetInt64OrDefault",
    "dictGetInt8", "dictGetInt8OrDefault", "dictGetKeys", "dictGetOrDefault", "dictGetOrNull", "dictGetRoot",
    "dictGetString", "dictGetStringOrDefault", "dictGetUInt16", "dictGetUInt16OrDefault", "dictGetUInt32",
    "dictGetUInt32OrDefault", "dictGetUInt64", "dictGetUInt64OrDefault", "dictGetUInt8", "dictGetUInt8OrDefault",
    "dictGetUUID", "dictGetUUIDOrDefault", "dictHas", "dictIsIn", "divide", "divideExact", "divideOrNull", "dotProduct",
    "factorial", "gcd", "generateSerialID", "greatest", "intDiv", "intDivOrNull", "intDivOrZero", "intExp10", "intExp2",
    "lcm", "least", "midpoint", "minus", "modulo", "moduloLegacy", "moduloOrNull", "moduloOrZero", "multiply",
    "naiveBayesClassifier", "naiveBayesClassifierWithAllProbs", "naiveBayesClassifierWithProb", "negate", "plus",
    "positiveModulo", "positiveModuloOrNull", "roundAge", "roundDuration", "roundToExp2", "sign", "sqr",
    "structureToCapnProtoSchema", "structureToProtobufSchema", "subDate", "subtractInterval",
    "subtractTupleOfIntervals", "tupleDivide", "tupleDivideByNumber", "tupleHammingDistance", "tupleIntDiv",
    "tupleIntDivByNumber", "tupleIntDivOrZero", "tupleIntDivOrZeroByNumber", "tupleMinus", "tupleModulo",
    "tupleModuloByNumber", "tupleMultiply", "tupleMultiplyByNumber", "tupleNegate", "tuplePlus",
    "tuplePositiveModuloByNumber",
};

}

/// A function must not prolong the lifetime of the context that created it: a function can live
/// much longer than the query (for example, in the metadata of a table), and it must be possible
/// to destroy the context right after the creation of the function.
///
/// The test calls every creator of the function factory once with a separate copy of the context,
/// and checks that no other owner of that copy remains after the creation.
TEST(FunctionFactory, CreatorsDoNotKeepContext)
{
    tryRegisterFunctions();

    const auto & factory = FunctionFactory::instance();

    auto names = factory.getAllRegisteredNames();
    std::sort(names.begin(), names.end());

    std::set<String> keep_context;
    size_t num_created = 0;

    for (const auto & name : names)
    {
        if (factory.isAlias(name))
            continue;

        ContextMutablePtr probe = Context::createCopy(getContext().context);
        probe->makeQueryContext();

        FunctionOverloadResolverPtr resolver;
        try
        {
            resolver = factory.get(name, probe);
        }
        catch (...)
        {
            /// Some creators need a real query (a user, a session, a transaction, ...). They are not checked.
            continue;
        }

        ++num_created;
        if (probe.use_count() != 1)
            keep_context.insert(name);
    }

    EXPECT_GT(num_created, 1000u);

    for (const auto & name : keep_context)
        EXPECT_TRUE(functions_known_to_keep_context.contains(name))
            << "Function '" << name << "' keeps a reference to the context that created it";

    for (const auto & name : functions_known_to_keep_context)
        EXPECT_TRUE(keep_context.contains(name))
            << "Function '" << name << "' does not keep the context any more, remove it from `functions_known_to_keep_context`";
}
