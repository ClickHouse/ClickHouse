#include <Interpreters/QueryOracles/OracleRunner.h>
#include <Interpreters/QueryOracles/OracleFixture.h>

#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>

namespace DB
{

namespace ErrorCodes
{
extern const int AST_FUZZER_ORACLE_MISMATCH;
}

namespace
{

/// The active non-default settings, for reproduction. Moved here verbatim from QueryOracleChecker so
/// the annotation lives in the one mismatch path.
String formatChangedSettings(const ContextPtr & context)
{
    WriteBufferFromOwnString buf;
    bool first = true;
    for (const auto & change : context->getSettingsRef().changes())
    {
        if (!first)
            buf << ", ";
        first = false;
        buf << change.name << "=" << applyVisitor(FieldVisitorToString(), change.value);
    }
    return buf.str();
}

}

void raiseOracleMismatch(const std::string & message, const ContextPtr & context, OracleFixture * fixture)
{
    if (fixture)
        fixture->preserve();

    const String changed = formatChangedSettings(context);
    if (changed.empty())
        throw Exception(ErrorCodes::AST_FUZZER_ORACLE_MISMATCH, "{}", message);
    throw Exception(ErrorCodes::AST_FUZZER_ORACLE_MISMATCH,
        "{}\nActive non-default settings (for reproduction): {}", message, changed);
}

}
