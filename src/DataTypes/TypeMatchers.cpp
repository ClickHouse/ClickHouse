#include <DataTypes/FunctionSignature.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeFunction.h>
#include <DataTypes/DataTypeSet.h>

#include <Common/typeid_cast.h>

#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

class TypeMatcherUnsignedInteger : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "UnsignedInteger"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isUInt(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherInteger : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Integer"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isInteger(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNumber : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Number"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isNumber(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNativeUInt : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NativeUInt"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isNativeUInt(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherUInt : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "UInt"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isUInt(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherInt : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Int"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isInt(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNativeInteger : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NativeInteger"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isNativeInteger(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNativeInt : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NativeInt"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isNativeInt(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherStringOrFixedString : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "StringOrFixedString"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isStringOrFixedString(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherEnum : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Enum"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isEnum(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherEnum8 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Enum8"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isEnum8(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherEnum16 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Enum16"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isEnum16(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNULL : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NULL"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->onlyNull(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherRepresentedByNumber : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "RepresentedByNumber"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->isValueRepresentedByNumber(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherSet : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Set"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return typeid_cast<const DataTypeSet *>(type.get()) != nullptr; }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherUnambiguouslyRepresentedInContiguousMemoryRegion : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "UnambiguouslyRepresentedInContiguousMemoryRegion"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override
    {
        return type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion();
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "UnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override
    {
        return type->isValueUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion();
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDateOrDateTime : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "DateOrDateTime"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override
    {
        WhichDataType which(type);
        return which.isDateOrDate32() || which.isDateTime() || which.isDateTime64();
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherAny : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Any"; }
    bool match(const DataTypePtr &, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return true; }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNativeFloat : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NativeFloat"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isNativeFloat(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherFloat : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Float"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isFloat(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherNativeNumber : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NativeNumber"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isNativeNumber(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isDecimal(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches any type whose value is internally stored as a number — used by hashing functions
/// that accept Number, Date, DateTime, IPv4, IPv6, Decimal, UUID, Bool, Enum, etc.
class TypeMatcherValueRepresentedByNumber : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NumberRepresentable"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->isValueRepresentedByNumber(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal32 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal32"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDecimal32(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal64 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal64"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDecimal64(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal128 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal128"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDecimal128(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal256 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal256"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDecimal256(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDecimal512 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Decimal512"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDecimal512(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherUUID : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "UUID"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isUUID(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherIPv4 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "IPv4"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isIPv4(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherIPv6 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "IPv6"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isIPv6(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherMap : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Map"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isMap(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherMapOf : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr key_matcher;
    FunctionSignatures::TypeMatcherPtr value_matcher;
public:
    explicit TypeMatcherMapOf(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Map type matcher requires exactly two arguments (key and value)");
        key_matcher = child_matchers[0];
        value_matcher = child_matchers[1];
    }

    [[nodiscard]] std::string toString() const override { return "Map(" + key_matcher->toString() + ", " + value_matcher->toString() + ")"; }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        if (!isMap(type))
        {
            out_reason = "expected Map, got " + type->getName();
            return false;
        }
        const auto & map_type = static_cast<const DataTypeMap &>(*type);
        if (!key_matcher->match(map_type.getKeyType(), variables, iteration, arg_num, out_reason))
        {
            out_reason = "Map key type doesn't match " + key_matcher->toString() + (out_reason.empty() ? "" : ": " + out_reason);
            return false;
        }
        if (!value_matcher->match(map_type.getValueType(), variables, iteration, arg_num, out_reason))
        {
            out_reason = "Map value type doesn't match " + value_matcher->toString() + (out_reason.empty() ? "" : ": " + out_reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] size_t getIndex() const override { return FunctionSignatures::getCommonIndex(key_matcher->getIndex(), value_matcher->getIndex()); }

    [[nodiscard]] bool capturesVariables() const override { return FunctionSignatures::anyCapturesVariables({key_matcher, value_matcher}); }
};

class TypeMatcherString : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "String"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isString(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherFixedString : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "FixedString"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isFixedString(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches any DateTime regardless of timezone metadata.
class TypeMatcherDateTime : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "DateTime"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDateTime(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches any DateTime64 regardless of scale/timezone.
class TypeMatcherDateTime64 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "DateTime64"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDateTime64(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherTime : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Time"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isTime(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherTime64 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Time64"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isTime64(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDate32 : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Date32"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDate32(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDate : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Date"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return WhichDataType(type).isDate(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherLowCardinality : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "LowCardinality"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->lowCardinality(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherLowCardinalityOf : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr child_matcher;
public:
    explicit TypeMatcherLowCardinalityOf(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "LowCardinality type matcher requires single argument");
        child_matcher = child_matchers[0];
    }

    [[nodiscard]] std::string toString() const override { return "LowCardinality(" + child_matcher->toString() + ")"; }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        if (!type->lowCardinality())
        {
            out_reason = "expected LowCardinality, got " + type->getName();
            return false;
        }
        return child_matcher->match(removeLowCardinality(type),variables, iteration, arg_num, out_reason);
    }

    [[nodiscard]] size_t getIndex() const override { return child_matcher->getIndex(); }

    [[nodiscard]] bool capturesVariables() const override { return child_matcher->capturesVariables(); }
};

class TypeMatcherJSON : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "JSON"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->getTypeId() == TypeIndex::Object; }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Holds a parenthesized list of child matchers. Used as a placeholder carried to a parent
/// matcher that needs a structured group (e.g. lambda argument-type list inside Function).
/// Trying to use this directly as a matcher errors.
class TypeMatcherList : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatchers children;
public:
    explicit TypeMatcherList(FunctionSignatures::TypeMatchers children_) : children(std::move(children_)) {}
    [[nodiscard]] const FunctionSignatures::TypeMatchers & getChildren() const { return children; }

    [[nodiscard]] std::string toString() const override
    {
        WriteBufferFromOwnString out;
        out << "(";
        FunctionSignatures::writeList(children, [&](const auto & c){ out << c->toString(); }, [&]{ out << ", "; });
        out << ")";
        return out.str();
    }

    bool match(const DataTypePtr &, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        out_reason = "parenthesized matcher list cannot be used as a top-level type matcher";
        return false;
    }

    [[nodiscard]] size_t getIndex() const override
    {
        size_t res = 0;
        for (const auto & c : children)
            res = FunctionSignatures::getCommonIndex(res, c->getIndex());
        return res;
    }

    [[nodiscard]] bool capturesVariables() const override { return anyCapturesVariables(children); }
};


/// Matches any lambda (DataTypeFunction) — used when the function high-order arg is a
/// lambda and the caller doesn't constrain its shape.
class TypeMatcherFunction : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Function"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        if (typeid_cast<const DataTypeFunction *>(type.get()))
            return true;
        out_reason = "expected lambda Function, got " + type->getName();
        return false;
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Sentinel matcher inserted by the parser when it encounters `...` inside a
/// parenthesized matcher list (e.g. `Function((T, ...), R)`). It carries no
/// own matching logic — parent matchers that support variadic lambda args
/// (currently `TypeMatcherFunctionOf`) detect and consume it during
/// construction.
class TypeMatcherEllipsisMarker : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "..."; }
    bool match(const DataTypePtr &, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        out_reason = "ellipsis marker cannot be used as a top-level matcher";
        return false;
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};


/// Matches DataTypeFunction with a specific argument-list shape and return-type shape.
/// Built from Function((Arg1, Arg2, ...), Result) in signatures: the first child is a
/// TypeMatcherList of argument matchers, the second is the return-type matcher.
///
/// Supports a trailing `...` inside the arg list to match a variadic lambda — the
/// matcher immediately preceding the ellipsis is repeated for any extra args. For
/// example, `Function((Any, ...), R)` matches a lambda with zero or more args (each
/// matched against `Any`); `Function((UInt8, T, ...), R)` matches a lambda whose
/// first arg is `UInt8` and whose remaining args each match `T`.
class TypeMatcherFunctionOf : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatchers arg_matchers;
    bool is_variadic = false;
    FunctionSignatures::TypeMatcherPtr return_matcher;
public:
    explicit TypeMatcherFunctionOf(const FunctionSignatures::TypeMatchers & children)
    {
        if (children.size() != 2)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Function matcher takes exactly two arguments: an arg-list and a return-type matcher");
        const auto * arg_list = dynamic_cast<const TypeMatcherList *>(children[0].get());
        if (!arg_list)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "First argument of Function matcher must be a parenthesized arg list, e.g. Function((T, U), R)");
        arg_matchers = arg_list->getChildren();

        if (!arg_matchers.empty() && dynamic_cast<const TypeMatcherEllipsisMarker *>(arg_matchers.back().get()))
        {
            is_variadic = true;
            arg_matchers.pop_back();
            if (arg_matchers.empty())
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                    "Function matcher with `...` must have at least one matcher before the ellipsis");
        }

        return_matcher = children[1];
    }

    [[nodiscard]] std::string toString() const override
    {
        WriteBufferFromOwnString out;
        out << "Function((";
        FunctionSignatures::writeList(arg_matchers, [&](const auto & c){ out << c->toString(); }, [&]{ out << ", "; });
        if (is_variadic)
            out << ", ...";
        out << "), " << return_matcher->toString() << ")";
        return out.str();
    }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        const auto * fn = typeid_cast<const DataTypeFunction *>(type.get());
        if (!fn)
        {
            out_reason = "expected lambda Function, got " + type->getName();
            return false;
        }
        const auto & fn_args = fn->getArgumentTypes();

        if (!is_variadic)
        {
            if (fn_args.size() != arg_matchers.size())
            {
                out_reason = "lambda arity mismatch: expected " + DB::toString(arg_matchers.size())
                    + ", got " + DB::toString(fn_args.size());
                return false;
            }
            for (size_t i = 0; i < arg_matchers.size(); ++i)
            {
                if (!arg_matchers[i]->match(fn_args[i],variables, iteration, arg_num, out_reason))
                {
                    out_reason = "lambda argument " + DB::toString(i) + " doesn't match: " + out_reason;
                    return false;
                }
            }
        }
        else
        {
            /// `(m1, ..., m_{N-1}, m_N, ...)` — the first N-1 matchers match positionally;
            /// the N-th matcher repeats to cover any remaining lambda args (including zero).
            const size_t num_fixed = arg_matchers.size() - 1;
            if (fn_args.size() < num_fixed)
            {
                out_reason = "lambda has too few arguments: expected at least " + DB::toString(num_fixed)
                    + ", got " + DB::toString(fn_args.size());
                return false;
            }
            for (size_t i = 0; i < num_fixed; ++i)
            {
                if (!arg_matchers[i]->match(fn_args[i],variables, iteration, arg_num, out_reason))
                {
                    out_reason = "lambda argument " + DB::toString(i) + " doesn't match: " + out_reason;
                    return false;
                }
            }
            const auto & repeat_matcher = arg_matchers.back();
            for (size_t i = num_fixed; i < fn_args.size(); ++i)
            {
                if (!repeat_matcher->match(fn_args[i],variables, iteration, arg_num, out_reason))
                {
                    out_reason = "lambda argument " + DB::toString(i) + " doesn't match: " + out_reason;
                    return false;
                }
            }
        }

        const auto & fn_ret = fn->getReturnType();
        if (!fn_ret)
        {
            out_reason = "lambda has no inferred return type yet";
            return false;
        }
        if (!return_matcher->match(fn_ret, variables, iteration, arg_num, out_reason))
        {
            out_reason = "lambda return type doesn't match: " + out_reason;
            return false;
        }
        return true;
    }

    [[nodiscard]] size_t getIndex() const override
    {
        size_t res = return_matcher->getIndex();
        for (const auto & m : arg_matchers)
            res = FunctionSignatures::getCommonIndex(res, m->getIndex());
        return res;
    }

    [[nodiscard]] bool capturesVariables() const override
    {
        return return_matcher->capturesVariables() || anyCapturesVariables(arg_matchers);
    }
};


/// Wraps a string literal token; used as a non-matching constraint passed to parent matchers
/// that need to know an identifier (e.g. an aggregate-function name to require).
class TypeMatcherStringLiteral : public FunctionSignatures::ITypeMatcher
{
private:
    std::string literal;
public:
    explicit TypeMatcherStringLiteral(std::string literal_) : literal(std::move(literal_)) {}
    [[nodiscard]] const std::string & getLiteral() const { return literal; }
    [[nodiscard]] std::string toString() const override { return "'" + literal + "'"; }
    bool match(const DataTypePtr &, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        out_reason = "string literal '" + literal + "' cannot be used as a top-level type matcher";
        return false;
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches any DataTypeAggregateFunction regardless of aggregator name or arguments —
/// used when a function consumes "any aggregation state" (e.g. `finalizeAggregation`).
class TypeMatcherAggregateFunction : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "AggregateFunction"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        if (typeid_cast<const DataTypeAggregateFunction *>(type.get()))
            return true;
        out_reason = "expected AggregateFunction, got " + type->getName();
        return false;
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};


/// Matches AggregateFunction(<name>, <element matchers...>) where <name> is a string literal
/// in the signature (e.g. AggregateFunction('groupBitmap', T)).
class TypeMatcherAggregateFunctionOf : public FunctionSignatures::ITypeMatcher
{
private:
    std::string agg_name;
    FunctionSignatures::TypeMatchers element_matchers;
public:
    explicit TypeMatcherAggregateFunctionOf(const FunctionSignatures::TypeMatchers & children)
    {
        if (children.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "AggregateFunction matcher requires at least one argument (the aggregator name as a string literal)");
        const auto * name_lit = dynamic_cast<const TypeMatcherStringLiteral *>(children.front().get());
        if (!name_lit)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "First argument of AggregateFunction matcher must be a string literal (the aggregator name)");
        agg_name = name_lit->getLiteral();
        element_matchers.assign(children.begin() + 1, children.end());
    }

    [[nodiscard]] std::string toString() const override
    {
        std::string s = "AggregateFunction('" + agg_name + "'";
        for (const auto & m : element_matchers)
            s += ", " + m->toString();
        s += ")";
        return s;
    }

    bool match(const DataTypePtr & type,FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        const auto * agg_type = typeid_cast<const DataTypeAggregateFunction *>(type.get());
        if (!agg_type)
        {
            out_reason = "expected AggregateFunction, got " + type->getName();
            return false;
        }
        if (agg_type->getFunctionName() != agg_name)
        {
            out_reason = "expected AggregateFunction('" + agg_name + "'...), got " + agg_type->getName();
            return false;
        }
        const auto & arg_types = agg_type->getArgumentsDataTypes();
        if (element_matchers.size() != arg_types.size())
        {
            out_reason = "AggregateFunction arity mismatch: expected " + DB::toString(element_matchers.size())
                + " element matchers, got AggregateFunction with " + DB::toString(arg_types.size()) + " arguments";
            return false;
        }
        for (size_t i = 0; i < element_matchers.size(); ++i)
        {
            if (!element_matchers[i]->match(arg_types[i],variables, iteration, arg_num, out_reason))
            {
                out_reason = "AggregateFunction argument " + DB::toString(i) + " doesn't match: " + out_reason;
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] size_t getIndex() const override
    {
        size_t res = 0;
        for (const auto & m : element_matchers)
            res = FunctionSignatures::getCommonIndex(res, m->getIndex());
        return res;
    }

    [[nodiscard]] bool capturesVariables() const override { return anyCapturesVariables(element_matchers); }
};

/// Matches `Nullable(Nothing)` — i.e. the type of a literal `NULL` or an `onlyNull` column.
class TypeMatcherNothing : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Nothing"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return type->onlyNull(); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches the bare `Nothing` data type (e.g. the element type of `Array(Nothing)`
/// produced by `[]`). Different from `Nothing` above which matches `Nullable(Nothing)`.
class TypeMatcherIsNothing : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "IsNothing"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isNothing(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches the `Bool` data type (a UInt8 with the custom-name `Bool`).
class TypeMatcherBool : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Bool"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isBool(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches the `QBit(...)` data type.
class TypeMatcherQBit : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "QBit"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isQBit(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches a Tuple with at least one element. The bare `Tuple` matcher accepts
/// any tuple including the empty `Tuple()`; this matcher is for functions
/// (e.g. `tupleElement`, `flattenTuple`) that require a non-empty tuple.
class TypeMatcherNonEmptyTuple : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "NonEmptyTuple"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
        if (!tuple_type)
        {
            out_reason = "type " + type->getName() + " is not a Tuple";
            return false;
        }
        if (tuple_type->getElements().empty())
        {
            out_reason = "expected non-empty Tuple, got empty Tuple()";
            return false;
        }
        return true;
    }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

/// Matches the `Interval` data type (any `IntervalKind`).
class TypeMatcherInterval : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Interval"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isInterval(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};

class TypeMatcherDynamic : public FunctionSignatures::ITypeMatcher
{
public:
    [[nodiscard]] std::string toString() const override { return "Dynamic"; }
    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string &) const override { return isDynamic(type); }
    [[nodiscard]] size_t getIndex() const override { return 0; }
};


class TypeMatcherArray : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr child_matcher;
public:
    explicit TypeMatcherArray(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() > 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Array type matcher cannot have more than one argument");

        if (child_matchers.size() == 1)
            child_matcher = child_matchers[0];
    }

    [[nodiscard]] std::string toString() const override { return child_matcher ? "Array(" + child_matcher->toString() + ")" : "Array"; }

    bool match(const DataTypePtr & type,FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        if (!isArray(type))
        {
            out_reason = "type " + type->getName() + " is not an Array";
            return false;
        }

        if (child_matcher)
        {
            const DataTypeArray & arr = typeid_cast<const DataTypeArray &>(*type);
            if (child_matcher->match(arr.getNestedType(),variables, iteration, arg_num, out_reason))
                return true;
            out_reason = "nested type of Array doesn't match " + child_matcher->toString() + (out_reason.empty() ? "" : ": " + out_reason);
            return false;
        }
        return true;
    }

    [[nodiscard]] size_t getIndex() const override
    {
        return child_matcher ? child_matcher->getIndex() : 0;
    }

    [[nodiscard]] bool capturesVariables() const override { return child_matcher && child_matcher->capturesVariables(); }
};

/// `TupleOfSize(N)` — matches a `Tuple` with exactly `N` elements, regardless of their
/// types. Useful for signatures that need to constrain tuple arity without enumerating
/// element matchers (e.g. `mortonEncode((x, y), mask_x, mask_y)` where the tuple has the
/// same number of elements as the trailing `NativeUInt` arguments).
class TypeMatcherTupleOfSize : public FunctionSignatures::ITypeMatcher
{
private:
    size_t expected_size;
public:
    explicit TypeMatcherTupleOfSize(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "TupleOfSize matcher takes exactly one argument — an integer literal");
        const auto * size_lit = dynamic_cast<const TypeMatcherStringLiteral *>(child_matchers.front().get());
        if (!size_lit)
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "TupleOfSize matcher's argument must be an integer literal");
        const String & literal = size_lit->getLiteral();
        expected_size = std::stoull(literal);
    }

    [[nodiscard]] std::string toString() const override
    {
        return "TupleOfSize(" + DB::toString(expected_size) + ")";
    }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables &, size_t, size_t, std::string & out_reason) const override
    {
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type.get());
        if (!tuple_type)
        {
            out_reason = "expected Tuple of size " + DB::toString(expected_size) + ", got " + type->getName();
            return false;
        }
        const size_t actual_size = tuple_type->getElements().size();
        if (actual_size != expected_size)
        {
            out_reason = "expected Tuple of size " + DB::toString(expected_size)
                + ", got Tuple of size " + DB::toString(actual_size);
            return false;
        }
        return true;
    }

    [[nodiscard]] size_t getIndex() const override { return 0; }
};


class TypeMatcherTuple : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatchers child_matchers;
public:
    explicit TypeMatcherTuple(const FunctionSignatures::TypeMatchers & child_matchers_) : child_matchers(child_matchers_) {}

    [[nodiscard]] std::string toString() const override
    {
        WriteBufferFromOwnString out;
        out << "Tuple(";
        writeList(child_matchers, [&](const auto & elem){ out << elem->toString(); }, [&]{ out << ", "; });
        out << ")";
        return out.str();
    }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        if (!isTuple(type))
        {
            out_reason = "type " + type->getName() + " is not a Tuple";
            return false;
        }

        if (child_matchers.empty())
            return true;

        const DataTypes & nested_types = static_cast<const DataTypeTuple &>(*type).getElements();

        size_t size = child_matchers.size();
        if (size != nested_types.size())
        {
            out_reason = "wrong number of tuple elements (" + DB::toString(nested_types.size()) + "), expected " + DB::toString(child_matchers.size());
            return false;
        }

        for (size_t i = 0; i < size; ++i)
        {
            if (!child_matchers[i]->match(nested_types[i],variables, iteration, arg_num, out_reason))
            {
                out_reason = "element " + DB::toString(i) + " of tuple doesn't match" + (out_reason.empty() ? "" : ": " + out_reason);
                return false;
            }
        }

        return true;
    }

    [[nodiscard]] size_t getIndex() const override
    {
        size_t res = 0;
        for (const auto & child : child_matchers)
            res = FunctionSignatures::getCommonIndex(res, child->getIndex());
        return res;
    }

    [[nodiscard]] bool capturesVariables() const override { return anyCapturesVariables(child_matchers); }
};

/// `Not(X)` matches everything that `X` does not match. Useful for functions that accept
/// almost any type but blacklist a few, such as `toIntervalDay`, which converts from any
/// type except `Decimal`.
class TypeMatcherNot : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr child_matcher;
public:
    explicit TypeMatcherNot(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Not type matcher requires single argument");

        child_matcher = child_matchers[0];
    }

    [[nodiscard]] std::string toString() const override { return "Not(" + child_matcher->toString() + ")"; }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string &) const override
    {
        /// The child's mismatch reason describes why the negated matcher *succeeds*, so it is
        /// dropped. Captures the child makes are dropped as well: a variable bound while
        /// matching the very shape we are about to reject is meaningless, and letting it
        /// escape would make a rejected inner branch decide the enclosing return type — e.g.
        /// `Not(Tuple(T, UInt8))` against `Tuple(String, Int16)` must not leave `T = String`
        /// behind after the second element fails.
        std::string nested_reason;
        return !matchWithoutCapturing(*child_matcher, type, variables, iteration, arg_num, nested_reason);
    }

    [[nodiscard]] size_t getIndex() const override { return 0; }

    /// A capture nested in `Not` never escapes, so it does not constrain the enclosing signature.
    [[nodiscard]] bool capturesVariables() const override { return false; }
};


class TypeMatcherMaybeNullable : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr child_matcher;
public:
    explicit TypeMatcherMaybeNullable(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MaybeNullable type matcher requires single argument");

        child_matcher = child_matchers[0];
    }

    [[nodiscard]] std::string toString() const override { return "MaybeNullable(" + child_matcher->toString() + ")"; }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        return child_matcher->match(removeNullable(type), variables, iteration, arg_num, out_reason);
    }

    [[nodiscard]] size_t getIndex() const override
    {
        return child_matcher->getIndex();
    }

    [[nodiscard]] bool capturesVariables() const override { return child_matcher->capturesVariables(); }
};


class TypeMatcherNullable : public FunctionSignatures::ITypeMatcher
{
private:
    FunctionSignatures::TypeMatcherPtr child_matcher;
public:
    explicit TypeMatcherNullable(const FunctionSignatures::TypeMatchers & child_matchers)
    {
        if (child_matchers.size() != 1)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Nullable type matcher requires single argument");

        child_matcher = child_matchers[0];
    }

    [[nodiscard]] std::string toString() const override { return "Nullable(" + child_matcher->toString() + ")"; }

    bool match(const DataTypePtr & type, FunctionSignatures::Variables & variables, size_t iteration, size_t arg_num, std::string & out_reason) const override
    {
        if (!type->isNullable())
        {
            out_reason = "expected Nullable type, got " + type->getName();
            return false;
        }
        return child_matcher->match(removeNullable(type),variables, iteration, arg_num, out_reason);
    }

    [[nodiscard]] size_t getIndex() const override
    {
        return child_matcher->getIndex();
    }

    [[nodiscard]] bool capturesVariables() const override { return child_matcher->capturesVariables(); }
};

template <typename TypeMatcher>
void registerTypeMatcherWithNoArguments(FunctionSignatures::TypeMatcherFactory & factory)
{
    auto elem = std::make_shared<TypeMatcher>();
    auto name = elem->toString();
    factory.registerElement(name,
        [captured = std::move(elem)](const FunctionSignatures::TypeMatchers & children) -> FunctionSignatures::TypeMatcherPtr
        {
            /// A no-argument matcher whose name is given children (e.g. `FixedString(16)`,
            /// `Decimal(10, 2)`, `DateTime64(3)`) is not a matcher invocation but an exact
            /// parameterized type. Return "no match" instead of throwing, so the parser falls
            /// through to exact `DataTypeFactory` parsing and the parameterized type stays
            /// expressible in a signature.
            if (!children.empty())
                return nullptr;
            return captured;
        });
}
}
namespace FunctionSignatures
{
void registerTypeMatchers()
{
    auto & factory = TypeMatcherFactory::instance();

    registerTypeMatcherWithNoArguments<TypeMatcherUnsignedInteger>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherInteger>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNumber>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherUInt>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherInt>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNativeUInt>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNativeInt>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNativeInteger>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherStringOrFixedString>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherEnum>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherEnum8>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherEnum16>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNULL>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherIsNothing>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherBool>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherInterval>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherQBit>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNonEmptyTuple>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherRepresentedByNumber>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherSet>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDateOrDateTime>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherUnambiguouslyRepresentedInContiguousMemoryRegion>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherUnambiguouslyRepresentedInFixedSizeContiguousMemoryRegion>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherAny>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherFloat>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNativeFloat>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNativeNumber>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal32>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal64>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal128>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal256>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDecimal512>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherValueRepresentedByNumber>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherUUID>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherIPv4>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherIPv6>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherString>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherFixedString>(factory);
    /// Map: 0 args matches any Map; (K, V) matches Map(K, V) and captures key/value types.
    factory.registerElement("Map", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr
    {
        if (children.empty())
            return std::make_shared<TypeMatcherMap>();
        return std::make_shared<TypeMatcherMapOf>(children);
    });
    registerTypeMatcherWithNoArguments<TypeMatcherDate>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDate32>(factory);
    /// LowCardinality has both a 0-arg form (matches any LowCardinality type) and a
    /// 1-arg form LowCardinality(X) (matches LowCardinality whose inner type matches X).
    factory.registerElement("LowCardinality", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr
    {
        if (children.empty())
            return std::make_shared<TypeMatcherLowCardinality>();
        return std::make_shared<TypeMatcherLowCardinalityOf>(children);
    });
    registerTypeMatcherWithNoArguments<TypeMatcherJSON>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherNothing>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDynamic>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDateTime>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherDateTime64>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherTime>(factory);
    registerTypeMatcherWithNoArguments<TypeMatcherTime64>(factory);

    factory.registerElement("Array", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherArray>(children); });
    factory.registerElement("Tuple", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherTuple>(children); });
    factory.registerElement("TupleOfSize", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherTupleOfSize>(children); });
    factory.registerElement("MaybeNullable", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherMaybeNullable>(children); });
    factory.registerElement("Not", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherNot>(children); });
    factory.registerElement("Nullable", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr { return std::make_shared<TypeMatcherNullable>(children); });
    factory.registerElement("AggregateFunction", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr
    {
        if (children.empty())
            return std::make_shared<TypeMatcherAggregateFunction>();
        return std::make_shared<TypeMatcherAggregateFunctionOf>(children);
    });
    /// Function: 0 args matches any lambda; (arg_list, return) matches a specific shape.
    /// Here `arg_list` must be a parenthesized matcher list passed as a single child.
    factory.registerElement("Function", [](const TypeMatchers & children) ->FunctionSignatures::TypeMatcherPtr
    {
        if (children.empty())
            return std::make_shared<TypeMatcherFunction>();
        return std::make_shared<TypeMatcherFunctionOf>(children);
    });
}

TypeMatcherPtr makeStringLiteralMatcher(std::string literal)
{
    return std::make_shared<TypeMatcherStringLiteral>(std::move(literal));
}

TypeMatcherPtr makeListMatcher(TypeMatchers children)
{
    return std::make_shared<TypeMatcherList>(std::move(children));
}

TypeMatcherPtr makeEllipsisMarkerMatcher()
{
    return std::make_shared<TypeMatcherEllipsisMarker>();
}

}
}
