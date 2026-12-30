#include <Common/FieldVisitorScale.h>
#include <base/sanitizer_defs.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

FieldVisitorScale::FieldVisitorScale(Int64 rhs_) : rhs(rhs_) {}

// Multiply through unsigned to get well-defined wraparound (FillingRow::doLongJump relies on it to detect overflow).
void NO_SANITIZE_UNSIGNED_OVERFLOW FieldVisitorScale::operator() (Int64 & x) const { reinterpret_cast<UInt64 &>(x) *= static_cast<UInt64>(rhs); }
void NO_SANITIZE_UNSIGNED_OVERFLOW FieldVisitorScale::operator() (UInt64 & x) const { x *= static_cast<UInt64>(rhs); }
void FieldVisitorScale::operator() (Float64 & x) const { x *= static_cast<Float64>(rhs); }
void FieldVisitorScale::operator() (Null &) const { /*Do not scale anything*/ }

void FieldVisitorScale::operator() (String &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Strings"); }
void FieldVisitorScale::operator() (Array &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Arrays"); }
void FieldVisitorScale::operator() (Tuple &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Tuples"); }
void FieldVisitorScale::operator() (Map &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Maps"); }
void FieldVisitorScale::operator() (Object &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Objects"); }
void FieldVisitorScale::operator() (ObjectWithSource &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Objects"); }
void FieldVisitorScale::operator() (UUID &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale UUIDs"); }
void FieldVisitorScale::operator() (IPv4 &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale IPv4s"); }
void FieldVisitorScale::operator() (IPv6 &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale IPv6s"); }
void FieldVisitorScale::operator() (CustomType & x) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale custom type {}", x.getTypeName()); }
void FieldVisitorScale::operator() (NumberLiteral &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale NumberLiterals"); }
void FieldVisitorScale::operator() (AggregateFunctionStateData &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale AggregateFunctionStates"); }
void FieldVisitorScale::operator() (bool &) const { throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot scale Bools"); }

}
