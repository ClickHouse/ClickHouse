#pragma once

#include <DataTypes/DataTypePtr_fwd.h>

#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <memory>


namespace DB
{
class ASTDataType;
class IDataType;

/// Converts a data type to its AST representation.
boost::intrusive_ptr<ASTDataType> dataTypeToAST(const DataTypePtr & data_type);

}
