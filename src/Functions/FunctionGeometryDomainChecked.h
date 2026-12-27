#pragma once

#include <Functions/IFunction.h>

namespace DB
{

/** Base of the geometry functions that state the domain of their arguments during analysis.
  *
  * The geometry kinds are not expressible in `getSignatureString`, so such a function checks them in its
  * `getReturnTypeImpl(const DataTypes &)`. The `IFunction` default answers the column arguments from the
  * signature instead of forwarding them there, which would skip the check, so this base forwards them once
  * for all of them.
  */
class FunctionGeometryDomainChecked : public IFunction
{
public:
    /// Declaring the overload below would hide the `DataTypes` one from the lookup in this class.
    using IFunction::getReturnTypeImpl;

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const final
    {
        DataTypes argument_types(arguments.size());
        for (size_t i = 0; i < arguments.size(); ++i)
            argument_types[i] = arguments[i].type;

        return getReturnTypeImpl(argument_types);
    }
};

}
