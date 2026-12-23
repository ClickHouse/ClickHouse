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

    /// With a `Dynamic` argument the resolver builds `FunctionBaseDynamicAdaptor`, which executes the
    /// function per variant and keeps only a type from here, so nothing else of the call is checked
    /// during analysis. Running the check of the derived function refuses a call whose arguments are
    /// already known to be outside its domain, instead of letting it reach a row that may never come.
    [[nodiscard]] DataTypePtr getReturnTypeForDefaultImplementationForDynamic(const DataTypes & arguments) const final
    {
        (void)getReturnTypeImpl(arguments);

        return IFunction::getReturnTypeForDefaultImplementationForDynamic(arguments);
    }
};

}
