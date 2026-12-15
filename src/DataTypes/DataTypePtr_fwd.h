#pragma once

#include <Common/MakeIntrusive.h>

#include <boost/smart_ptr/intrusive_ptr.hpp>

namespace DB
{

class IDataType;

void intrusive_ptr_add_ref(const IDataType * p) noexcept;
void intrusive_ptr_release(const IDataType * p) noexcept;

using DataTypePtr = boost::intrusive_ptr<const IDataType>;

}
