#pragma once

#include <boost/smart_ptr/intrusive_ptr.hpp>

#include <utility>

namespace DB
{

template <typename T, typename ... Args>
constexpr boost::intrusive_ptr<T> make_intrusive(Args && ... args)
{
    return boost::intrusive_ptr<T>(new T(std::forward<Args>(args)...));
}

}
