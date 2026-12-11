#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUTypes.cuh>

#include <utility>

namespace DB::GPU
{

/// A value that work queued on a stream of the device makes ready: it is there once the device has done what was queued
/// before `ready` was recorded. Its owner waits for it on the device, by `waitOn`, or on the host, by `get`.
template <typename T>
class GPUFuture
{
public:
    GPUFuture(T value_, cuda::event ready_)
        : value(std::move(value_))
        , ready(std::move(ready_))
    {
    }

    /// The value, for the work queued on `stream` from now on, which waits for it on the device; the host does not wait.
    T waitOn(cuda::stream_ref stream) &&
    {
        checkCudaCall("Cannot make a stream wait for a value of the device", [&] { stream.wait(ready); });
        return std::move(value);
    }

    /// The value once it is ready, waiting for it on the host.
    T get() &&
    {
        checkCudaCall("Cannot wait for a value of the device", [&] { ready.sync(); });
        return std::move(value);
    }

private:
    T value;
    cuda::event ready;
};

/// The producer side of `GPUFuture`: a value that work queued on `stream` makes. The producer fills it while it queues
/// that work, and `fulfill` hands it over as a future, ready once the device has done the work queued until then.
template <typename T>
class GPUPromise
{
public:
    GPUPromise(T value_, cuda::stream_ref stream_)
        : promised(std::move(value_))
        , stream(stream_)
    {
    }

    T & value() { return promised; }

    GPUFuture<T> fulfill() &&
    {
        /// Before the value moves: if recording throws, the value, which the device may still fill, stays with the promise.
        cuda::event ready = checkCudaCall("Cannot mark a point in a stream of the device", [&] { return cuda::event(stream); });
        return GPUFuture<T>(std::move(promised), std::move(ready));
    }

private:
    T promised;
    const cuda::stream_ref stream;
};

}

#endif
