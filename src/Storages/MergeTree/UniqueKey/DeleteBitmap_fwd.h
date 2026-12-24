#pragma once

#include <memory>

namespace DB
{

class DeleteBitmap;
using DeleteBitmapPtr = std::shared_ptr<DeleteBitmap>;
using ConstDeleteBitmapPtr = std::shared_ptr<const DeleteBitmap>;

class DeleteBitmapSnapshot;
using DeleteBitmapSnapshotPtr = std::shared_ptr<const DeleteBitmapSnapshot>;

}
