#pragma once
#ifdef KYTE_BLOB_DATA_CLIENT
#include "client/cooperative_condition.h"
namespace kytestore::blob {
using BlobCondition = client::CooperativeCondition;
}
#else
#include <condition_variable>
namespace kytestore::blob {
using BlobCondition = std::condition_variable;
}
#endif
