#pragma once

// Shared data types used by the wire, storage and server code. Keep
// handles, the native client and protocol adapters out of this boundary.
#include "neofs/sdk/batch.h"
#include "neofs/sdk/directory.h"
#include "neofs/sdk/file.h"
#include "neofs/sdk/statistics.h"

namespace neofs {
using sdk::BatchResult;
using sdk::ClientSettings;
using sdk::DirectoryHash;
using sdk::Entry;
using sdk::FileAccess;
using sdk::FileInput;
using sdk::FilesystemInfo;
using sdk::Inode;
using sdk::kDefaultReplication;
using sdk::kDefaultRpcMergeFileSizeUpperLimit;
using sdk::kFileLeaseMs;
using sdk::kMaxBatch;
using sdk::kMaxFileBytes;
using sdk::kMaxIngestRpcBytes;
using sdk::kMaxIngestRpcFiles;
using sdk::kMaxList;
using sdk::kMaxLookupRpcItems;
using sdk::kMaxRangeBytes;
using sdk::kMaxReadBatch;
using sdk::kMaxReadRpcItems;
using sdk::kMaxRpcMergeFileSizeUpperLimit;
using sdk::kTimeUnavailable;
using sdk::OpenOptions;
using sdk::Options;
using sdk::ResourceLimits;
using sdk::SetProcessLimits;
using sdk::Stats;
using sdk::Status;
}  // namespace neofs
