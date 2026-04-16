#pragma once
#include <spanfs/core/block_allocator.hpp>
#include <rocksdb/utilities/transaction_db.h>
#include <semaphore>
#include <span>
#include <string>

namespace spanfs::core {

// Forward declare backend
class IoUringStorageEngine;
class ContentDefinedChunker;

class StoragePipeline {
private:
    rocksdb::TransactionDB* txn_db;
    IoUringStorageEngine* disk_engine;
    AlignedBlockAllocator* allocator;

    // FIX: Backpressure matching SQ depth to prevent dropping writes
    std::counting_semaphore<256> sq_backpressure{256}; 

public:
    StoragePipeline(rocksdb::TransactionDB* db, IoUringStorageEngine* disk, AlignedBlockAllocator* alloc);
    bool ingest_chunk(const std::string& file_id, std::span<const std::byte> chunk);
    void release_backpressure(); // Called by the disk engine's CQE polling thread
};

} // namespace spanfs::core