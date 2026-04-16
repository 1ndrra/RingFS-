#include <spanfs/core/storage_pipeline.hpp>
#include <spanfs/core/io_uring_backend.hpp> // (Implementation assumed based on earlier steps)
#include <blake3.h>
#include <cstring>

namespace spanfs::core {

StoragePipeline::StoragePipeline(rocksdb::TransactionDB* db, IoUringStorageEngine* disk, AlignedBlockAllocator* alloc)
    : txn_db(db), disk_engine(disk), allocator(alloc) {}

void StoragePipeline::release_backpressure() {
    sq_backpressure.release();
}

bool StoragePipeline::ingest_chunk(const std::string& file_id, std::span<const std::byte> chunk) {
    // 1. Hash the chunk
    blake3_hasher hasher;
    blake3_hasher_init(&hasher);
    blake3_hasher_update(&hasher, chunk.data(), chunk.size());
    uint8_t output[BLAKE3_OUT_LEN];
    blake3_hasher_finalize(&hasher, output, BLAKE3_OUT_LEN);
    std::string hash(reinterpret_cast<char*>(output), BLAKE3_OUT_LEN);

    // FIX: Optimistic Concurrency to prevent TOCTOU Dedupe Race
    rocksdb::WriteOptions write_options;
    rocksdb::ReadOptions read_options;
    rocksdb::Transaction* txn = txn_db->BeginTransaction(write_options);
    
    std::string existing_status;
    rocksdb::Status s = txn->GetForUpdate(read_options, hash, &existing_status);

    if (s.ok() && (existing_status == "COMMITTED" || existing_status == "PENDING")) {
        txn->Rollback();
        delete txn;
        return true; // Deduplication Hit! Safely drop the write.
    }

    // Phase 1: Tentative Log (Write-Ahead)
    txn->Put(hash, "PENDING");
    txn->Commit();
    delete txn;

    // Phase 2: Hardware I/O preparation
    int block_idx = allocator->acquire_block_index();
    if (block_idx == -1) return false;

    auto buffer = allocator->get_block_view(block_idx);
    std::memcpy(buffer.data(), chunk.data(), chunk.size());

    uint64_t physical_write_size = (chunk.size() + 4095) & ~4095;
    std::span<const std::byte> io_view(buffer.data(), physical_write_size);
    
    // FIX: Throttle ingestion if NVMe/io_uring is overwhelmed
    sq_backpressure.acquire(); 
    
    // (Submit to hardware. The background polling thread will mark COMMITTED in RocksDB)
    if (!disk_engine->submit_write(buffer, block_idx, hash)) {
        sq_backpressure.release();
        allocator->release_block_index(block_idx);
        return false;
    }

    return true;
}

} 