#pragma once
#include <liburing.h>
#include <string>
#include <span>
#include <atomic>
#include <thread>
#include <rocksdb/utilities/transaction_db.h>

namespace spanfs::core {

// Forward declarations to avoid circular dependencies
class AlignedBlockAllocator;
class StoragePipeline;

class IoUringStorageEngine {
private:
    struct io_uring ring;
    int data_fd;
    std::atomic<uint64_t> current_offset{0};
    
    // The Connected Architecture Pieces
    AlignedBlockAllocator* allocator;
    rocksdb::TransactionDB* txn_db;
    StoragePipeline* pipeline_ref = nullptr; 

    std::jthread poll_thread;
    static constexpr unsigned QUEUE_DEPTH = 256;

    // The context object we pass to the Linux Kernel
    struct WriteRequest {
        int block_idx;
        std::string hash;
    };

    // The background event loop that handles hardware interrupts
    void poll_completions(std::stop_token stoken);

public:
    IoUringStorageEngine(const std::string& filepath, 
                         AlignedBlockAllocator* alloc, 
                         rocksdb::TransactionDB* db);
    ~IoUringStorageEngine();

    // Deferred injection to resolve the circular dependency with StoragePipeline
    void bind_pipeline(StoragePipeline* p) { pipeline_ref = p; }

    // The high-speed ingress method
    bool submit_write(std::span<const std::byte> data_chunk, int buffer_index, const std::string& hash);
};

} // namespace spanfs::core