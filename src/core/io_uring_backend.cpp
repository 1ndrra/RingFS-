#include <spanfs/core/io_uring_backend.hpp>
#include <spanfs/core/block_allocator.hpp>
#include <spanfs/core/storage_pipeline.hpp>
#include <fcntl.h>
#include <unistd.h>
#include <iostream>
#include <stdexcept>

namespace spanfs::core {

IoUringStorageEngine::IoUringStorageEngine(const std::string& filepath, 
                                           AlignedBlockAllocator* alloc, 
                                           rocksdb::TransactionDB* db) 
    : allocator(alloc), txn_db(db) {
    
    // Strict O_DIRECT enforcement. If this fails, the OS is intercepting our memory.
    data_fd = open(filepath.c_str(), O_RDWR | O_CREAT | O_DIRECT, 0644);
    if (data_fd < 0) {
        throw std::runtime_error("Failed to open data file with O_DIRECT. Ensure filesystem support.");
    }

    if (io_uring_queue_init(QUEUE_DEPTH, &ring, 0) < 0) {
        close(data_fd);
        throw std::runtime_error("Failed to initialize io_uring ring");
    }

    // Start the hardware completion watcher
    poll_thread = std::jthread([this](std::stop_token stoken) {
        this->poll_completions(stoken);
    });
}

IoUringStorageEngine::~IoUringStorageEngine() {
    poll_thread.request_stop(); // Safely wind down the background thread
    io_uring_queue_exit(&ring);
    close(data_fd);
}

bool IoUringStorageEngine::submit_write(std::span<const std::byte> data_chunk, int buffer_index, const std::string& hash) {
    struct io_uring_sqe *sqe = io_uring_get_sqe(&ring);
    if (!sqe) return false; // Queue is full (though the semaphore should prevent this)

    // Force strict 4KB alignment to prevent EINVAL from O_DIRECT
    uint64_t aligned_size = (data_chunk.size() + 4095) & ~4095;
    uint64_t write_offset = current_offset.fetch_add(aligned_size, std::memory_order_relaxed);

    // Create the context that will survive the async jump
    WriteRequest* req_context = new WriteRequest{buffer_index, hash};

    // Use _fixed because the memory slab is already pinned in the kernel
    io_uring_prep_write_fixed(sqe, data_fd, data_chunk.data(), aligned_size, write_offset, buffer_index);
    io_uring_sqe_set_data(sqe, req_context);

    io_uring_submit(&ring);
    return true;
}

void IoUringStorageEngine::poll_completions(std::stop_token stoken) {
    struct __kernel_timespec ts;
    ts.tv_sec = 0;
    ts.tv_nsec = 10000000; // 10ms timeout to allow stop_token checking

    while (!stoken.stop_requested()) {
        struct io_uring_cqe *cqe;
        
        // Wait for hardware interrupts
        int ret = io_uring_wait_cqe_timeout(&ring, &cqe, &ts);
        if (ret == -ETIME) continue; // Just a timeout, loop again and check stop_token
        if (ret < 0) {
            std::cerr << "Fatal io_uring wait error: " << ret << "\n";
            break; 
        }

        struct io_uring_cqe *cqes[QUEUE_DEPTH];
        unsigned count = io_uring_peek_batch_cqe(&ring, cqes, QUEUE_DEPTH);

        for (unsigned i = 0; i < count; ++i) {
            WriteRequest* req = static_cast<WriteRequest*>(io_uring_cqe_get_data(cqes[i]));
            
            if (cqes[i]->res < 0) {
                std::cerr << "Hardware write failed for hash " << req->hash << " Code: " << cqes[i]->res << "\n";
                // Rollback RocksDB PENDING state on failure
                txn_db->Delete(rocksdb::WriteOptions(), req->hash);
            } else {
                // THE CRITICAL SUCCESS PATH
                // 1. Finalize the Two-Phase Commit in RocksDB
                txn_db->Put(rocksdb::WriteOptions(), req->hash, "COMMITTED");
            }

            // 2. Return the 4KB memory sector back to the Lock-Free Allocator
            allocator->release_block_index(req->block_idx);

            // 3. Signal the gRPC Network layer to ingest the next block
            if (pipeline_ref) {
                pipeline_ref->release_backpressure();
            }

            // Free the context object
            delete req;
        }

        // Advance the kernel ring buffer to clear the processed events
        io_uring_cq_advance(&ring, count);
    }
}

} // namespace spanfs::core