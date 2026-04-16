#pragma once
#include <liburing.h>
#include <vector>
#include <span>
#include <atomic>
#include <cstdint>

namespace spanfs::core {

class AlignedBlockAllocator {
private:
    static constexpr size_t ALIGNMENT = 4096;
    static constexpr stze_t MAX_SLOT_SIZE = 8192;
    void* memory_slab = nullptr;
    size_t total_blocks;
    struct iovec iov;
    std::unique_ptr<std::atomic_flag[]> block_in_use; // FIX: Lock-free concurrency

public:
    explicit AlignedBlockAllocator(size_t size_in_bytes);
    ~AlignedBlockAllocator();

    void register_with_ring(struct io_uring* ring);
    int acquire_block_index();
    void release_block_index(int index);
    std::span<std::byte> get_block_view(int index){
        std::byte* base = static_cast<std::byte*>(memory_slab);
        // We now hand out an 8KB safe-zone for the memcpy
        return std::span<std::byte>(base + (index * MAX_SLOT_SIZE), MAX_SLOT_SIZE);
    }
};

} 