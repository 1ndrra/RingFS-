#include <spanfs/core/block_allocator.hpp>
#include <stdexcept>
#include <cstdlib>

namespace spanfs::core {

AlignedBlockAllocator::AlignedBlockAllocator(size_t size_in_bytes) {
    size_t total_size = (size_in_bytes + ALIGNMENT - 1) & ~(ALIGNMENT - 1);
    total_blocks = total_size / ALIGNMENT;
    block_in_use = std::make_unique<std::atomic_flag[]>(total_blocks);

    if (posix_memalign(&memory_slab, ALIGNMENT, total_size) != 0) {
        throw std::runtime_error("Failed to allocate aligned memory slab");
    }

    iov.iov_base = memory_slab;
    iov.iov_len = total_size;
}

AlignedBlockAllocator::~AlignedBlockAllocator() {
    free(memory_slab);
}

void AlignedBlockAllocator::register_with_ring(struct io_uring* ring) {
    if (io_uring_register_buffers(ring, &iov, 1) < 0) {
        throw std::runtime_error("Failed to register buffers with io_uring");
    }
}

int AlignedBlockAllocator::acquire_block_index() {
    for (size_t i = 0; i < total_blocks; ++i) {
        if (!block_in_use[i].test_and_set(std::memory_order_acquire)) {
            return static_cast<int>(i);
        }
    }
    return -1; // OOM
}

void AlignedBlockAllocator::release_block_index(int index) {
    if (index >= 0 && index < total_blocks) {
        block_in_use[index].clear(std::memory_order_release);
    }
}

std::span<std::byte> AlignedBlockAllocator::get_block_view(int index) {
    std::byte* base = static_cast<std::byte*>(memory_slab);
    return std::span<std::byte>(base + (index * ALIGNMENT), ALIGNMENT);
}

} // namespace spanfs::core