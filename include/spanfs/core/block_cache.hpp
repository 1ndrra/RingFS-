#pragma once
#include <memory>
#include <vector>
#include <list>
#include <unordered_map>
#include <mutex>
#include <string>
#include <cstdint>

namespace spanfs::core {

using CacheBlock = std::shared_ptr<const std::vector<std::byte>>;

class ShardedLruCache {
private:
    struct LRUNode {
        std::string hash;
        // FIX: weak_ptr prevents the cache from holding cyclic memory
        std::weak_ptr<const std::vector<std::byte>> data;
        size_t size_bytes;
    };

    struct CacheShard {
        std::mutex mtx;
        size_t max_bytes;
        size_t current_bytes{0};

        std::list<LRUNode> lru_list;
        std::unordered_map<std::string, std::list<LRUNode>::iterator> index;
        
        explicit CacheShard(size_t max) : max_bytes(max) {}
    };

    static constexpr size_t NUM_SHARDS = 64;
    std::vector<std::unique_ptr<CacheShard>> shards;

    inline size_t get_shard_idx(const std::string& hash) const {
        return std::hash<std::string>{}(hash) % NUM_SHARDS;
    }

public:
    explicit ShardedLruCache(size_t total_capacity_bytes) {
        size_t bytes_per_shard = total_capacity_bytes / NUM_SHARDS;
        for (size_t i = 0; i < NUM_SHARDS; ++i) {
            shards.push_back(std::make_unique<CacheShard>(bytes_per_shard));
        }
    }

    CacheBlock get(const std::string& hash) {
        auto& shard = shards[get_shard_idx(hash)];
        std::lock_guard<std::mutex> lock(shard->mtx);

        auto it = shard->index.find(hash);
        if (it == shard->index.end()) return nullptr;

        // Safely promote weak_ptr. If gRPC stream finished and it expired, clean up.
        CacheBlock block = it->second->data.lock();
        if (!block) {
            shard->current_bytes -= it->second->size_bytes;
            shard->lru_list.erase(it->second);
            shard->index.erase(it);
            return nullptr;
        }

        // O(1) eviction update
        shard->lru_list.splice(shard->lru_list.begin(), shard->lru_list, it->second);
        return block;
    }
    
    // (put() logic follows standard LRU eviction mapping)
};

} // namespace spanfs::core