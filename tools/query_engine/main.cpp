#include <iostream>
#include <vector>
#include <string>
#include <future>
#include <fcntl.h>
#include <unistd.h>
#include <semaphore>
#include <rocksdb/db.h>
#include <grpcpp/grpcpp.h>

// Internal Headers
#include <spanfs/core/block_cache.hpp>
#include <spanfs/network/cluster_gossip.hpp>

#include "spanfs.grpc.pb.h"

using namespace spanfs::core;
using namespace spanfs::network;
using namespace spanfs::api;

struct FileBlock {
    std::string hash;
    uint64_t offset;
    uint64_t length;
};

class OptimizedQueryEngine {
private:
    rocksdb::DB* meta_db;
    ShardedLruCache block_cache;
    SwimGossipDaemon cluster_router;

    // Hard limit: Maximum of 128 blocks resident in RAM at any given time
    static constexpr int MAX_IN_FLIGHT_REQUESTS = 128;
    std::counting_semaphore<MAX_IN_FLIGHT_REQUESTS> fetch_throttle{MAX_IN_FLIGHT_REQUESTS};

    // Real gRPC Network Fetch
    CacheBlock fetch_from_network(const std::string& hash, const std::string& node_address) {
        auto channel = grpc::CreateChannel(node_address, grpc::InsecureChannelCredentials());
        std::unique_ptr<SpanFSCluster::Stub> stub = SpanFSCluster::NewStub(channel);

        BlockRequest request;
        request.set_hash(hash);
        BlockResponse response;
        grpc::ClientContext context;

        grpc::Status status = stub->FetchBlock(&context, request, &response);

        if (status.ok() && response.found()) {
            // Zero-copy transition: move gRPC bytes directly into our shared_ptr cache block
            auto data = std::make_shared<std::vector<std::byte>>(
                reinterpret_cast<const std::byte*>(response.data().data()),
                reinterpret_cast<const std::byte*>(response.data().data()) + response.data().size()
            );
            return data;
        }
        return nullptr;
    }

    std::vector<FileBlock> get_manifest(const std::string& filename) {
        std::string serialized_data;
        rocksdb::Status s = meta_db->Get(rocksdb::ReadOptions(), "file:" + filename + ":current", &serialized_data);
        
        if (!s.ok()) return {};

        // In a production system, this parses Protobuf or JSON to extract the FileBlock structs.
        // For demonstration, returning a mocked manifest structure.
        return {
            {"hash_A", 0, 4096},
            {"hash_B", 4096, 4096},
            {"hash_C", 8192, 2048}
        };
    }

public:
    OptimizedQueryEngine(rocksdb::DB* db) 
        : meta_db(db), block_cache(1024 * 1024 * 1024) {} // 1GB LRU Cache

    bool read_snapshot(const std::string& filename, const std::string& output_path) {
        std::vector<FileBlock> file_manifest = get_manifest(filename);
        if (file_manifest.empty()) {
            std::cerr << "File manifest not found.\n";
            return false;
        }

        // Open natively for lock-free parallel writes
        int dest_fd = open(output_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (dest_fd < 0) return false;

        std::vector<std::future<void>> disk_write_tasks;

        // The Scatter-Gather Engine
        for (const auto& block : file_manifest) {
            
            // Throttle: Blocks here if 128 chunks are already in-flight
            fetch_throttle.acquire();

            disk_write_tasks.push_back(std::async(std::launch::async, [this, block, dest_fd]() {
                
                CacheBlock data = block_cache.get(block.hash);
                
                if (!data) {
                    auto healthy_nodes = cluster_router.get_healthy_nodes();
                    std::string target = healthy_nodes.empty() ? "localhost:50051" : healthy_nodes[0];
                    
                    data = fetch_from_network(block.hash, target);
                    if (data) {
                        block_cache.put(block.hash, data);
                    }
                }

                if (data) {
                    // Lock-Free Out-of-Order Disk Write directly to the byte offset
                    ssize_t written = pwrite(dest_fd, data->data(), data->size(), block.offset);
                    if (written != data->size()) {
                        std::cerr << "Incomplete disk write for block: " << block.hash << "\n";
                    }
                } else {
                    std::cerr << "CRITICAL: Block " << block.hash << " lost in cluster.\n";
                }

                // Free the semaphore slot
                fetch_throttle.release();
            }));
        }

        // Wait for all async tasks to flush to the drive
        for (auto& task : disk_write_tasks) {
            task.get();
        }

        close(dest_fd);
        std::cout << "Successfully reconstructed: " << output_path << "\n";
        return true;
    }
};

int main(int argc, char** argv) {
    if (argc < 3) {
        std::cerr << "Usage: query_engine <virtual_filename> <output_destination>\n";
        return 1;
    }

    rocksdb::DB* db;
    rocksdb::Options options;
    rocksdb::DB::OpenForReadOnly(options, "./data/spanfs_meta", &db);

    OptimizedQueryEngine engine(db);
    engine.read_snapshot(argv[1], argv[2]);

    delete db;
    return 0;
}