#pragma once
#include <string>
#include <vector>
#include <unordered_map>
#include <shared_mutex>
#include <thread>
#include <chrono>

namespace spanfs::network {

enum class NodeState { ALIVE, SUSPECT, DEAD };

struct PeerNode {
    std::string ip_address;
    uint16_t port;
    NodeState state;
    std::chrono::steady_clock::time_point last_seen;
    uint64_t incarnation_number;
};

class SwimGossipDaemon {
private:
    mutable std::shared_mutex peer_mutex;
    std::unordered_map<std::string, PeerNode> peer_list;
    std::vector<std::string> active_peer_indices; // FIX: Sync'd array for O(1) routing
    std::jthread gossip_thread;

public:
    SwimGossipDaemon();
    std::vector<std::string> get_healthy_nodes() const;

private:
    void run_swim_protocol(std::stop_token stoken);
    std::string select_random_peer(std::mt19937& rng);
};

} // namespace spanfs::network