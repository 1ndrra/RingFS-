#include <spanfs/network/cluster_gossip.hpp>
#include <random>

namespace spanfs::network {

SwimGossipDaemon::SwimGossipDaemon() {
    gossip_thread = std::jthread([this](std::stop_token stoken) {
        this->run_swim_protocol(stoken);
    });
}

std::vector<std::string> SwimGossipDaemon::get_healthy_nodes() const {
    std::shared_lock<std::shared_mutex> read_lock(peer_mutex);
    std::vector<std::string> healthy;
    for (const auto& id : active_peer_indices) {
        healthy.push_back(id);
    }
    return healthy;
}

std::string SwimGossipDaemon::select_random_peer(std::mt19937& rng) {
    std::shared_lock<std::shared_mutex> read_lock(peer_mutex);
    if (active_peer_indices.empty()) return "";
    
    // FIX: O(1) mathematical selection instead of O(N) hash map traversal
    size_t random_idx = rng() % active_peer_indices.size();
    return active_peer_indices[random_idx];
}

void SwimGossipDaemon::run_swim_protocol(std::stop_token stoken) {
    std::mt19937 rng(std::random_device{}());
    while (!stoken.stop_requested()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        std::string target = select_random_peer(rng);
        // (Protocol ping/suspicion logic executes here)
    }
}

} // namespace spanfs::network