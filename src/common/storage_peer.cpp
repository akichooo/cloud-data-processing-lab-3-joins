#include "common/storage.h"

#include "common/networking.h"
#include "common/protocol.h"

#include <atomic>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace cbdp {
namespace fs = std::filesystem;

// Producer mirrors LocalDirStorage's on-disk layout (same serialize_counts
// for file + wire). Consumer reads its own partials locally and TCP-fetches
// the rest via SHARD_REQUEST → SHARD_RESPONSE.
//
// SHARD_REQUEST payload (extended for Lab 3 to carry subdir):
//   [subdir_len: u32][subdir bytes][shard_id: u32]

namespace {

void append_u32(std::vector<uint8_t>& buf, uint32_t v) {
    buf.push_back(static_cast<uint8_t>((v >> 24) & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >> 16) & 0xFF));
    buf.push_back(static_cast<uint8_t>((v >>  8) & 0xFF));
    buf.push_back(static_cast<uint8_t>((v      ) & 0xFF));
}

uint32_t read_u32(const uint8_t*& p) {
    uint32_t v = (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) |
                 (uint32_t(p[2]) << 8)  |  uint32_t(p[3]);
    p += 4;
    return v;
}

std::vector<uint8_t> encode_request(const std::string& subdir, int shard_id) {
    std::vector<uint8_t> buf;
    append_u32(buf, static_cast<uint32_t>(subdir.size()));
    buf.insert(buf.end(), subdir.begin(), subdir.end());
    append_u32(buf, static_cast<uint32_t>(shard_id));
    return wrap_message(MessageType::SHARD_REQUEST, buf);
}

std::pair<std::string, int> decode_request(const std::vector<uint8_t>& payload) {
    const uint8_t* p = payload.data();
    uint32_t subdir_len = read_u32(p);
    std::string subdir(reinterpret_cast<const char*>(p), subdir_len);
    p += subdir_len;
    int shard_id = static_cast<int>(read_u32(p));
    return {std::move(subdir), shard_id};
}

}  // namespace

struct PeerExchange::Impl {
    std::string self_id;
    std::string cache_dir;
    uint16_t requested_port;

    std::vector<PeerAddr> peers;

    std::unique_ptr<Server> server;
    std::thread server_thread;
    std::atomic<bool> stopping{false};
    uint16_t bound_port = 0;

    std::string shard_dir(const std::string& subdir, int shard_id) const {
        std::ostringstream ss;
        ss << cache_dir << '/' << subdir
           << "/shard_" << std::setw(4) << std::setfill('0') << shard_id;
        return ss.str();
    }

    std::string local_shard_file(const std::string& subdir, int shard_id) const {
        return shard_dir(subdir, shard_id) + '/' + self_id + ".dat";
    }

    std::unordered_map<std::string, uint64_t>
    read_local_partial(const std::string& subdir, int shard_id) const {
        auto path = local_shard_file(subdir, shard_id);
        std::ifstream in(path, std::ios::binary);
        if (!in) return {};
        std::vector<uint8_t> data(
            (std::istreambuf_iterator<char>(in)),
             std::istreambuf_iterator<char>());
        return deserialize_counts(data);
    }

    // ---- Shuffle server (one thread per accepted connection) ----

    void handle_peer_connection(Connection conn) {
        try {
            while (true) {
                auto msg = conn.recv_message();
                if (!msg) return;
                if (msg->type != MessageType::SHARD_REQUEST) return;

                auto [subdir, shard_id] = decode_request(msg->payload);
                auto partial = read_local_partial(subdir, shard_id);
                auto payload = serialize_counts(partial);
                conn.send_message(
                    wrap_message(MessageType::SHARD_RESPONSE, payload));
            }
        } catch (const std::exception& e) {
            std::cerr << '[' << self_id << "] peer-server: " << e.what() << '\n';
        }
    }

    void server_loop() {
        while (!stopping.load()) {
            try {
                Connection conn = server->accept_connection();
                std::thread(&Impl::handle_peer_connection,
                            this, std::move(conn)).detach();
            } catch (const std::exception&) {
                if (stopping.load()) return;
                throw;
            }
        }
    }

    // ---- Consumer side ----

    std::unordered_map<std::string, uint64_t>
    pull_remote_partial(const PeerAddr& peer,
                        const std::string& subdir, int shard_id) const {
        auto conn = connect_to(peer.host, peer.port);
        conn.send_message(encode_request(subdir, shard_id));

        auto resp = conn.recv_message();
        if (!resp) {
            throw std::runtime_error("peer " + peer.worker_id +
                                     " closed before SHARD_RESPONSE");
        }
        if (resp->type != MessageType::SHARD_RESPONSE) {
            throw std::runtime_error("peer " + peer.worker_id +
                                     " sent unexpected message type");
        }
        return deserialize_counts(resp->payload);
    }
};

// ----- PeerExchange public API -----

PeerExchange::PeerExchange(std::string self_id,
                           std::string local_cache_dir,
                           uint16_t peer_port)
    : impl_(std::make_unique<Impl>()) {
    impl_->self_id = std::move(self_id);
    impl_->cache_dir = std::move(local_cache_dir);
    impl_->requested_port = peer_port;
    fs::create_directories(impl_->cache_dir);
}

PeerExchange::~PeerExchange() {
    stop_server();
}

void PeerExchange::start_server() {
    if (impl_->server) return;
    impl_->server = std::make_unique<Server>(impl_->requested_port);
    impl_->bound_port = impl_->server->port();
    impl_->stopping.store(false);
    impl_->server_thread = std::thread(&Impl::server_loop, impl_.get());
}

void PeerExchange::stop_server() {
    if (!impl_->server) return;
    impl_->stopping.store(true);
    impl_->server.reset();
    if (impl_->server_thread.joinable()) {
        try {
            auto c = connect_to("127.0.0.1", impl_->bound_port);
            (void)c;
        } catch (...) {
            // Listener is already gone, fine.
        }
        impl_->server_thread.join();
    }
}

void PeerExchange::set_peers(const std::vector<PeerAddr>& peers) {
    impl_->peers = peers;
}

uint16_t PeerExchange::bound_port() const {
    return impl_->bound_port;
}

void PeerExchange::write_shard(
    const std::string& subdir, int shard_id, const std::string& worker_id,
    const std::unordered_map<std::string, uint64_t>& counts) {
    if (worker_id != impl_->self_id) {
        throw std::runtime_error("PeerExchange::write_shard: worker_id " +
                                 worker_id + " != self " + impl_->self_id);
    }
    auto dir = impl_->shard_dir(subdir, shard_id);
    fs::create_directories(dir);

    auto data = serialize_counts(counts);
    auto path = impl_->local_shard_file(subdir, shard_id);
    auto tmp = path + ".tmp";
    {
        std::ofstream out(tmp, std::ios::binary);
        if (!out) throw std::runtime_error("failed to open " + tmp);
        out.write(reinterpret_cast<const char*>(data.data()),
                  static_cast<std::streamsize>(data.size()));
    }
    fs::rename(tmp, path);
}

std::vector<std::unordered_map<std::string, uint64_t>>
PeerExchange::read_shard(const std::string& subdir, int shard_id) {
    std::vector<std::unordered_map<std::string, uint64_t>> partials;

    // Self.
    auto local = impl_->read_local_partial(subdir, shard_id);
    if (!local.empty()) partials.push_back(std::move(local));

    // Peers.
    for (const auto& peer : impl_->peers) {
        if (peer.worker_id == impl_->self_id) continue;
        try {
            auto p = impl_->pull_remote_partial(peer, subdir, shard_id);
            if (!p.empty()) partials.push_back(std::move(p));
        } catch (const std::exception& e) {
            std::cerr << '[' << impl_->self_id << "] failed to pull " << subdir
                      << "/shard_" << shard_id << " from " << peer.worker_id
                      << ": " << e.what() << '\n';
        }
    }
    return partials;
}

void PeerExchange::clear() {
    if (fs::exists(impl_->cache_dir)) fs::remove_all(impl_->cache_dir);
    fs::create_directories(impl_->cache_dir);
}

}  // namespace cbdp
