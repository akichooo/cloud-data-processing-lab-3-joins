#pragma once

#include "common/protocol.h"

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

namespace cbdp {

// Same shape as Lab 2. write_shard publishes one partial per
// (subdir, shard_id, worker_id); read_shard returns every partial for a
// (subdir, shard_id) tuple. Two backends — local (shared FS) and peer
// (TCP, shared-nothing). Lab 3 uses subdirs "left" and "right".

class Storage {
public:
    virtual ~Storage() = default;

    virtual void write_shard(
        const std::string& subdir, int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) = 0;

    // Returns one map per contributing worker (own partial included).
    virtual std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(const std::string& subdir, int shard_id) = 0;

    virtual void clear() = 0;
};

// Shared-filesystem backend (Lab 2 default).
class LocalDirStorage : public Storage {
public:
    explicit LocalDirStorage(const std::string& base_path);

    void write_shard(
        const std::string& subdir, int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) override;

    std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(const std::string& subdir, int shard_id) override;

    void clear() override;

    const std::string& base_path() const { return base_path_; }

private:
    std::string base_path_;
    std::string shard_dir(const std::string& subdir, int shard_id) const;
    std::string shard_file(const std::string& subdir, int shard_id,
                           const std::string& worker_id) const;
};

// Shared-nothing TCP backend. Each worker caches its partials locally
// and serves them on `peer_port` to siblings (SHARD_REQUEST →
// SHARD_RESPONSE). Call start_server() before PARTITION_DONE and
// set_peers() before read_shard().
class PeerExchange : public Storage {
public:
    PeerExchange(std::string self_id,
                 std::string local_cache_dir,
                 uint16_t peer_port);
    ~PeerExchange() override;

    PeerExchange(const PeerExchange&) = delete;
    PeerExchange& operator=(const PeerExchange&) = delete;

    void start_server();
    void stop_server();
    void set_peers(const std::vector<PeerAddr>& peers);
    uint16_t bound_port() const;

    void write_shard(
        const std::string& subdir, int shard_id, const std::string& worker_id,
        const std::unordered_map<std::string, uint64_t>& counts) override;

    std::vector<std::unordered_map<std::string, uint64_t>>
        read_shard(const std::string& subdir, int shard_id) override;

    void clear() override;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace cbdp
