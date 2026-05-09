#pragma once

#include <string>

namespace cbdp {

// Partitioner: maps a key to a shard in [0, num_shards). Must be
// deterministic across workers so every contributor to shard S reaches the
// same merge worker.

class Partitioner {
public:
    virtual ~Partitioner() = default;
    virtual int shard_of(const std::string& key, int num_shards) const = 0;
    virtual std::string name() const = 0;
};

// HashPartitioner: std::hash(key) % num_shards. Standard MPP default.
class HashPartitioner : public Partitioner {
public:
    int shard_of(const std::string& key, int num_shards) const override;
    std::string name() const override { return "hash"; }
};

}  // namespace cbdp
