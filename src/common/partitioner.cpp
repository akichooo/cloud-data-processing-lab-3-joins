#include "common/partitioner.h"

#include <functional>

namespace cbdp {

int HashPartitioner::shard_of(const std::string& key, int num_shards) const {
    return static_cast<int>(
        std::hash<std::string>{}(key) % static_cast<size_t>(num_shards));
}

}  // namespace cbdp
