#include "common/storage.h"

#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iterator>
#include <sstream>
#include <stdexcept>

namespace cbdp {
namespace fs = std::filesystem;

LocalDirStorage::LocalDirStorage(const std::string& base_path)
    : base_path_(base_path) {
    fs::create_directories(base_path_);
}

std::string LocalDirStorage::shard_dir(const std::string& subdir,
                                       int shard_id) const {
    std::ostringstream ss;
    ss << base_path_ << '/' << subdir
       << "/shard_" << std::setw(4) << std::setfill('0') << shard_id;
    return ss.str();
}

std::string LocalDirStorage::shard_file(const std::string& subdir,
                                        int shard_id,
                                        const std::string& worker_id) const {
    return shard_dir(subdir, shard_id) + '/' + worker_id + ".dat";
}

void LocalDirStorage::write_shard(
    const std::string& subdir, int shard_id, const std::string& worker_id,
    const std::unordered_map<std::string, uint64_t>& counts) {
    auto dir = shard_dir(subdir, shard_id);
    fs::create_directories(dir);

    auto data = serialize_counts(counts);
    auto path = shard_file(subdir, shard_id, worker_id);

    // Atomic publish: write to .tmp and rename. A merger racing with the
    // map phase never sees a partially-written .dat.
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
LocalDirStorage::read_shard(const std::string& subdir, int shard_id) {
    std::vector<std::unordered_map<std::string, uint64_t>> partials;
    auto dir = shard_dir(subdir, shard_id);
    if (!fs::exists(dir)) return partials;

    for (const auto& entry : fs::directory_iterator(dir)) {
        if (!entry.is_regular_file()) continue;
        const auto& path = entry.path();
        if (path.extension() != ".dat") continue;

        std::ifstream in(path, std::ios::binary);
        if (!in) continue;
        std::vector<uint8_t> data(
            (std::istreambuf_iterator<char>(in)),
             std::istreambuf_iterator<char>());
        partials.push_back(deserialize_counts(data));
    }
    return partials;
}

void LocalDirStorage::clear() {
    if (fs::exists(base_path_)) fs::remove_all(base_path_);
    fs::create_directories(base_path_);
}

}  // namespace cbdp
