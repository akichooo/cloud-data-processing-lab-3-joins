#include "common/http.h"
#include "common/metadata.h"
#include "common/networking.h"
#include "common/partitioner.h"
#include "common/protocol.h"
#include "common/storage.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

using namespace cbdp;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

struct Config {
    std::string coordinator_host = "localhost";
    uint16_t coordinator_port = 8080;
    std::string worker_id = "worker-1";

    // Shuffle backend (Lab 2 carry-over): local | peer. Lab 3 uses peer.
    std::string shuffle_mode = "peer";
    std::string shuffle_dir = "./shuffle";
    std::string peer_host = "localhost";
    uint16_t peer_port = 9090;

    // Join strategy: broadcast | shuffle. Must match the coordinator's.
    std::string join_strategy = "broadcast";
};

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if      (arg == "--host"           && i+1 < argc) cfg.coordinator_host = argv[++i];
        else if (arg == "--port"           && i+1 < argc) cfg.coordinator_port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--id"             && i+1 < argc) cfg.worker_id = argv[++i];
        else if (arg == "--shuffle-mode"   && i+1 < argc) cfg.shuffle_mode = argv[++i];
        else if (arg == "--shuffle-dir"    && i+1 < argc) cfg.shuffle_dir = argv[++i];
        else if (arg == "--peer-host"      && i+1 < argc) cfg.peer_host = argv[++i];
        else if (arg == "--peer-port"      && i+1 < argc) cfg.peer_port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--join-strategy"  && i+1 < argc) cfg.join_strategy = argv[++i];
    }
    return cfg;
}

// CSV column layouts:
//   HVFHS:           5 datetime, 7 PU, 8 DO, 11 fare  (25 cols)
//   yellow / green:  0 datetime, 1 PU, 2 DO, 3 fare, 4 distance

namespace {

struct TripRowFormat { int datetime_col, pu_col, do_col; };
constexpr TripRowFormat HVFHS_FMT = {5, 7, 8};
constexpr TripRowFormat TRIP_FMT  = {0, 1, 2};

inline bool is_corridor_query(const std::string& q) {
    return q == "top_corridor_days_vs_green" ||
           q == "top_corridor_days_vs_yellow";
}

inline bool extract_field(const std::string& line, int idx, std::string& out) {
    int field = 0;
    size_t start = 0;
    for (size_t i = 0; i < line.size(); ++i) {
        if (line[i] == ',') {
            if (field == idx) {
                out.assign(line, start, i - start);
                return true;
            }
            field++;
            start = i + 1;
        }
    }
    if (field == idx) {
        out.assign(line, start, line.size() - start);
        return true;
    }
    return false;
}

// "YYYY-MM-DD HH:MM:SS" → hour (0-23).
inline bool parse_pickup_hour(const std::string& dt, int& hour) {
    if (dt.size() < 13) return false;
    try { hour = std::stoi(dt.substr(11, 2)); return true; } catch (...) { return false; }
}

// Build the corridor-day key "PU,DO,MM-DD" (year dropped — any slice
// joins on calendar day-of-year).
inline bool extract_corridor_key(const std::string& line,
                                 const TripRowFormat& fmt,
                                 std::string& out) {
    std::string dt, pu, dofld;
    if (!extract_field(line, fmt.datetime_col, dt))    return false;
    if (!extract_field(line, fmt.pu_col,       pu))    return false;
    if (!extract_field(line, fmt.do_col,       dofld)) return false;
    if (dt.size() < 10) return false;
    out.clear();
    out.reserve(pu.size() + dofld.size() + 7);
    out.append(pu).append(",")
       .append(dofld).append(",")
       .append(dt, 5, 5);   // MM-DD (skip "YYYY-")
    return true;
}

}  // namespace

// PARTITION phase (shuffle pipeline only): hash left rows by join key
// into per-shard maps, write to "left/". If the right side is also
// partitioned (Q3/Q4 shuffle), do the same for "right/".

struct PartitionPhaseInputs {
    std::vector<std::string> left_urls;
    std::vector<std::string> right_urls;   // Q3/Q4 shuffle only; else empty
    std::string query_kind;
    std::string join_strategy;
    std::string right_path;
    int num_shards;
    std::string worker_id;
};

// Q0 (top_pu_borough_by_median_fare) shuffle phase 1 — provided as a
// reference measurement target. See README's "Optional bonus: Q0".
// Don't modify; just observe how raw fares are shipped (each row gets
// a unique map key so the per-shard map can't pre-aggregate).
namespace {
void partition_phase_q0(const PartitionPhaseInputs& in, Storage& storage) {
    HashPartitioner partitioner;
    std::vector<std::unordered_map<std::string, uint64_t>> left_shards(in.num_shards);
    auto q0_zones = load_zone_table(in.right_path);
    uint64_t q0_seq = 0;
    static constexpr uint64_t Q0_MAX_ENTRIES_PER_WORKER = 30'000'000ULL;

    std::string pu_field, fare_field;
    for (const auto& url : in.left_urls) {
        std::stringstream body;
        try {
            body = fetch_url(url);
        } catch (const std::exception& e) {
            std::cerr << "[worker] " << url << ": " << e.what() << "\n";
            continue;
        }
        std::string line;
        if (!std::getline(body, line)) continue;  // header
        while (std::getline(body, line)) {
            if (line.empty()) continue;
            if (line.back() == '\r') line.pop_back();
            if (!extract_field(line, 7, pu_field) ||
                !extract_field(line, 11, fare_field)) continue;
            int loc;
            try { loc = std::stoi(pu_field); } catch (...) { continue; }
            double fare = 0.0;
            try { fare = std::stod(fare_field); } catch (...) { continue; }
            if (fare < 0) continue;
            auto it = q0_zones.find(loc);
            if (it == q0_zones.end()) continue;
            const std::string& borough = it->second.borough;
            if (q0_seq >= Q0_MAX_ENTRIES_PER_WORKER) {
                throw std::runtime_error(
                    "Q0 shuffle: per-worker entry count exceeded " +
                    std::to_string(Q0_MAX_ENTRIES_PER_WORKER) +
                    ". Q0's no-combiner partition phase is memory-heavy; "
                    "use --filelist filelist_large.csv or smaller, or run "
                    "--join-strategy broadcast.");
            }
            int s = partitioner.shard_of(borough, in.num_shards);
            // Unique key per row defeats map aggregation — that's the
            // whole point of Q0: no combiner allowed for holistic
            // aggregates (median is exact, not approximated).
            std::string k;
            k.reserve(borough.size() + 1 + in.worker_id.size() + 24);
            k.append(borough);
            k.push_back('\x01');
            k.append(in.worker_id);
            k.push_back('_');
            k.append(std::to_string(q0_seq++));
            left_shards[s][std::move(k)] = static_cast<uint64_t>(fare * 100.0 + 0.5);
        }
    }
    for (int s = 0; s < in.num_shards; ++s)
        if (!left_shards[s].empty())
            storage.write_shard("left", s, in.worker_id, left_shards[s]);
}
}  // namespace

void partition_phase(const PartitionPhaseInputs& in, Storage& storage) {
    if (in.query_kind == "top_pu_borough_by_median_fare") {
        partition_phase_q0(in, storage);
        return;
    }

    HashPartitioner partitioner;
    (void)partitioner; (void)storage;

    // TODO 4: shuffle phase 1.
    // Hash-partition `in.left_urls` by the join key into per-shard maps,
    // write under "left". If `in.join_strategy == "shuffle"`, also
    // partition the right side under "right" (use `in.right_path` for
    // Q1/Q2 zone CSV, `in.right_urls` for Q3/Q4 trip slice).
    if (in.num_shards <= 0) return;

    const bool corridor = is_corridor_query(in.query_kind);
    const bool fare_query = in.query_kind == "top_do_zone_fare";
    const int location_col = fare_query ? HVFHS_FMT.do_col : HVFHS_FMT.pu_col;

    std::vector<std::unordered_map<std::string, uint64_t>> left_shards(in.num_shards);
    std::string line, key, loc_field, fare_field;

    for (const auto& url : in.left_urls) {
        std::stringstream body;
        try {
            body = fetch_url(url);
        } catch (const std::exception& e) {
            std::cerr << "[worker] " << url << ": " << e.what() << "\n";
            continue;
        }
        if (!std::getline(body, line)) continue;  // header
        while (std::getline(body, line)) {
            if (line.empty()) continue;
            if (line.back() == '\r') line.pop_back();

            uint64_t value = 1;
            if (corridor) {
                if (!extract_corridor_key(line, HVFHS_FMT, key)) continue;
            } else {
                if (!extract_field(line, location_col, loc_field)) continue;
                int loc;
                try { loc = std::stoi(loc_field); } catch (...) { continue; }
                key = std::to_string(loc);

                if (fare_query) {
                    if (!extract_field(line, 11, fare_field)) continue;
                    double fare = 0.0;
                    try { fare = std::stod(fare_field); } catch (...) { continue; }
                    if (fare < 0) continue;
                    value = static_cast<uint64_t>(fare * 100.0 + 0.5);
                }
            }

            int shard = partitioner.shard_of(key, in.num_shards);
            left_shards[shard][key] += value;
        }
    }

    for (int shard = 0; shard < in.num_shards; ++shard)
        if (!left_shards[shard].empty())
            storage.write_shard("left", shard, in.worker_id, left_shards[shard]);

    if (in.join_strategy != "shuffle") return;

    std::vector<std::unordered_map<std::string, uint64_t>> right_shards(in.num_shards);
    if (corridor) {
        for (const auto& url : in.right_urls) {
            std::stringstream body;
            try {
                body = fetch_url(url);
            } catch (const std::exception& e) {
                std::cerr << "[worker] " << url << ": " << e.what() << "\n";
                continue;
            }
            if (!std::getline(body, line)) continue;  // header
            while (std::getline(body, line)) {
                if (line.empty()) continue;
                if (line.back() == '\r') line.pop_back();
                if (!extract_corridor_key(line, TRIP_FMT, key)) continue;
                int shard = partitioner.shard_of(key, in.num_shards);
                ++right_shards[shard][key];
            }
        }
    } else {
        auto zones = load_zone_table(in.right_path);
        for (const auto& [loc_id, _] : zones) {
            key = std::to_string(loc_id);
            int shard = partitioner.shard_of(key, in.num_shards);
            right_shards[shard][key] = 1;
        }
    }

    for (int shard = 0; shard < in.num_shards; ++shard)
        if (!right_shards[shard].empty())
            storage.write_shard("right", shard, in.worker_id, right_shards[shard]);
}

// JOIN phase (shuffle pipeline, one shard at a time): merge left
// partials, BUILD right-side hash table for this shard, PROBE with
// left, aggregate by agg key, top-K.

// Q0 shuffle phase 2 — group raw fares by borough (parse the unique-key
// prefix), compute exact median per borough via nth_element. Because
// shuffle_key == agg_key for Q0, the per-shard median IS the global
// median for that borough.
namespace {
JoinResultMsg join_and_aggregate_shard_q0(
    int shard_id, Storage& storage, int top_k)
{
    auto left_partials = storage.read_shard("left", shard_id);
    std::unordered_map<std::string, std::vector<uint64_t>> fares_by_borough;
    for (auto& partial : left_partials) {
        for (auto& [k, v] : partial) {
            auto sep = k.find('\x01');
            if (sep == std::string::npos) continue;
            fares_by_borough[k.substr(0, sep)].push_back(v);
        }
    }
    std::vector<std::pair<std::string, uint64_t>> sorted_q0;
    sorted_q0.reserve(fares_by_borough.size());
    for (auto& [borough, fares] : fares_by_borough) {
        if (fares.empty()) continue;
        size_t mid = fares.size() / 2;
        std::nth_element(fares.begin(), fares.begin() + mid, fares.end());
        sorted_q0.emplace_back(borough, fares[mid]);
    }
    std::sort(sorted_q0.begin(), sorted_q0.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });
    if (static_cast<int>(sorted_q0.size()) > top_k) sorted_q0.resize(top_k);
    return JoinResultMsg{shard_id, std::move(sorted_q0)};
}
}  // namespace

JoinResultMsg join_and_aggregate_shard(
    int shard_id,
    Storage& storage,
    const ZoneTable& broadcast_zones,                         // Q1/Q2 only
    const std::unordered_map<std::string, uint64_t>& broadcast_corridor,  // Q3/Q4 only
    const std::string& join_strategy,
    const std::string& query_kind,
    int top_k)
{
    if (query_kind == "top_pu_borough_by_median_fare") {
        return join_and_aggregate_shard_q0(shard_id, storage, top_k);
    }
    (void)storage; (void)broadcast_zones; (void)broadcast_corridor;
    (void)join_strategy; (void)query_kind; (void)top_k;

    // TODO 5: shuffle phase 2 for one shard.
    // Merge "left" partials, build right-side hash table for this shard,
    // probe with the merged left, aggregate by the agg key,
    // return the per-shard top-K.
    std::unordered_map<std::string, uint64_t> left_counts;
    for (auto& partial : storage.read_shard("left", shard_id))
        for (auto& [key, value] : partial)
            left_counts[key] += value;

    std::unordered_map<std::string, uint64_t> right_counts;
    for (auto& partial : storage.read_shard("right", shard_id))
        for (auto& [key, value] : partial)
            right_counts[key] += value;

    std::unordered_map<std::string, uint64_t> aggregate;
    const bool corridor = is_corridor_query(query_kind);
    if (corridor) {
        for (const auto& [key, value] : left_counts) {
            if (right_counts.find(key) == right_counts.end()) continue;
            aggregate[key] += value;
        }
    } else {
        for (const auto& [key, value] : left_counts) {
            if (right_counts.find(key) == right_counts.end()) continue;
            int loc;
            try { loc = std::stoi(key); } catch (...) { continue; }
            auto zone = broadcast_zones.find(loc);
            if (zone == broadcast_zones.end()) continue;
            aggregate[project_agg_key(zone->second, query_kind)] += value;
        }
    }

    std::vector<std::pair<std::string, uint64_t>> sorted;
    sorted.reserve(aggregate.size());
    for (auto& [key, value] : aggregate)
        sorted.emplace_back(std::move(key), value);

    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });
    if (corridor && top_k >= 0 && static_cast<int>(sorted.size()) > top_k)
        sorted.resize(top_k);

    return JoinResultMsg{shard_id, std::move(sorted)};
}

// BROADCAST pipeline: single-pass map-side join. Stream this worker's
// left slice, probe against the in-memory right (zones for Q1/Q2,
// corridor map for Q3/Q4), accumulate a per-worker agg map. 

// Q0 broadcast pass — accumulate per-borough fare vectors locally,
// flatten to one (borough, fare_cents) pair per row in JoinResultMsg.
// Payload is O(left_rows) — that's the cost of shipping a holistic
// aggregate without compaction. Coordinator merges by borough and
// computes the global median.
namespace {
JoinResultMsg broadcast_join_pass_q0(
    const std::vector<std::string>& left_urls,
    const ZoneTable& broadcast_zones,
    int worker_index)
{
    std::unordered_map<std::string, std::vector<uint64_t>> q0_fares;
    std::string pu_field, fare_field;
    for (const auto& url : left_urls) {
        std::stringstream body;
        try {
            body = fetch_url(url);
        } catch (const std::exception& e) {
            std::cerr << "[worker] " << url << ": " << e.what() << "\n";
            continue;
        }
        std::string line;
        if (!std::getline(body, line)) continue;  // header
        while (std::getline(body, line)) {
            if (line.empty()) continue;
            if (line.back() == '\r') line.pop_back();
            if (!extract_field(line, 7, pu_field) ||
                !extract_field(line, 11, fare_field)) continue;
            int loc;
            try { loc = std::stoi(pu_field); } catch (...) { continue; }
            double fare = 0.0;
            try { fare = std::stod(fare_field); } catch (...) { continue; }
            if (fare < 0) continue;
            auto it = broadcast_zones.find(loc);
            if (it == broadcast_zones.end()) continue;
            q0_fares[it->second.borough].push_back(
                static_cast<uint64_t>(fare * 100.0 + 0.5));
        }
    }
    size_t total = 0;
    for (const auto& [_, v] : q0_fares) total += v.size();
    std::vector<std::pair<std::string, uint64_t>> all_pairs;
    all_pairs.reserve(total);
    for (auto& [borough, fares] : q0_fares)
        for (uint64_t f : fares) all_pairs.emplace_back(borough, f);
    return JoinResultMsg{worker_index, std::move(all_pairs)};
}
}  // namespace

JoinResultMsg broadcast_join_pass(
    const std::vector<std::string>& left_urls,
    const std::string& query_kind,
    const ZoneTable& broadcast_zones,
    const std::unordered_map<std::string, uint64_t>& broadcast_corridor,
    int top_k,
    int worker_index)
{
    if (query_kind == "top_pu_borough_by_median_fare") {
        return broadcast_join_pass_q0(left_urls, broadcast_zones, worker_index);
    }
    (void)left_urls; (void)query_kind;
    (void)broadcast_zones; (void)broadcast_corridor; (void)top_k;

    // TODO 6: broadcast pipeline — single-pass map-side join.
    // Stream `left_urls` and probe each row against the in-memory right
    // (`broadcast_zones` for Q1/Q2, `broadcast_corridor` for Q3/Q4).
    std::unordered_map<std::string, uint64_t> aggregate;
    const bool corridor = is_corridor_query(query_kind);
    const bool fare_query = query_kind == "top_do_zone_fare";
    const int location_col = fare_query ? HVFHS_FMT.do_col : HVFHS_FMT.pu_col;
    std::string line, key, loc_field, fare_field;

    for (const auto& url : left_urls) {
        std::stringstream body;
        try {
            body = fetch_url(url);
        } catch (const std::exception& e) {
            std::cerr << "[worker] " << url << ": " << e.what() << "\n";
            continue;
        }
        if (!std::getline(body, line)) continue;  // header
        while (std::getline(body, line)) {
            if (line.empty()) continue;
            if (line.back() == '\r') line.pop_back();

            if (corridor) {
                if (!extract_corridor_key(line, HVFHS_FMT, key)) continue;
                if (broadcast_corridor.find(key) == broadcast_corridor.end()) continue;
                ++aggregate[key];
                continue;
            }

            if (!extract_field(line, location_col, loc_field)) continue;
            int loc;
            try { loc = std::stoi(loc_field); } catch (...) { continue; }
            auto zone = broadcast_zones.find(loc);
            if (zone == broadcast_zones.end()) continue;

            uint64_t value = 1;
            if (fare_query) {
                if (!extract_field(line, 11, fare_field)) continue;
                double fare = 0.0;
                try { fare = std::stod(fare_field); } catch (...) { continue; }
                if (fare < 0) continue;
                value = static_cast<uint64_t>(fare * 100.0 + 0.5);
            }
            aggregate[project_agg_key(zone->second, query_kind)] += value;
        }
    }

    std::vector<std::pair<std::string, uint64_t>> sorted;
    sorted.reserve(aggregate.size());
    for (auto& [key, value] : aggregate)
        sorted.emplace_back(std::move(key), value);

    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });

    return JoinResultMsg{worker_index, std::move(sorted)};
}

std::unique_ptr<Storage> make_storage(const Config& cfg) {
    if (cfg.shuffle_mode == "local") return std::make_unique<LocalDirStorage>(cfg.shuffle_dir);
    if (cfg.shuffle_mode == "peer")  return std::make_unique<PeerExchange>(
        cfg.worker_id, cfg.shuffle_dir, cfg.peer_port);
    throw std::runtime_error("unknown --shuffle-mode: " + cfg.shuffle_mode);
}

int main(int argc, char* argv[]) {
    CurlGlobalSetup curl_setup;
    auto cfg = parse_args(argc, argv);

    auto storage = make_storage(cfg);

    // Peer-exchange server must be listening before we report
    // PARTITION_DONE so peers can always reach us.
    PeerExchange* peer = (cfg.shuffle_mode == "peer")
        ? dynamic_cast<PeerExchange*>(storage.get()) : nullptr;
    if (peer) peer->start_server();

    // Populated lazily after ASSIGN_PARTITION (we don't know the
    // query family / strategy until then).
    ZoneTable broadcast_zones;
    std::unordered_map<std::string, uint64_t> broadcast_corridor;

    std::cout << "[" << cfg.worker_id << "] Connecting to "
              << cfg.coordinator_host << ":" << cfg.coordinator_port << "...\n";
    auto conn = connect_to(cfg.coordinator_host, cfg.coordinator_port);

    RegisterMsg reg{cfg.worker_id, "", 0};
    if (peer) {
        reg.peer_host = cfg.peer_host;
        reg.peer_port = peer->bound_port();
    }
    conn.send_message(serialize(reg));

    // === ASSIGN_PARTITION (sent by coordinator on every run) ===
    std::string query_kind;
    int num_shards = 0;
    int top_k_from_assign = 0;
    std::vector<std::string> left_urls_assigned;
    std::vector<std::string> right_urls_assigned;
    std::string right_path_from_assign;
    {
        auto msg = conn.recv_message();
        if (!msg || msg->type != MessageType::ASSIGN_PARTITION) {
            std::cerr << "[" << cfg.worker_id << "] Expected ASSIGN_PARTITION\n";
            return 1;
        }
        auto a = deserialize_assign_partition(msg->payload);
        query_kind             = a.query_kind;
        num_shards             = a.num_shards;
        top_k_from_assign      = a.top_k;
        left_urls_assigned      = a.left_partition_urls;
        right_urls_assigned    = a.right_partition_urls;
        right_path_from_assign = a.right_path;

        if (peer) peer->set_peers(a.peers);

        std::cout << "[" << cfg.worker_id << "] Assigned: "
                  << a.left_partition_urls.size() << " log files, "
                  << num_shards << " shards, query=" << query_kind
                  << ", strategy=" << cfg.join_strategy << "\n";

        // Right-side table:
        //   broadcast — receive over BROADCAST_TABLE (coordinator pushes).
        //   shuffle   — Q1/Q2 keep the full ZoneTable locally for probe-
        //               time resolution; Q3/Q4 get it via "right" partials.
        const bool corridor = is_corridor_query(query_kind);
        if (cfg.join_strategy == "broadcast") {
            auto bmsg = conn.recv_message();
            if (!bmsg || bmsg->type != MessageType::BROADCAST_TABLE) {
                std::cerr << "[" << cfg.worker_id << "] Expected BROADCAST_TABLE\n";
                return 1;
            }
            std::cout << "[" << cfg.worker_id << "] Received broadcast table ("
                      << bmsg->payload.size() << " bytes)\n";
            if (corridor) {
                broadcast_corridor = deserialize_counts(bmsg->payload);
                std::cout << "[" << cfg.worker_id << "] Parsed "
                          << broadcast_corridor.size() << " (PU,DO,MM-DD) buckets\n";
            } else {
                std::string csv(reinterpret_cast<const char*>(bmsg->payload.data()),
                                bmsg->payload.size());
                broadcast_zones = parse_zone_table_from_buffer(csv);
                std::cout << "[" << cfg.worker_id << "] Parsed "
                          << broadcast_zones.size() << " zones\n";
            }
        } else if (!corridor) {
            // Shuffle Q1/Q2: keep the local ZoneTable for resolution.
            broadcast_zones = load_zone_table(a.right_path);
            std::cout << "[" << cfg.worker_id << "] Loaded "
                      << broadcast_zones.size() << " zones (shuffle, local)\n";
        }
    }

    if (cfg.join_strategy == "broadcast") {
        // === BROADCAST: single-pass map-side join ===
        auto t0 = std::chrono::steady_clock::now();
        int worker_idx = 0;
        auto dash = cfg.worker_id.rfind('-');
        if (dash != std::string::npos) {
            try { worker_idx = std::stoi(cfg.worker_id.substr(dash + 1)); } catch (...) {}
        }
        auto result = broadcast_join_pass(
            left_urls_assigned, query_kind,
            broadcast_zones, broadcast_corridor,
            top_k_from_assign, worker_idx);
        auto t1 = std::chrono::steady_clock::now();

        conn.send_message(serialize(result));
        conn.send_message(serialize_simple(MessageType::WORKER_DONE));
        std::cout << "[" << cfg.worker_id << "] Broadcast pass complete ("
                  << std::chrono::duration<double, std::milli>(t1 - t0).count()
                  << " ms, " << result.top_k.size() << " agg keys).\n";

    } else {
        // === SHUFFLE: phase 1 (partition) + phase 2 (per-shard) ===
        auto t0 = std::chrono::steady_clock::now();
        partition_phase({left_urls_assigned, right_urls_assigned,
                         query_kind, cfg.join_strategy,
                         right_path_from_assign,
                         num_shards, cfg.worker_id}, *storage);
        auto t1 = std::chrono::steady_clock::now();

        conn.send_message(serialize_simple(MessageType::PARTITION_DONE));
        std::cout << "[" << cfg.worker_id << "] Partition phase complete ("
                  << std::chrono::duration<double, std::milli>(t1 - t0).count()
                  << " ms).\n";

        auto msg = conn.recv_message();
        if (!msg || msg->type != MessageType::ASSIGN_JOIN) {
            std::cerr << "[" << cfg.worker_id << "] Expected ASSIGN_JOIN\n";
            return 1;
        }
        auto a = deserialize_assign_join(msg->payload);
        std::cout << "[" << cfg.worker_id << "] Join phase: "
                  << a.shard_ids.size() << " shards, top-" << a.top_k << "\n";

        auto t2 = std::chrono::steady_clock::now();
        for (int shard_id : a.shard_ids) {
            auto result = join_and_aggregate_shard(
                shard_id, *storage, broadcast_zones, broadcast_corridor,
                cfg.join_strategy, query_kind, a.top_k);
            conn.send_message(serialize(result));
            std::cout << "[" << cfg.worker_id << "] Joined shard " << shard_id
                      << " (" << result.top_k.size() << " agg keys)\n";
        }
        auto t3 = std::chrono::steady_clock::now();

        conn.send_message(serialize_simple(MessageType::WORKER_DONE));
        std::cout << "[" << cfg.worker_id << "] Join phase complete ("
                  << std::chrono::duration<double, std::milli>(t3 - t2).count()
                  << " ms).\n";
    }

    auto shutdown = conn.recv_message();
    if (shutdown && shutdown->type == MessageType::SHUTDOWN)
        std::cout << "[" << cfg.worker_id << "] Shutdown. Exiting.\n";

    if (peer) peer->stop_server();
    return 0;
}
