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

void partition_phase(const PartitionPhaseInputs& in, Storage& storage) {
    HashPartitioner partitioner;
    (void)partitioner; (void)storage;

    // TODO 4: shuffle phase 1.
    // Hash-partition `in.left_urls` by the join key into per-shard maps,
    // write under "left". If `in.join_strategy == "shuffle"`, also
    // partition the right side under "right" (use `in.right_path` for
    // Q1/Q2 zone CSV, `in.right_urls` for Q3/Q4 trip slice).
}

// JOIN phase (shuffle pipeline, one shard at a time): merge left
// partials, BUILD right-side hash table for this shard, PROBE with
// left, aggregate by agg key, top-K.

JoinResultMsg join_and_aggregate_shard(
    int shard_id,
    Storage& storage,
    const ZoneTable& broadcast_zones,                         // Q1/Q2 only
    const std::unordered_map<std::string, uint64_t>& broadcast_corridor,  // Q3/Q4 only
    const std::string& join_strategy,
    const std::string& query_kind,
    int top_k)
{
    (void)storage; (void)broadcast_zones; (void)broadcast_corridor;
    (void)join_strategy; (void)query_kind; (void)top_k;

    // TODO 5: shuffle phase 2 for one shard.
    // Merge "left" partials, build right-side hash table for this shard,
    // probe with the merged left, aggregate by the agg key,
    // return the per-shard top-K.

    return JoinResultMsg{shard_id, {}};
}

// BROADCAST pipeline: single-pass map-side join. Stream this worker's
// left slice, probe against the in-memory right (zones for Q1/Q2,
// corridor map for Q3/Q4), accumulate a per-worker agg map. 

JoinResultMsg broadcast_join_pass(
    const std::vector<std::string>& left_urls,
    const std::string& query_kind,
    const ZoneTable& broadcast_zones,
    const std::unordered_map<std::string, uint64_t>& broadcast_corridor,
    int top_k,
    int worker_index)
{
    (void)left_urls; (void)query_kind;
    (void)broadcast_zones; (void)broadcast_corridor; (void)top_k;

    // TODO 6: broadcast pipeline — single-pass map-side join.
    // Stream `left_urls` and probe each row against the in-memory right
    // (`broadcast_zones` for Q1/Q2, `broadcast_corridor` for Q3/Q4).

    return JoinResultMsg{worker_index, {}};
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
