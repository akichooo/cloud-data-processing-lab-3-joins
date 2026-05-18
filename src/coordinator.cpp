#include "common/http.h"
#include "common/metadata.h"
#include "common/networking.h"
#include "common/protocol.h"

#include <algorithm>
#include <chrono>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

using namespace cbdp;

struct Config {
    uint16_t port = 8080;
    int num_workers = 2;
    int num_shards = 8;
    int top_k = 25;
    std::string query_kind = "top_pu_borough_trips";
    std::string filelist = "https://db.in.tum.de/teaching/ss26/cbdp-lab/data/filelist_test.csv";
    // Q1/Q2: zone CSV path. Q3/Q4: right-side filelist URL.
    std::string right_path = "https://db.in.tum.de/teaching/ss26/cbdp-lab/data/taxi_zone_lookup.csv";
    // Must match the workers' --join-strategy.
    std::string join_strategy = "broadcast";
};

Config parse_args(int argc, char* argv[]) {
    Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if      (arg == "--port"      && i+1 < argc) cfg.port = static_cast<uint16_t>(std::stoi(argv[++i]));
        else if (arg == "--workers"   && i+1 < argc) cfg.num_workers = std::stoi(argv[++i]);
        else if (arg == "--shards"    && i+1 < argc) cfg.num_shards = std::stoi(argv[++i]);
        else if (arg == "--top-k"     && i+1 < argc) cfg.top_k = std::stoi(argv[++i]);
        else if (arg == "--query"     && i+1 < argc) cfg.query_kind = argv[++i];
        else if (arg == "--filelist"  && i+1 < argc) cfg.filelist = argv[++i];
        else if (arg == "--right"  && i+1 < argc) cfg.right_path = argv[++i];
        else if (arg == "--join-strategy" && i+1 < argc) cfg.join_strategy = argv[++i];
    }
    return cfg;
}

// TODO 1: split partition URLs evenly across workers (Lab 1/2 shape).
std::vector<std::vector<std::string>> assign_log_partitions(
    const std::vector<std::string>& partitions, int num_workers) {
    if (num_workers <= 0) return {};
    std::vector<std::vector<std::string>> assignments(num_workers);
    for (size_t i = 0; i < partitions.size(); ++i)
        assignments[i % static_cast<size_t>(num_workers)].push_back(partitions[i]);
    return assignments;
}

// TODO 2: split shard IDs [0, num_shards) across workers.
std::vector<std::vector<int>> assign_join_shards(int num_shards, int num_workers) {
    if (num_workers <= 0) return {};
    std::vector<std::vector<int>> assignments(num_workers);
    for (int shard_id = 0; shard_id < num_shards; ++shard_id)
        assignments[shard_id % num_workers].push_back(shard_id);
    return assignments;
}

// TODO 3: sum per agg key across partials, then top-K (Lab 1's lesson).
std::vector<std::pair<std::string, uint64_t>> merge_global_topk(
    const std::vector<JoinResultMsg>& shard_results, int k) {
    std::unordered_map<std::string, uint64_t> totals;
    for (const auto& result : shard_results)
        for (const auto& [key, value] : result.top_k)
            totals[key] += value;

    std::vector<std::pair<std::string, uint64_t>> sorted;
    sorted.reserve(totals.size());
    for (auto& [key, value] : totals)
        sorted.emplace_back(std::move(key), value);

    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });
    if (k >= 0 && static_cast<int>(sorted.size()) > k) sorted.resize(k);
    return sorted;
}

// Q0 merge (top_pu_borough_by_median_fare) — provided. Median can't be
// summed across partials; we group raw fares per borough and compute the
// median directly. The function handles both shapes: shuffle workers
// ship one (borough, median) per borough (already aggregated since
// shuffle_key == agg_key); broadcast workers ship one (borough, fare)
// per left-side row and the coord medians here.
std::vector<std::pair<std::string, uint64_t>>
merge_global_topk_median(const std::vector<JoinResultMsg>& results, int k) {
    std::unordered_map<std::string, std::vector<uint64_t>> per_borough;
    for (const auto& r : results)
        for (const auto& [borough, fare] : r.top_k)
            per_borough[borough].push_back(fare);

    std::vector<std::pair<std::string, uint64_t>> sorted;
    sorted.reserve(per_borough.size());
    for (auto& [borough, fares] : per_borough) {
        if (fares.empty()) continue;
        if (fares.size() == 1) {
            sorted.emplace_back(borough, fares[0]);  // shuffle path
        } else {
            size_t mid = fares.size() / 2;
            std::nth_element(fares.begin(), fares.begin() + mid, fares.end());
            sorted.emplace_back(borough, fares[mid]);  // broadcast path
        }
    }
    std::sort(sorted.begin(), sorted.end(),
              [](const auto& a, const auto& b) {
                  if (a.second != b.second) return a.second > b.second;
                  return a.first < b.first;
              });
    if (static_cast<int>(sorted.size()) > k) sorted.resize(k);
    return sorted;
}

struct WorkerHandle {
    Connection conn;
    std::string worker_id;
    std::string peer_host;
    uint16_t peer_port = 0;
};

void register_worker(WorkerHandle& w) {
    auto reg = w.conn.recv_message();
    if (!reg || reg->type != MessageType::REGISTER) return;
    auto m = deserialize_register(reg->payload);
    w.worker_id = m.worker_id;
    w.peer_host = m.peer_host;
    w.peer_port = m.peer_port;
    std::cout << "[coordinator] Worker registered: " << w.worker_id;
    if (w.peer_port) std::cout << " (peer " << w.peer_host << ":" << w.peer_port << ")";
    std::cout << "\n";
}

void run_partition_phase(WorkerHandle& w,
                         const std::vector<std::string>& left_urls,
                         const std::vector<std::string>& right_urls,
                         const std::string& right_path,
                         const std::string& query_kind,
                         int num_shards,
                         int top_k,
                         const std::vector<PeerAddr>& peers) {
    AssignPartitionMsg msg{left_urls, num_shards, top_k, query_kind,
                           right_path, right_urls, peers};
    w.conn.send_message(serialize(msg));
    std::cout << "[coordinator] Assigned " << left_urls.size()
              << " left partitions";
    if (!right_urls.empty()) std::cout << " + " << right_urls.size() << " right partitions";
    std::cout << " to " << w.worker_id
              << " (query=" << query_kind << ")\n";

    while (true) {
        auto m = w.conn.recv_message();
        if (!m) break;
        if (m->type == MessageType::PARTITION_DONE) {
            std::cout << "[coordinator] " << w.worker_id << " partition phase done.\n";
            break;
        }
    }
}

// Build the BROADCAST_TABLE payload: raw zone CSV bytes for Q1/Q2,
// serialize_counts(corridor map) for Q3/Q4.
std::vector<uint8_t> build_broadcast_payload(const std::string& right_path,
                                              bool corridor_query) {
    if (corridor_query) {
        std::cout << "[coordinator] Loading corridor table for broadcast from "
                  << right_path << " ...\n";
        auto map = load_corridor_counts_from_filelist(right_path);
        auto bytes = serialize_counts(map);
        std::cout << "[coordinator] Right side: " << map.size()
                  << " (PU,DO,MM-DD) buckets, " << bytes.size() << " bytes encoded\n";
        return bytes;
    }
    // Zone CSV: ship the bytes verbatim.
    std::stringstream buf;
    if (right_path.rfind("file://", 0) == 0 ||
        right_path.rfind("http://", 0) == 0 ||
        right_path.rfind("https://", 0) == 0) {
        buf = fetch_url(right_path);
    } else {
        std::ifstream in(right_path);
        if (!in) throw std::runtime_error("coordinator: cannot open " + right_path);
        buf << in.rdbuf();
    }
    std::string s = buf.str();
    std::cout << "[coordinator] Right side: zone CSV, " << s.size() << " bytes\n";
    return std::vector<uint8_t>(s.begin(), s.end());
}

// `broadcast_msg_bytes` is the already-wrapped BROADCAST_TABLE message
// (type + length + payload). The same bytes go to every worker — that's the M*P
// broadcast cost the cost model talks about, made concrete on the wire.
std::vector<JoinResultMsg> run_broadcast_pipeline(
    WorkerHandle& w,
    const std::vector<std::string>& left_urls,
    const std::vector<std::string>& right_urls,
    const std::string& right_path,
    const std::string& query_kind,
    int num_shards,
    int top_k,
    const std::vector<PeerAddr>& peers,
    const std::vector<uint8_t>& broadcast_msg_bytes)
{
    AssignPartitionMsg msg{left_urls, num_shards, top_k, query_kind,
                           right_path, right_urls, peers};
    w.conn.send_message(serialize(msg));
    w.conn.send_message(broadcast_msg_bytes);
    std::cout << "[coordinator] Assigned " << left_urls.size()
              << " left partitions to " << w.worker_id
              << " (broadcast, query=" << query_kind << ", right="
              << broadcast_msg_bytes.size() << " bytes)\n";

    std::vector<JoinResultMsg> results;
    while (true) {
        auto m = w.conn.recv_message();
        if (!m) break;
        if (m->type == MessageType::JOIN_RESULT)
            results.push_back(deserialize_join_result(m->payload));
        else if (m->type == MessageType::WORKER_DONE) {
            std::cout << "[coordinator] " << w.worker_id << " broadcast pass done.\n";
            break;
        }
    }
    return results;
}

std::vector<JoinResultMsg> run_join_phase(WorkerHandle& w,
                                          const std::vector<int>& shard_ids,
                                          int top_k) {
    AssignJoinMsg msg{shard_ids, top_k};
    w.conn.send_message(serialize(msg));
    std::cout << "[coordinator] Assigned " << shard_ids.size()
              << " shards to " << w.worker_id << " (join phase)\n";

    std::vector<JoinResultMsg> results;
    while (true) {
        auto m = w.conn.recv_message();
        if (!m) break;
        if (m->type == MessageType::JOIN_RESULT)
            results.push_back(deserialize_join_result(m->payload));
        else if (m->type == MessageType::WORKER_DONE)
            break;
    }
    return results;
}

int main(int argc, char* argv[]) {
    CurlGlobalSetup curl_setup;
    auto cfg = parse_args(argc, argv);

    std::cout << "[coordinator] Fetching filelist: " << cfg.filelist << "\n";
    std::vector<std::string> log_partitions;
    try {
        log_partitions = fetch_filelist(cfg.filelist);
    } catch (const std::exception& e) {
        std::cerr << "[coordinator] Failed to fetch filelist: " << e.what() << "\n";
        return 1;
    }
    if (log_partitions.empty()) {
        std::cerr << "[coordinator] Filelist is empty.\n";
        return 1;
    }
    std::cout << "[coordinator] Got " << log_partitions.size() << " left partitions, "
              << "num_shards=" << cfg.num_shards
              << ", num_workers=" << cfg.num_workers
              << ", query=" << cfg.query_kind
              << ", top-k=" << cfg.top_k << "\n";

    auto partition_assignments = assign_log_partitions(log_partitions, cfg.num_workers);
    auto join_assignments      = assign_join_shards(cfg.num_shards, cfg.num_workers);

    // TODO sanity checks: return empty → student hasn't filled in yet.
    if ((int)partition_assignments.size() != cfg.num_workers) {
        std::cerr << "[coordinator] assign_log_partitions returned "
                  << partition_assignments.size() << " lists, expected "
                  << cfg.num_workers << ". (TODO 1 unimplemented?)\n";
        return 1;
    }
    if ((int)join_assignments.size() != cfg.num_workers) {
        std::cerr << "[coordinator] assign_join_shards returned "
                  << join_assignments.size() << " lists, expected "
                  << cfg.num_workers << ". (TODO 2 unimplemented?)\n";
        return 1;
    }

    // For Q3/Q4 the right side is also a partitioned filelist; slice
    // it across workers (shuffle uses the slices; broadcast ignores).
    const bool corridor_query =
        cfg.query_kind == "top_corridor_days_vs_green" ||
        cfg.query_kind == "top_corridor_days_vs_yellow";
    std::vector<std::vector<std::string>> right_assignments(cfg.num_workers);
    if (corridor_query) {
        std::cout << "[coordinator] Fetching right-side filelist: "
                  << cfg.right_path << "\n";
        std::vector<std::string> right_partitions;
        try {
            right_partitions = fetch_filelist(cfg.right_path);
        } catch (const std::exception& e) {
            std::cerr << "[coordinator] Failed to fetch right filelist: "
                      << e.what() << "\n";
            return 1;
        }
        std::cout << "[coordinator] Got " << right_partitions.size()
                  << " right-side partitions\n";
        right_assignments = assign_log_partitions(right_partitions, cfg.num_workers);
    }

    Server server(cfg.port);
    std::cout << "[coordinator] Listening on port " << cfg.port << "...\n";

    std::vector<WorkerHandle> workers(cfg.num_workers);
    for (int i = 0; i < cfg.num_workers; ++i)
        workers[i].conn = server.accept_connection();

    // Register everyone first — the peer table needs to be complete
    // before we can ship ASSIGN_PARTITION.
    for (auto& w : workers) register_worker(w);

    std::vector<PeerAddr> peers;
    for (const auto& w : workers) {
        if (w.peer_port) {
            peers.push_back(PeerAddr{w.worker_id, w.peer_host, w.peer_port});
        }
    }

    auto t0 = std::chrono::steady_clock::now();
    auto t1 = t0;
    std::vector<JoinResultMsg> all_results;
    std::mutex results_mu;

    if (cfg.join_strategy == "broadcast") {
        // Build the broadcast payload once, ship to every worker.
        auto bcast_payload = build_broadcast_payload(cfg.right_path, corridor_query);
        auto bcast_msg_bytes =
            wrap_message(MessageType::BROADCAST_TABLE, bcast_payload);

        std::cout << "\n===== Broadcast: per-worker map-side join =====\n";
        std::vector<std::thread> threads;
        for (int i = 0; i < cfg.num_workers; ++i) {
            threads.emplace_back([&, i]() {
                auto results = run_broadcast_pipeline(
                    workers[i],
                    partition_assignments[i],
                    right_assignments[i],
                    cfg.right_path,
                    cfg.query_kind,
                    cfg.num_shards,
                    cfg.top_k,
                    peers,
                    bcast_msg_bytes);
                std::lock_guard lock(results_mu);
                all_results.insert(all_results.end(), results.begin(), results.end());
            });
        }
        for (auto& t : threads) t.join();
        t1 = std::chrono::steady_clock::now();
    } else {
        std::cout << "\n===== Phase 1: Partition =====\n";
        {
            std::vector<std::thread> threads;
            for (int i = 0; i < cfg.num_workers; ++i)
                threads.emplace_back(run_partition_phase, std::ref(workers[i]),
                    std::cref(partition_assignments[i]),
                    std::cref(right_assignments[i]),
                    std::cref(cfg.right_path),
                    std::cref(cfg.query_kind),
                    cfg.num_shards, cfg.top_k, std::cref(peers));
            for (auto& t : threads) t.join();
        }

        auto tp = std::chrono::steady_clock::now();

        std::cout << "\n===== Phase 2: Build + Probe + Aggregate =====\n";
        {
            std::vector<std::thread> threads;
            for (int i = 0; i < cfg.num_workers; ++i) {
                threads.emplace_back([&, i]() {
                    auto results = run_join_phase(workers[i], join_assignments[i], cfg.top_k);
                    std::lock_guard lock(results_mu);
                    all_results.insert(all_results.end(), results.begin(), results.end());
                });
            }
            for (auto& t : threads) t.join();
        }

        t1 = std::chrono::steady_clock::now();
        std::cout << "\n[Shuffle phase 1: "
                  << std::chrono::duration<double, std::milli>(tp - t0).count()
                  << " ms; phase 2: "
                  << std::chrono::duration<double, std::milli>(t1 - tp).count()
                  << " ms]\n";
    }

    auto t2 = t1;

    // ========== PHASE 3: GLOBAL MERGE (re-aggregate by agg key) ==========
    auto global_top = (cfg.query_kind == "top_pu_borough_by_median_fare")
        ? merge_global_topk_median(all_results, cfg.top_k)
        : merge_global_topk(all_results, cfg.top_k);

    for (auto& w : workers)
        w.conn.send_message(serialize_simple(MessageType::SHUTDOWN));

    std::cout << "\n========== Top " << cfg.top_k
              << " for query '" << cfg.query_kind << "' ==========\n";
    for (size_t i = 0; i < global_top.size(); ++i) {
        std::cout << (i + 1) << ". " << global_top[i].first
                  << "  —  " << global_top[i].second;
        if (cfg.query_kind == "top_do_zone_fare" ||
            cfg.query_kind == "top_pu_borough_by_median_fare") {
            // value is fare in cents; show dollars.
            std::cout << " ($" << (global_top[i].second / 100) << "."
                      << (global_top[i].second % 100 < 10 ? "0" : "")
                      << (global_top[i].second % 100) << ")";
        }
        std::cout << "\n";
    }

    double total_ms = std::chrono::duration<double, std::milli>(t2 - t0).count();
    std::cout << "\n===== Timing =====\n";
    std::cout << "Strategy:        " << cfg.join_strategy << "\n";
    std::cout << "Total:           " << total_ms << " ms\n";

    return 0;
}
