#include "common/protocol.h"

#include <cassert>
#include <iostream>

using namespace cbdp;

namespace {

std::vector<uint8_t> strip_header(const std::vector<uint8_t>& wire) {
    // Wire format: [type:1][len:4][payload]. Strip the first 5 bytes.
    return std::vector<uint8_t>(wire.begin() + 5, wire.end());
}

}  // namespace

void test_register_with_peer_info_roundtrip() {
    RegisterMsg orig{"worker-3", "node3.local", 9090};
    auto decoded = deserialize_register(strip_header(serialize(orig)));
    assert(decoded.worker_id == "worker-3");
    assert(decoded.peer_host == "node3.local");
    assert(decoded.peer_port == 9090);
    std::cout << "PASS: test_register_with_peer_info_roundtrip\n";
}

void test_assign_partition_roundtrip() {
    AssignPartitionMsg orig;
    orig.left_partition_urls = {"file:///data/p0.csv", "file:///data/p1.csv"};
    orig.num_shards = 8;
    orig.top_k = 25;
    orig.query_kind = "top_pu_borough_trips";
    orig.right_path = "/data/taxi_zone_lookup.csv";
    orig.peers = {
        {"worker-1", "node1.local", 9090},
        {"worker-2", "node2.local", 9091},
    };

    auto decoded = deserialize_assign_partition(strip_header(serialize(orig)));
    assert(decoded.left_partition_urls.size() == 2);
    assert(decoded.left_partition_urls[0] == "file:///data/p0.csv");
    assert(decoded.num_shards == 8);
    assert(decoded.top_k == 25);
    assert(decoded.query_kind == "top_pu_borough_trips");
    assert(decoded.right_path == "/data/taxi_zone_lookup.csv");
    assert(decoded.right_partition_urls.empty());
    assert(decoded.peers.size() == 2);
    assert(decoded.peers[0].worker_id == "worker-1");
    assert(decoded.peers[1].port == 9091);
    std::cout << "PASS: test_assign_partition_roundtrip\n";
}

void test_assign_partition_with_right_urls_roundtrip() {
    // Q3/Q4 shape: right_partition_urls is non-empty. Verifies that the
    // additive change to AssignPartitionMsg preserves wire compatibility
    // both ways and doesn't reorder the existing fields.
    AssignPartitionMsg orig;
    orig.left_partition_urls = {"file:///data/hvfhs_0.csv"};
    orig.num_shards = 16;
    orig.query_kind = "top_corridor_days_vs_yellow";
    orig.right_path = "file:///mnt/taxi/yellow_csv/filelist_full.csv";
    orig.right_partition_urls = {
        "file:///mnt/taxi/yellow_csv/partition_0042.csv",
        "file:///mnt/taxi/yellow_csv/partition_0043.csv",
    };
    orig.peers = { {"worker-1", "n1", 9090} };

    auto decoded = deserialize_assign_partition(strip_header(serialize(orig)));
    assert(decoded.left_partition_urls.size() == 1);
    assert(decoded.num_shards == 16);
    assert(decoded.query_kind == "top_corridor_days_vs_yellow");
    assert(decoded.right_path == "file:///mnt/taxi/yellow_csv/filelist_full.csv");
    assert(decoded.right_partition_urls.size() == 2);
    assert(decoded.right_partition_urls[0] == "file:///mnt/taxi/yellow_csv/partition_0042.csv");
    assert(decoded.right_partition_urls[1] == "file:///mnt/taxi/yellow_csv/partition_0043.csv");
    assert(decoded.peers.size() == 1);
    std::cout << "PASS: test_assign_partition_with_right_urls_roundtrip\n";
}

void test_assign_join_roundtrip() {
    AssignJoinMsg orig;
    orig.shard_ids = {0, 3, 5, 7};
    orig.top_k = 25;

    auto decoded = deserialize_assign_join(strip_header(serialize(orig)));
    assert(decoded.shard_ids.size() == 4);
    assert(decoded.shard_ids[0] == 0);
    assert(decoded.shard_ids[3] == 7);
    assert(decoded.top_k == 25);
    std::cout << "PASS: test_assign_join_roundtrip\n";
}

void test_join_result_roundtrip() {
    JoinResultMsg orig;
    orig.shard_id = 3;
    orig.top_k = {{"Manhattan", 1000}, {"Brooklyn", 500}};

    auto decoded = deserialize_join_result(strip_header(serialize(orig)));
    assert(decoded.shard_id == 3);
    assert(decoded.top_k.size() == 2);
    assert(decoded.top_k[0].first == "Manhattan");
    assert(decoded.top_k[0].second == 1000);
    std::cout << "PASS: test_join_result_roundtrip\n";
}

void test_shard_request_roundtrip() {
    ShardRequestMsg orig{42};
    auto decoded = deserialize_shard_request(strip_header(serialize(orig)));
    assert(decoded.shard_id == 42);
    std::cout << "PASS: test_shard_request_roundtrip\n";
}

void test_counts_roundtrip() {
    std::unordered_map<std::string, uint64_t> counts{
        {"100", 1234}, {"237", 5678}, {"161", 90}};
    auto bytes = serialize_counts(counts);
    auto decoded = deserialize_counts(bytes);
    assert(decoded.size() == 3);
    assert(decoded["100"] == 1234);
    assert(decoded["237"] == 5678);
    assert(decoded["161"] == 90);
    std::cout << "PASS: test_counts_roundtrip\n";
}

int main() {
    test_register_with_peer_info_roundtrip();
    test_assign_partition_roundtrip();
    test_assign_partition_with_right_urls_roundtrip();
    test_assign_join_roundtrip();
    test_join_result_roundtrip();
    test_shard_request_roundtrip();
    test_counts_roundtrip();
    std::cout << "\nAll protocol tests passed.\n";
    return 0;
}
