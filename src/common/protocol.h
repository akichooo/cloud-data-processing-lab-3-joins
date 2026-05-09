#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace cbdp {

// ---------------------------------------------------------------------------
// Lab 3 wire protocol. Framing:
//   [msg_type: 1 byte][payload_len: 4 bytes big-endian][payload: N bytes]
//
// Coordinator <-> Worker:
//   ASSIGN_PARTITION  -> log file URLs + num_shards + query_kind +
//                        right_path + peer table (for shared-nothing)
//   ASSIGN_JOIN       -> shard IDs assigned + top_k
//   SHUTDOWN
//   REGISTER          -> worker_id + peer_host + peer_port
//   PARTITION_DONE
//   JOIN_RESULT       -> shard_id + per-shard top-K (agg_key, value)
//   WORKER_DONE
//
// Worker <-> Worker (peer mode only):
//   SHARD_REQUEST  -> shard_id (u32)
//   SHARD_RESPONSE -> serialized counts map (key -> uint64)
// ---------------------------------------------------------------------------

enum class MessageType : uint8_t {
    // Coordinator -> Worker
    ASSIGN_PARTITION   = 0x01,
    ASSIGN_JOIN        = 0x02,
    SHUTDOWN           = 0x03,
    // Broadcast hash join: the coordinator pretends to be the one node
    // that physically holds the right-side table and ships it to every
    // worker over TCP. Body is opaque bytes; the worker parses based on
    // query_kind (zone CSV for Q1/Q2, serialize_counts for Q3/Q4).
    // This is the M*P broadcast cost the cost model talks about.
    BROADCAST_TABLE    = 0x04,

    // Worker -> Coordinator
    REGISTER           = 0x10,
    PARTITION_DONE     = 0x11,
    JOIN_RESULT        = 0x12,
    WORKER_DONE        = 0x13,

    // Worker -> Worker (peer-exchange shuffle)
    SHARD_REQUEST      = 0x20,
    SHARD_RESPONSE     = 0x21,
};

// ---------------------------------------------------------------------------
// Peer address table entry. Populated in peer-exchange mode only.
// ---------------------------------------------------------------------------

struct PeerAddr {
    std::string worker_id;
    std::string host;
    uint16_t    port = 0;
};

// ---------------------------------------------------------------------------
// Structured messages
// ---------------------------------------------------------------------------

struct RegisterMsg {
    std::string worker_id;
    std::string peer_host;       // empty in local mode
    uint16_t    peer_port = 0;   // 0 in local mode
};

struct AssignPartitionMsg {
    std::vector<std::string> left_partition_urls;   // left-side (HVFHS) URLs
    int num_shards = 0;                             // R (used for shuffle only)
    int top_k = 0;                                  // needed by broadcast since
                                                    // it skips ASSIGN_JOIN
    std::string query_kind;                         // see worker.cpp / README
    std::string right_path;                      // Q1/Q2: zone CSV path;
                                                    // Q3/Q4: right-side filelist URL
    std::vector<std::string> right_partition_urls;  // Q3/Q4 only, populated for
                                                    // shuffle (each worker gets a
                                                    // slice); empty for Q1/Q2 and
                                                    // for Q3/Q4 broadcast.
    std::vector<PeerAddr> peers;                    // empty in local mode
};

struct AssignJoinMsg {
    std::vector<int> shard_ids;
    int top_k = 0;
};

struct JoinResultMsg {
    int shard_id = 0;
    // Per-shard top-K: (aggregation_key, value). The aggregation key is
    // a Borough / Zone / service_zone / "PU_borough,DO_borough" string,
    // not the join key.
    std::vector<std::pair<std::string, uint64_t>> top_k;
};

struct ShardRequestMsg {
    int shard_id = 0;
};

// ---------------------------------------------------------------------------
// Framing + serialization helpers (provided)
// ---------------------------------------------------------------------------

struct RawMessage {
    MessageType type;
    std::vector<uint8_t> payload;
};

std::vector<uint8_t> serialize(const RegisterMsg& msg);
std::vector<uint8_t> serialize(const AssignPartitionMsg& msg);
std::vector<uint8_t> serialize(const AssignJoinMsg& msg);
std::vector<uint8_t> serialize(const JoinResultMsg& msg);
std::vector<uint8_t> serialize(const ShardRequestMsg& msg);
std::vector<uint8_t> serialize_simple(MessageType type);

// Counts maps are used both by the file-based storage backend and by
// SHARD_RESPONSE. Exposed so on-disk and on-wire bytes stay in sync.
std::vector<uint8_t> serialize_counts(
    const std::unordered_map<std::string, uint64_t>& counts);
std::unordered_map<std::string, uint64_t> deserialize_counts(
    const std::vector<uint8_t>& data);

std::vector<uint8_t> wrap_message(MessageType type,
                                  const std::vector<uint8_t>& payload);

RegisterMsg        deserialize_register(const std::vector<uint8_t>& payload);
AssignPartitionMsg deserialize_assign_partition(const std::vector<uint8_t>& payload);
AssignJoinMsg      deserialize_assign_join(const std::vector<uint8_t>& payload);
JoinResultMsg      deserialize_join_result(const std::vector<uint8_t>& payload);
ShardRequestMsg    deserialize_shard_request(const std::vector<uint8_t>& payload);

}  // namespace cbdp
