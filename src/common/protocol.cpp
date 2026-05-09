#include "common/protocol.h"

#include <stdexcept>

namespace cbdp {

namespace {

void append_u16(std::vector<uint8_t>& buf, uint16_t val) {
    buf.push_back(static_cast<uint8_t>((val >> 8) & 0xFF));
    buf.push_back(static_cast<uint8_t>( val       & 0xFF));
}

uint16_t read_u16(const uint8_t*& data) {
    uint16_t val = (static_cast<uint16_t>(data[0]) << 8) |
                    static_cast<uint16_t>(data[1]);
    data += 2;
    return val;
}

void append_u32(std::vector<uint8_t>& buf, uint32_t val) {
    buf.push_back(static_cast<uint8_t>((val >> 24) & 0xFF));
    buf.push_back(static_cast<uint8_t>((val >> 16) & 0xFF));
    buf.push_back(static_cast<uint8_t>((val >>  8) & 0xFF));
    buf.push_back(static_cast<uint8_t>((val      ) & 0xFF));
}

uint32_t read_u32(const uint8_t*& data) {
    uint32_t val = (static_cast<uint32_t>(data[0]) << 24) |
                   (static_cast<uint32_t>(data[1]) << 16) |
                   (static_cast<uint32_t>(data[2]) <<  8) |
                   (static_cast<uint32_t>(data[3]));
    data += 4;
    return val;
}

void append_u64(std::vector<uint8_t>& buf, uint64_t val) {
    for (int i = 56; i >= 0; i -= 8)
        buf.push_back(static_cast<uint8_t>((val >> i) & 0xFF));
}

uint64_t read_u64(const uint8_t*& data) {
    uint64_t val = 0;
    for (int i = 0; i < 8; ++i)
        val = (val << 8) | static_cast<uint64_t>(data[i]);
    data += 8;
    return val;
}

void append_string(std::vector<uint8_t>& buf, const std::string& s) {
    append_u32(buf, static_cast<uint32_t>(s.size()));
    buf.insert(buf.end(), s.begin(), s.end());
}

std::string read_string(const uint8_t*& data) {
    uint32_t len = read_u32(data);
    std::string s(reinterpret_cast<const char*>(data), len);
    data += len;
    return s;
}

}  // namespace

// ---------------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------------

std::vector<uint8_t> wrap_message(MessageType type,
                                  const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> buf;
    buf.reserve(1 + 4 + payload.size());
    buf.push_back(static_cast<uint8_t>(type));
    append_u32(buf, static_cast<uint32_t>(payload.size()));
    buf.insert(buf.end(), payload.begin(), payload.end());
    return buf;
}

std::vector<uint8_t> serialize_simple(MessageType type) {
    return wrap_message(type, {});
}

// ---------------------------------------------------------------------------
// Counts map (shared by file-based storage and SHARD_RESPONSE).
// Layout:
//   [num_entries: u32]
//   for each entry: [key_len: u32][key bytes][value: u64]
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize_counts(
    const std::unordered_map<std::string, uint64_t>& counts) {
    std::vector<uint8_t> buf;
    append_u32(buf, static_cast<uint32_t>(counts.size()));
    for (const auto& [key, val] : counts) {
        append_string(buf, key);
        append_u64(buf, val);
    }
    return buf;
}

std::unordered_map<std::string, uint64_t> deserialize_counts(
    const std::vector<uint8_t>& data) {
    std::unordered_map<std::string, uint64_t> map;
    if (data.empty()) return map;
    const uint8_t* ptr = data.data();
    uint32_t n = read_u32(ptr);
    map.reserve(n);
    for (uint32_t i = 0; i < n; ++i) {
        std::string key = read_string(ptr);
        uint64_t val = read_u64(ptr);
        map[std::move(key)] = val;
    }
    return map;
}

// ---------------------------------------------------------------------------
// RegisterMsg
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize(const RegisterMsg& msg) {
    std::vector<uint8_t> payload;
    append_string(payload, msg.worker_id);
    append_string(payload, msg.peer_host);
    append_u16(payload, msg.peer_port);
    return wrap_message(MessageType::REGISTER, payload);
}

RegisterMsg deserialize_register(const std::vector<uint8_t>& payload) {
    const uint8_t* data = payload.data();
    RegisterMsg msg;
    msg.worker_id = read_string(data);
    msg.peer_host = read_string(data);
    msg.peer_port = read_u16(data);
    return msg;
}

// ---------------------------------------------------------------------------
// AssignPartitionMsg
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize(const AssignPartitionMsg& msg) {
    std::vector<uint8_t> payload;
    append_u32(payload, static_cast<uint32_t>(msg.left_partition_urls.size()));
    for (const auto& u : msg.left_partition_urls) append_string(payload, u);
    append_u32(payload, static_cast<uint32_t>(msg.num_shards));
    append_u32(payload, static_cast<uint32_t>(msg.top_k));
    append_string(payload, msg.query_kind);
    append_string(payload, msg.right_path);
    append_u32(payload, static_cast<uint32_t>(msg.right_partition_urls.size()));
    for (const auto& u : msg.right_partition_urls) append_string(payload, u);
    append_u32(payload, static_cast<uint32_t>(msg.peers.size()));
    for (const auto& p : msg.peers) {
        append_string(payload, p.worker_id);
        append_string(payload, p.host);
        append_u16(payload, p.port);
    }
    return wrap_message(MessageType::ASSIGN_PARTITION, payload);
}

AssignPartitionMsg deserialize_assign_partition(const std::vector<uint8_t>& payload) {
    const uint8_t* data = payload.data();
    AssignPartitionMsg msg;
    uint32_t n = read_u32(data);
    msg.left_partition_urls.reserve(n);
    for (uint32_t i = 0; i < n; ++i)
        msg.left_partition_urls.push_back(read_string(data));
    msg.num_shards    = static_cast<int>(read_u32(data));
    msg.top_k         = static_cast<int>(read_u32(data));
    msg.query_kind    = read_string(data);
    msg.right_path = read_string(data);
    uint32_t r = read_u32(data);
    msg.right_partition_urls.reserve(r);
    for (uint32_t i = 0; i < r; ++i)
        msg.right_partition_urls.push_back(read_string(data));
    uint32_t m = read_u32(data);
    msg.peers.reserve(m);
    for (uint32_t i = 0; i < m; ++i) {
        PeerAddr p;
        p.worker_id = read_string(data);
        p.host      = read_string(data);
        p.port      = read_u16(data);
        msg.peers.push_back(std::move(p));
    }
    return msg;
}

// ---------------------------------------------------------------------------
// AssignJoinMsg
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize(const AssignJoinMsg& msg) {
    std::vector<uint8_t> payload;
    append_u32(payload, static_cast<uint32_t>(msg.shard_ids.size()));
    for (int id : msg.shard_ids) append_u32(payload, static_cast<uint32_t>(id));
    append_u32(payload, static_cast<uint32_t>(msg.top_k));
    return wrap_message(MessageType::ASSIGN_JOIN, payload);
}

AssignJoinMsg deserialize_assign_join(const std::vector<uint8_t>& payload) {
    const uint8_t* data = payload.data();
    AssignJoinMsg msg;
    uint32_t n = read_u32(data);
    msg.shard_ids.reserve(n);
    for (uint32_t i = 0; i < n; ++i)
        msg.shard_ids.push_back(static_cast<int>(read_u32(data)));
    msg.top_k = static_cast<int>(read_u32(data));
    return msg;
}

// ---------------------------------------------------------------------------
// JoinResultMsg
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize(const JoinResultMsg& msg) {
    std::vector<uint8_t> payload;
    append_u32(payload, static_cast<uint32_t>(msg.shard_id));
    append_u32(payload, static_cast<uint32_t>(msg.top_k.size()));
    for (const auto& [agg_key, value] : msg.top_k) {
        append_string(payload, agg_key);
        append_u64(payload, value);
    }
    return wrap_message(MessageType::JOIN_RESULT, payload);
}

JoinResultMsg deserialize_join_result(const std::vector<uint8_t>& payload) {
    const uint8_t* data = payload.data();
    JoinResultMsg msg;
    msg.shard_id = static_cast<int>(read_u32(data));
    uint32_t n = read_u32(data);
    msg.top_k.reserve(n);
    for (uint32_t i = 0; i < n; ++i) {
        std::string key = read_string(data);
        uint64_t v = read_u64(data);
        msg.top_k.emplace_back(std::move(key), v);
    }
    return msg;
}

// ---------------------------------------------------------------------------
// ShardRequestMsg
// ---------------------------------------------------------------------------

std::vector<uint8_t> serialize(const ShardRequestMsg& msg) {
    std::vector<uint8_t> payload;
    append_u32(payload, static_cast<uint32_t>(msg.shard_id));
    return wrap_message(MessageType::SHARD_REQUEST, payload);
}

ShardRequestMsg deserialize_shard_request(const std::vector<uint8_t>& payload) {
    const uint8_t* data = payload.data();
    ShardRequestMsg msg;
    msg.shard_id = static_cast<int>(read_u32(data));
    return msg;
}

}  // namespace cbdp
