#include "common/storage.h"

#include <cassert>
#include <filesystem>
#include <iostream>
#include <unordered_map>

using namespace cbdp;
namespace fs = std::filesystem;

static const std::string kBase = "/tmp/cbdp_lab3_test_storage";

void test_local_log_shard_roundtrip() {
    fs::remove_all(kBase);
    LocalDirStorage s(kBase);

    std::unordered_map<std::string, uint64_t> w1 = {{"100", 100}, {"161", 50}};
    std::unordered_map<std::string, uint64_t> w2 = {{"100", 200}, {"237", 30}};

    s.write_shard("logs", 0, "worker-1", w1);
    s.write_shard("logs", 0, "worker-2", w2);

    auto partials = s.read_shard("logs", 0);
    assert(partials.size() == 2);

    std::unordered_map<std::string, uint64_t> merged;
    for (auto& p : partials)
        for (auto& [k, v] : p) merged[k] += v;

    assert(merged["100"] == 300);
    assert(merged["161"] == 50);
    assert(merged["237"] == 30);

    s.clear();
    std::cout << "PASS: test_local_log_shard_roundtrip\n";
}

void test_subdir_isolation() {
    fs::remove_all(kBase);
    LocalDirStorage s(kBase);

    s.write_shard("logs", 3, "w1", {{"100", 1}});
    s.write_shard("meta", 3, "w1", {{"100", 1}});

    auto logs = s.read_shard("logs", 3);
    auto meta = s.read_shard("meta", 3);
    assert(logs.size() == 1);
    assert(meta.size() == 1);

    // Reading a wrong subdir for the same shard_id finds nothing.
    auto wrong = s.read_shard("nope", 3);
    assert(wrong.empty());

    s.clear();
    std::cout << "PASS: test_subdir_isolation\n";
}

void test_clear_removes_everything() {
    fs::remove_all(kBase);
    LocalDirStorage s(kBase);
    s.write_shard("logs", 0, "w1", {{"100", 1}});
    s.write_shard("meta", 1, "w2", {{"161", 1}});
    s.clear();
    assert(s.read_shard("logs", 0).empty());
    assert(s.read_shard("meta", 1).empty());
    std::cout << "PASS: test_clear_removes_everything\n";
}

int main() {
    test_local_log_shard_roundtrip();
    test_subdir_isolation();
    test_clear_removes_everything();
    std::cout << "\nAll storage tests passed.\n";
    fs::remove_all(kBase);
    return 0;
}
