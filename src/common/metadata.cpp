#include "common/metadata.h"
#include "common/http.h"

#include <fstream>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <unordered_map>
#include <vector>

namespace cbdp {

namespace {

// Tiny CSV parser. Handles the quoting style used by the published Taxi
// Zone Lookup file: every field is wrapped in double quotes; no embedded
// commas or escaped quotes. (If you ever need to swap in a stricter parser,
// drop in a CSV library — the rest of this file doesn't care.)
std::vector<std::string> split_csv_line(const std::string& line) {
    std::vector<std::string> fields;
    std::string field;
    bool in_quotes = false;

    for (char c : line) {
        if (c == '"') {
            in_quotes = !in_quotes;
        } else if (c == ',' && !in_quotes) {
            fields.push_back(std::move(field));
            field.clear();
        } else {
            field.push_back(c);
        }
    }
    fields.push_back(std::move(field));
    return fields;
}

}  // namespace

ZoneTable load_zone_table(const std::string& path) {
    // Accept URLs (file://, http://, https://) as well as plain paths.
    // For URLs we go through fetch_url so the same code works whether
    // the zone CSV is on disk, in /mnt/taxi, or hosted at db.in.tum.de.
    std::stringstream buf;
    bool is_url = path.rfind("file://", 0) == 0 ||
                  path.rfind("http://", 0) == 0 ||
                  path.rfind("https://", 0) == 0;
    if (is_url) {
        try {
            buf = fetch_url(path);
        } catch (const std::exception& e) {
            throw std::runtime_error("metadata: fetch failed for " + path + ": " + e.what());
        }
    } else {
        std::ifstream in(path);
        if (!in) throw std::runtime_error("metadata: cannot open " + path);
        buf << in.rdbuf();
    }

    return parse_zone_table_from_buffer(buf.str());
}

ZoneTable parse_zone_table_from_buffer(const std::string& csv_bytes) {
    std::stringstream buf(csv_bytes);
    std::string line;
    if (!std::getline(buf, line)) {
        throw std::runtime_error("metadata: empty buffer");
    }
    // Header expected: "LocationID","Borough","Zone","service_zone"

    ZoneTable table;
    while (std::getline(buf, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        if (line.empty()) continue;

        auto fields = split_csv_line(line);
        if (fields.size() < 4) continue;

        try {
            int loc_id = std::stoi(fields[0]);
            ZoneInfo info{
                .borough      = fields[1],
                .zone         = fields[2],
                .service_zone = fields[3],
            };
            table.emplace(loc_id, std::move(info));
        } catch (const std::exception&) {
            // Skip malformed rows rather than abort the whole load.
            continue;
        }
    }

    if (table.empty()) {
        throw std::runtime_error("metadata: no valid rows in buffer");
    }
    return table;
}

// ---------------------------------------------------------------------------
// Corridor-day right-side loader (Q3/Q4)
// ---------------------------------------------------------------------------
//
// Inline trip-row parser hard-coded for the normalized yellow/green schema
// (col 0 = pickup_datetime, col 1 = PU, col 2 = DO). Avoids a dependency
// on worker.cpp's TripRowFormat for what the coordinator needs.
namespace {
inline bool extract_trip_corridor_key(const std::string& line, std::string& out) {
    auto first  = line.find(',');                     if (first  == std::string::npos) return false;
    auto second = line.find(',', first + 1);          if (second == std::string::npos) return false;
    auto third  = line.find(',', second + 1);         if (third  == std::string::npos) return false;
    if (first < 10) return false;        // need full YYYY-MM-DD prefix
    out.clear();
    out.reserve((second - first) + (third - second) + 6);
    out.append(line, first + 1,  second - first - 1)  // PU
       .append(",")
       .append(line, second + 1, third  - second - 1) // DO
       .append(",")
       .append(line, 5, 5);                           // MM-DD
    return true;
}
}  // namespace

std::unordered_map<std::string, uint64_t>
load_corridor_counts_from_filelist(const std::string& filelist_url) {
    std::unordered_map<std::string, uint64_t> out;
    auto urls = fetch_filelist(filelist_url);
    std::string line, key;
    for (const auto& url : urls) {
        std::stringstream body;
        try {
            body = fetch_url(url);
        } catch (const std::exception& e) {
            std::cerr << "[load_corridor_counts] " << url << ": " << e.what() << "\n";
            continue;
        }
        if (!std::getline(body, line)) continue;  // header
        while (std::getline(body, line)) {
            if (line.empty()) continue;
            if (line.back() == '\r') line.pop_back();
            if (extract_trip_corridor_key(line, key)) ++out[key];
        }
    }
    return out;
}

std::string project_agg_key(const ZoneInfo& info,
                            const std::string& query_kind) {
    if (query_kind == "top_pu_borough_trips")  return info.borough;
    if (query_kind == "top_do_zone_fare")      return info.zone;
    if (query_kind == "top_service_zone_night") return info.service_zone;
    // top_borough_pairs is built by the worker from PU and DO ZoneInfo
    // separately; this helper isn't called for that query. Default to
    // `borough` so misuse still produces a printable value.
    return info.borough;
}

}  // namespace cbdp
