#pragma once

#include <cstdint>
#include <string>
#include <unordered_map>

namespace cbdp {

// ---------------------------------------------------------------------------
// NYC Taxi Zone Lookup table (data/taxi_zone_lookup.csv).
//
// 265 rows, format:
//   "LocationID","Borough","Zone","service_zone"
//
// Cardinalities (useful when picking the aggregation key):
//   Borough:      7 distinct values (incl. "N/A", "Unknown")
//   Zone:       ~265 distinct values
//   service_zone: 5 distinct values (Yellow Zone, Boro Zone, Airports, EWR, N/A)
// ---------------------------------------------------------------------------

struct ZoneInfo {
    std::string borough;
    std::string zone;
    std::string service_zone;
};

using ZoneTable = std::unordered_map<int /*LocationID*/, ZoneInfo>;

// Load the full zone-lookup CSV. Throws std::runtime_error if the file is
// missing or malformed. Accepts file paths and file:// / http:// URLs.
ZoneTable load_zone_table(const std::string& path);

// Parse a zone CSV out of an in-memory buffer (the raw CSV bytes, exactly
// the file content). Used on workers to deserialize the right side after
// receiving it via the BROADCAST_TABLE message.
ZoneTable parse_zone_table_from_buffer(const std::string& csv_bytes);

// Walk a filelist (HTTP/file:// URL) of normalized yellow/green trip
// CSVs and aggregate every row into a single (PU, DO, MM-DD) bucket map.
// Schema assumed: col 0 = pickup_datetime, 1 = PULocationID, 2 = DOLocationID.
// Coordinator calls this in broadcast mode for Q3/Q4 to materialize the
// right-side aggregate before shipping it to workers via BROADCAST_TABLE.
std::unordered_map<std::string, uint64_t>
load_corridor_counts_from_filelist(const std::string& filelist_url);

// Project the aggregation key from a ZoneInfo for a given query.
//   "top_pu_borough_trips"           -> info.borough
//   "top_do_zone_fare"               -> info.zone
//   "top_pu_borough_by_median_fare"  -> info.borough  (Q0; provided as a
//                                        reference measurement target —
//                                        see README's "Optional bonus: Q0")
//
// The default for unrecognized query_kind is `info.borough`, so unknown
// query strings still produce a sensible (if surprising) answer rather than
// crashing. The lab's coordinator validates the value up front.
std::string project_agg_key(const ZoneInfo& info,
                            const std::string& query_kind);

}  // namespace cbdp
