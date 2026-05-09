#include "common/metadata.h"

#include <cassert>
#include <fstream>
#include <iostream>
#include <string>

using namespace cbdp;

static const std::string kPath = "/tmp/cbdp_lab3_test_zone_lookup.csv";

void write_fixture() {
    std::ofstream out(kPath);
    out << R"("LocationID","Borough","Zone","service_zone")" << "\n"
        << R"(1,"EWR","Newark Airport","EWR")" << "\n"
        << R"(2,"Queens","Jamaica Bay","Boro Zone")" << "\n"
        << R"(4,"Manhattan","Alphabet City","Yellow Zone")" << "\n"
        << R"(132,"Queens","JFK Airport","Airports")" << "\n";
}

void test_load_basic() {
    write_fixture();
    auto t = load_zone_table(kPath);
    assert(t.size() == 4);

    auto it = t.find(132);
    assert(it != t.end());
    assert(it->second.borough == "Queens");
    assert(it->second.zone == "JFK Airport");
    assert(it->second.service_zone == "Airports");

    std::cout << "PASS: test_load_basic\n";
}

void test_project_agg_key() {
    ZoneInfo info{"Manhattan", "Times Sq/Theatre District", "Yellow Zone"};

    assert(project_agg_key(info, "top_pu_borough_trips")    == "Manhattan");
    assert(project_agg_key(info, "top_do_zone_fare")         == "Times Sq/Theatre District");
    assert(project_agg_key(info, "top_service_zone_night")   == "Yellow Zone");
    // Unknown query falls back to borough.
    assert(project_agg_key(info, "unknown_query")            == "Manhattan");

    std::cout << "PASS: test_project_agg_key\n";
}

void test_load_real_file_if_present() {
    // Best-effort: try loading the lab's checked-in CSV if running from the
    // build directory. Skip silently if not found.
    try {
        auto t = load_zone_table("../data/taxi_zone_lookup.csv");
        assert(t.size() > 200);
        std::cout << "PASS: test_load_real_file_if_present (loaded "
                  << t.size() << " zones)\n";
    } catch (const std::exception&) {
        std::cout << "SKIP: test_load_real_file_if_present (not run from build dir)\n";
    }
}

int main() {
    test_load_basic();
    test_project_agg_key();
    test_load_real_file_if_present();
    std::cout << "\nAll metadata tests passed.\n";
    std::remove(kPath.c_str());
    return 0;
}
