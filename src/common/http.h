#pragma once

#include <sstream>
#include <string>
#include <vector>

namespace cbdp {

class CurlGlobalSetup {
public:
    CurlGlobalSetup();
    ~CurlGlobalSetup();
    CurlGlobalSetup(const CurlGlobalSetup&) = delete;
    CurlGlobalSetup& operator=(const CurlGlobalSetup&) = delete;
};

std::stringstream fetch_url(const std::string& url);

std::vector<std::string> fetch_filelist(const std::string& filelist_url);

}  // namespace cbdp
