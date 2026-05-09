#include "common/http.h"

#include <curl/curl.h>

#include <sstream>
#include <stdexcept>
#include <string>

namespace cbdp {

CurlGlobalSetup::CurlGlobalSetup() {
    curl_global_init(CURL_GLOBAL_ALL);
}

CurlGlobalSetup::~CurlGlobalSetup() {
    curl_global_cleanup();
}

static size_t write_to_stringstream(char* data, size_t size, size_t nmemb,
                                    void* userdata) {
    auto& ss = *static_cast<std::stringstream*>(userdata);
    ss.write(data, static_cast<std::streamsize>(size * nmemb));
    return size * nmemb;
}

std::stringstream fetch_url(const std::string& url) {
    CURL* curl = curl_easy_init();
    if (!curl)
        throw std::runtime_error("curl_easy_init failed");

    std::stringstream response;
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, write_to_stringstream);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
    curl_easy_setopt(curl, CURLOPT_FOLLOWLOCATION, 1L);
    curl_easy_setopt(curl, CURLOPT_FAILONERROR, 1L);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 120L);

    CURLcode res = curl_easy_perform(curl);
    curl_easy_cleanup(curl);

    if (res != CURLE_OK)
        throw std::runtime_error("HTTP fetch failed for " + url + ": " +
                                 curl_easy_strerror(res));

    return response;
}

std::vector<std::string> fetch_filelist(const std::string& filelist_url) {
    auto stream = fetch_url(filelist_url);

    std::vector<std::string> urls;
    std::string line;
    while (std::getline(stream, line)) {
        if (!line.empty() && line.back() == '\r')
            line.pop_back();
        if (!line.empty())
            urls.push_back(line);
    }

    return urls;
}

}  // namespace cbdp
