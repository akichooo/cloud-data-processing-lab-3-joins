#include "common/networking.h"

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>

namespace cbdp {

Connection::Connection(int fd) : fd_(fd) {}
Connection::~Connection() { close(); }
Connection::Connection(Connection&& o) noexcept : fd_(o.fd_) { o.fd_ = -1; }
Connection& Connection::operator=(Connection&& o) noexcept {
    if (this != &o) { close(); fd_ = o.fd_; o.fd_ = -1; }
    return *this;
}

void Connection::close() { if (fd_ >= 0) { ::close(fd_); fd_ = -1; } }

void Connection::send_message(const std::vector<uint8_t>& data) {
    size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = ::send(fd_, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) throw std::runtime_error("send failed: " + std::string(strerror(errno)));
        sent += static_cast<size_t>(n);
    }
}

bool Connection::recv_exact(uint8_t* buf, size_t n) {
    size_t got = 0;
    while (got < n) {
        ssize_t r = ::recv(fd_, buf + got, n - got, 0);
        if (r < 0) throw std::runtime_error("recv failed: " + std::string(strerror(errno)));
        if (r == 0) return false;
        got += static_cast<size_t>(r);
    }
    return true;
}

std::optional<RawMessage> Connection::recv_message() {
    uint8_t hdr[5];
    if (!recv_exact(hdr, 5)) return std::nullopt;
    RawMessage msg;
    msg.type = static_cast<MessageType>(hdr[0]);
    uint32_t len = (uint32_t(hdr[1]) << 24) | (uint32_t(hdr[2]) << 16) |
                   (uint32_t(hdr[3]) << 8)  |  uint32_t(hdr[4]);
    msg.payload.resize(len);
    if (len > 0 && !recv_exact(msg.payload.data(), len))
        throw std::runtime_error("connection closed mid-message");
    return msg;
}

Server::Server(uint16_t port) : port_(port) {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) throw std::runtime_error("socket() failed");
    int opt = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    sockaddr_in addr{}; addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY; addr.sin_port = htons(port);
    if (::bind(listen_fd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
        ::close(listen_fd_); throw std::runtime_error("bind() failed on port " + std::to_string(port));
    }
    if (::listen(listen_fd_, 32) < 0) {
        ::close(listen_fd_); throw std::runtime_error("listen() failed");
    }
}

Server::~Server() { if (listen_fd_ >= 0) ::close(listen_fd_); }

Connection Server::accept_connection() {
    sockaddr_in ca{}; socklen_t len = sizeof(ca);
    int fd = ::accept(listen_fd_, (sockaddr*)&ca, &len);
    if (fd < 0) throw std::runtime_error("accept() failed");
    return Connection(fd);
}

Connection connect_to(const std::string& host, uint16_t port) {
    addrinfo hints{}; hints.ai_family = AF_INET; hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0)
        throw std::runtime_error("getaddrinfo failed for " + host);
    int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) { freeaddrinfo(res); throw std::runtime_error("socket() failed"); }
    if (::connect(fd, res->ai_addr, res->ai_addrlen) < 0) {
        ::close(fd); freeaddrinfo(res);
        throw std::runtime_error("connect() failed to " + host + ":" + std::to_string(port));
    }
    freeaddrinfo(res);
    return Connection(fd);
}

}  // namespace cbdp
