#include "quant_feed/udp_receiver.hpp"
#include <cstring>
#include <chrono>
#include <thread>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>

namespace quant_feed {

UDPReceiver::UDPReceiver(const MulticastConfig& config, size_t ring_capacity)
    : config_(config), ring_() {
    (void)ring_capacity; // Using fixed capacity in template
}

UDPReceiver::~UDPReceiver() {
    stop();
}

bool UDPReceiver::start() {
    if (running_.load()) return true;

    socket_fd_ = create_socket();
    if (socket_fd_ < 0) {
        return false;
    }

    configure_socket(socket_fd_);
    join_multicast(socket_fd_);

    running_.store(true);
    network_thread_ = std::thread(&UDPReceiver::run, this);
    
    // Set thread name for debugging
    #ifdef __linux__
    pthread_setname_np(network_thread_.native_handle(), "udp-receiver");
    #endif

    return true;
}

void UDPReceiver::stop() {
    if (!running_.load()) return;
    
    running_.store(false);
    if (socket_fd_ >= 0) {
        shutdown(socket_fd_, SHUT_RD);
    }
    if (network_thread_.joinable()) {
        network_thread_.join();
    }
    if (socket_fd_ >= 0) {
        close(socket_fd_);
        socket_fd_ = -1;
    }
}

void UDPReceiver::run() {
    UDPPacket packet;
    sockaddr_in src_addr;
    socklen_t addr_len = sizeof(src_addr);
    
    // For timestamp
    struct msghdr msg;
    struct iovec iov;
    char control[CMSG_SPACE(sizeof(struct timespec))];
    
    iov.iov_base = packet.data;
    iov.iov_len = UDPPacket::MAX_SIZE;
    
    msg.msg_name = &src_addr;
    msg.msg_namelen = addr_len;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);
    msg.msg_flags = 0;

    while (running_.load()) {
        ssize_t n = recvmsg(socket_fd_, &msg, 0);
        
        if (n < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
                continue;
            }
            stats_.socket_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }

        if (n == 0) continue;

        packet.len = static_cast<size_t>(n);
        packet.recv_timestamp_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        
        char ip_str[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &src_addr.sin_addr, ip_str, sizeof(ip_str));
        packet.src_ip = ip_str;
        packet.src_port = ntohs(src_addr.sin_port);

        // Try to extract kernel timestamp if available
        for (struct cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg; cmsg = CMSG_NXTHDR(&msg, cmsg)) {
            if (cmsg->cmsg_level == SOL_SOCKET && cmsg->cmsg_type == SO_TIMESTAMPNS) {
                struct timespec* ts = reinterpret_cast<struct timespec*>(CMSG_DATA(cmsg));
                packet.recv_timestamp_ns = static_cast<uint64_t>(ts->tv_sec) * 1'000'000'000ULL + ts->tv_nsec;
                break;
            }
        }

        // Push to ring buffer
        if (!ring_.try_push(packet)) {
            stats_.buffer_full_count.fetch_add(1, std::memory_order_relaxed);
            stats_.packets_dropped.fetch_add(1, std::memory_order_relaxed);
        } else {
            stats_.packets_received.fetch_add(1, std::memory_order_relaxed);
            stats_.bytes_received.fetch_add(packet.len, std::memory_order_relaxed);
        }

        // Also call callback if set
        if (callback_) {
            callback_(packet);
        }
    }
}

int UDPReceiver::create_socket() {
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;
    
    // Non-blocking
    int flags = fcntl(fd, F_GETFL, 0);
    fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    
    return fd;
}

void UDPReceiver::configure_socket(int fd) {
    // Receive buffer
    if (config_.recv_buffer_size > 0) {
        setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &config_.recv_buffer_size, sizeof(config_.recv_buffer_size));
    }
    
    // Reuse port
    if (config_.reuse_port) {
        int reuse = 1;
        setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &reuse, sizeof(reuse));
    }
    
    // Busy poll for low latency
    if (config_.busy_poll) {
        setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &config_.busy_poll_budget, sizeof(config_.busy_poll_budget));
        int bp = 1;
        setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &bp, sizeof(bp));
    }
    
    // Enable timestamp
    int ts = 1;
    setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &ts, sizeof(ts));
    
    // Bind
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config_.port);
    if (config_.local_ip.empty()) {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else {
        inet_pton(AF_INET, config_.local_ip.c_str(), &addr.sin_addr);
    }
    
    if (bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        // Bind failed
        return;
    }
}

void UDPReceiver::join_multicast(int fd) {
    struct ip_mreq mreq;
    inet_pton(AF_INET, config_.multicast_ip.c_str(), &mreq.imr_multiaddr);
    
    if (config_.local_ip.empty()) {
        mreq.imr_interface.s_addr = htonl(INADDR_ANY);
    } else {
        inet_pton(AF_INET, config_.local_ip.c_str(), &mreq.imr_interface);
    }
    
    setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq));
}

} // namespace quant_feed