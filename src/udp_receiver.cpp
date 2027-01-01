#include "quant_feed/udp_receiver.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#if defined(__linux__)
#include <pthread.h>
#endif

namespace quant_feed {

UDPReceiver::UDPReceiver(const MulticastConfig& config, size_t ring_capacity)
    : config_(config), ring_(ring_capacity) {}

UDPReceiver::~UDPReceiver() {
    stop();
}

bool UDPReceiver::start() {
    if (running_.load()) return true;
    if (network_thread_.joinable()) {
        // A previous run was stopped; reap its thread before starting again.
        network_thread_.join();
    }

    const int fd = create_socket();
    if (fd < 0) return false;

    if (!configure_socket(fd) || !join_multicast(fd)) {
        ::close(fd);
        return false;
    }
    socket_fd_ = fd;

    running_.store(true);
    try {
        network_thread_ = std::thread(&UDPReceiver::run, this);
    } catch (...) {
        running_.store(false);
        ::close(socket_fd_);
        socket_fd_ = -1;
        return false;
    }

#if defined(__linux__)
    pthread_setname_np(network_thread_.native_handle(), "udp-receiver");
#endif
    return true;
}

void UDPReceiver::stop() {
    if (running_.exchange(false)) {
        const int fd = socket_fd_;
        if (fd >= 0) {
            // Wake the poll()/recvmsg() loop.
            ::shutdown(fd, SHUT_RD);
        }
    }
    if (network_thread_.joinable()) {
        network_thread_.join();
    }
    if (socket_fd_ >= 0) {
        ::close(socket_fd_);
        socket_fd_ = -1;
    }
}

void UDPReceiver::run() {
    const int fd = socket_fd_;
    UDPPacket packet;
    sockaddr_in src_addr{};
    char control[CMSG_SPACE(sizeof(struct timespec))];

    while (running_.load(std::memory_order_relaxed)) {
        pollfd pfd{fd, POLLIN, 0};
        const int pr = ::poll(&pfd, 1, 50);
        if (pr < 0) {
            if (errno == EINTR) continue;
            stats_.socket_errors.fetch_add(1, std::memory_order_relaxed);
            continue;
        }
        if (pr == 0) continue;  // timeout; re-check running_

        // Drain everything currently queued.
        for (;;) {
            if (!running_.load(std::memory_order_relaxed)) return;

            msghdr msg{};
            iovec iov{};
            iov.iov_base = packet.data;
            iov.iov_len = UDPPacket::MAX_SIZE;
            msg.msg_name = &src_addr;
            msg.msg_namelen = sizeof(src_addr);
            msg.msg_iov = &iov;
            msg.msg_iovlen = 1;
            msg.msg_control = control;
            msg.msg_controllen = sizeof(control);

            const ssize_t n = ::recvmsg(fd, &msg, 0);
            if (n < 0) {
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;  // drained
                if (errno == EINTR) continue;
                stats_.socket_errors.fetch_add(1, std::memory_order_relaxed);
                break;
            }

            packet.len = static_cast<size_t>(n);
            packet.src_ip = ntohl(src_addr.sin_addr.s_addr);
            packet.src_port = ntohs(src_addr.sin_port);
            packet.recv_timestamp_ns = static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count());

            if (msg.msg_controllen > 0) {
                for (cmsghdr* cmsg = CMSG_FIRSTHDR(&msg); cmsg;
                     cmsg = CMSG_NXTHDR(&msg, cmsg)) {
                    if (cmsg->cmsg_level == SOL_SOCKET &&
                        cmsg->cmsg_type == SO_TIMESTAMPNS &&
                        cmsg->cmsg_len >= CMSG_LEN(sizeof(struct timespec))) {
                        struct timespec ts;
                        std::memcpy(&ts, CMSG_DATA(cmsg), sizeof(ts));
                        packet.recv_timestamp_ns =
                            static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
                            static_cast<uint64_t>(ts.tv_nsec);
                        break;
                    }
                }
            }

            if (callback_) {
                callback_(packet);
                stats_.packets_received.fetch_add(1, std::memory_order_relaxed);
                stats_.bytes_received.fetch_add(packet.len, std::memory_order_relaxed);
            } else if (!ring_.try_push(packet)) {
                stats_.buffer_full_count.fetch_add(1, std::memory_order_relaxed);
                stats_.packets_dropped.fetch_add(1, std::memory_order_relaxed);
            } else {
                stats_.packets_received.fetch_add(1, std::memory_order_relaxed);
                stats_.bytes_received.fetch_add(packet.len, std::memory_order_relaxed);
            }
        }
    }
}

int UDPReceiver::create_socket() {
    const int fd = ::socket(AF_INET, SOCK_DGRAM, 0);
    if (fd < 0) return -1;

    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

bool UDPReceiver::configure_socket(int fd) {
    // Buffer sizes and busy-poll are best-effort: unprivileged users may be
    // refused larger buffers / SO_BUSY_POLL, and the receiver still works.
    if (config_.recv_buffer_size > 0) {
        const int sz = config_.recv_buffer_size;
        (void)::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &sz, sizeof(sz));
    }
    if (config_.reuse_port) {
        const int reuse = 1;
        (void)::setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &reuse, sizeof(reuse));
    }
#ifdef SO_BUSY_POLL
    if (config_.busy_poll) {
        const int usec = config_.busy_poll_us;
        (void)::setsockopt(fd, SOL_SOCKET, SO_BUSY_POLL, &usec, sizeof(usec));
    }
#endif
    const int ts = 1;
    (void)::setsockopt(fd, SOL_SOCKET, SO_TIMESTAMPNS, &ts, sizeof(ts));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config_.port);
    if (config_.local_ip.empty()) {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else if (::inet_pton(AF_INET, config_.local_ip.c_str(), &addr.sin_addr) != 1) {
        return false;
    }

    return ::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0;
}

bool UDPReceiver::join_multicast(int fd) {
    ip_mreq mreq{};
    if (::inet_pton(AF_INET, config_.multicast_ip.c_str(), &mreq.imr_multiaddr) != 1) {
        return false;
    }
    if (config_.local_ip.empty()) {
        mreq.imr_interface.s_addr = htonl(INADDR_ANY);
    } else if (::inet_pton(AF_INET, config_.local_ip.c_str(), &mreq.imr_interface) != 1) {
        return false;
    }
    return ::setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq, sizeof(mreq)) == 0;
}

}  // namespace quant_feed
