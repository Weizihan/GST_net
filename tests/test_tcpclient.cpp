#include "LengthHeaderCodec.h"
#include "Server.h"
#include "TcpClient.h"

#include <arpa/inet.h>
#include <cerrno>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {

int pass_count = 0;
int fail_count = 0;

void check(bool condition, const char* name) {
    if (condition) {
        std::printf("PASS  %s\n", name);
        ++pass_count;
    } else {
        std::printf("FAIL  %s\n", name);
        ++fail_count;
    }
}

bool send_all(int fd, const char* data, std::size_t size) {
    std::size_t offset = 0;
    while (offset < size) {
        const ssize_t sent = ::send(fd, data + offset, size - offset, MSG_NOSIGNAL);
        if (sent > 0) {
            offset += static_cast<std::size_t>(sent);
            continue;
        }
        if (sent < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

bool receive_all(int fd, char* data, std::size_t size) {
    std::size_t offset = 0;
    while (offset < size) {
        const ssize_t received = ::recv(fd, data + offset, size - offset, 0);
        if (received > 0) {
            offset += static_cast<std::size_t>(received);
            continue;
        }
        if (received < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

bool send_frame(int fd, const std::string& message) {
    const std::uint32_t length = htonl(static_cast<std::uint32_t>(message.size()));
    return send_all(fd, reinterpret_cast<const char*>(&length), sizeof(length)) &&
           send_all(fd, message.data(), message.size());
}

bool receive_frame(int fd, std::string& message) {
    std::uint32_t network_length = 0;
    if (!receive_all(fd, reinterpret_cast<char*>(&network_length), sizeof(network_length))) {
        return false;
    }
    const std::uint32_t length = ntohl(network_length);
    message.resize(length);
    return length == 0 || receive_all(fd, message.data(), message.size());
}

int create_listener(int& port) {
    const int listener = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) {
        return -1;
    }

    int enabled = 1;
    if (::setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &enabled, sizeof(enabled)) != 0) {
        ::close(listener);
        return -1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = 0;
    if (::bind(listener, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0 ||
        ::listen(listener, 4) != 0) {
        ::close(listener);
        return -1;
    }

    socklen_t length = sizeof(address);
    if (::getsockname(listener, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
        ::close(listener);
        return -1;
    }
    port = static_cast<int>(ntohs(address.sin_port));
    return listener;
}

int connect_to_loopback(int port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        return -1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(static_cast<std::uint16_t>(port));
    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) != 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

} // namespace

int main() {
    ServerConfig constructor_config;
    constructor_config.callback_thread_num = 0;
    Server server(constructor_config);

    ServerConfig init_config;
    init_config.port = 0;
    init_config.engine_num = 1;
    init_config.callback_thread_num = 4;
    check(server.init(init_config), "init argument overrides constructor config");
    check(server.port() > 0, "server reports the assigned port");

    ServerConfig rejected_config = init_config;
    rejected_config.callback_thread_num = 2;
    check(!server.init(rejected_config), "second successful init is rejected");

    Server conflicting_server;
    check(!conflicting_server.init(rejected_config), "a second Server cannot overwrite the shared Loop config");

    server.set_message_callback([](ConnectionPtr connection, std::string data) {
        connection->send(data);
    });

    std::atomic<bool> server_run_result{false};
    std::thread server_thread([&server, &server_run_result]() {
        server_run_result = server.run();
    });

    const int raw_client = connect_to_loopback(server.port());
    check(raw_client >= 0, "raw client connects to Server");
    if (raw_client >= 0) {
        check(send_frame(raw_client, "hello server"), "raw client sends a framed message");
        std::string response;
        check(receive_frame(raw_client, response) && response == "hello server", "Server returns the framed message");
        ::close(raw_client);
    }

    {
        TcpClient first_client(std::make_unique<LengthHeaderCodec>());
        TcpClient second_client(std::make_unique<LengthHeaderCodec>());
        std::mutex response_mutex;
        std::condition_variable response_condition;
        std::string first_response;
        std::string second_response;

        first_client.set_message_callback([&](ConnectionPtr, std::string data) {
            std::lock_guard<std::mutex> lock(response_mutex);
            first_response = std::move(data);
            response_condition.notify_all();
        });
        second_client.set_message_callback([&](ConnectionPtr, std::string data) {
            std::lock_guard<std::mutex> lock(response_mutex);
            second_response = std::move(data);
            response_condition.notify_all();
        });

        check(first_client.connect("127.0.0.1", server.port()), "first TcpClient shares the Server runtime");
        check(second_client.connect("127.0.0.1", server.port()), "second TcpClient shares the Server runtime");
        check(first_client.send("first"), "first TcpClient sends through the shared runtime");
        check(second_client.send("second"), "second TcpClient sends through the shared runtime");
        {
            std::unique_lock<std::mutex> lock(response_mutex);
            const bool received = response_condition.wait_for(lock, 3s, [&]() {
                return first_response == "first" && second_response == "second";
            });
            check(received, "multiple TcpClients receive responses on one EventLoop");
        }
        first_client.close();
        second_client.close();
    }

    server.stop();
    server_thread.join();
    check(server_run_result.load(), "Server stops cleanly");

    int raw_server_port = 0;
    const int listener = create_listener(raw_server_port);
    check(listener >= 0, "raw echo listener starts");

    std::atomic<bool> raw_server_result{false};
    std::thread raw_server_thread([listener, &raw_server_result]() {
        const int client = ::accept(listener, nullptr, nullptr);
        if (client >= 0) {
            std::string request;
            if (receive_frame(client, request) && send_frame(client, request)) {
                raw_server_result = true;
            }
            char byte = 0;
            while (::recv(client, &byte, sizeof(byte), 0) < 0 && errno == EINTR) {
            }
            ::close(client);
        }
        ::close(listener);
    });

    if (listener >= 0) {
        TcpClient client(std::make_unique<LengthHeaderCodec>());
        std::mutex response_mutex;
        std::condition_variable response_condition;
        std::string response;
        std::atomic<bool> close_fired{false};
        client.set_message_callback([&](ConnectionPtr, std::string data) {
            std::lock_guard<std::mutex> lock(response_mutex);
            response = std::move(data);
            response_condition.notify_one();
        });
        client.set_close_callback([&close_fired](ConnectionPtr) {
            close_fired = true;
        });

        check(client.connect("127.0.0.1", raw_server_port), "TcpClient connects to raw server");
        check(client.send("hello client"), "TcpClient sends a framed message");
        {
            std::unique_lock<std::mutex> lock(response_mutex);
            const bool received = response_condition.wait_for(lock, 3s, [&response]() {
                return !response.empty();
            });
            check(received && response == "hello client", "TcpClient receives the framed response");
        }
        client.close();
        check(!close_fired.load(), "active close does not invoke the close callback");
    }

    raw_server_thread.join();
    check(raw_server_result.load(), "raw echo server completes the exchange");

    std::printf("---\n%d passed, %d failed\n", pass_count, fail_count);
    return fail_count == 0 ? 0 : 1;
}
