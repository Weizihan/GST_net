#include "CloseInfo.h"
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
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

using namespace GST::NET;
using namespace std::chrono_literals;

namespace {

int pass_count = 0;
int fail_count = 0;

class FailingCodec final : public Codec {
public:
    std::size_t max_frame_size() const noexcept override {
        return 1024;
    }

    Buffer encode(const std::string&) const override {
        throw std::runtime_error("test encode failure");
    }

    DecodeResult decode(Buffer&) const override {
        return {DecodeStatus::NEED_MORE, {}};
    }
};

class FailingDecodeCodec final : public Codec {
public:
    std::size_t max_frame_size() const noexcept override {
        return 1024;
    }

    Buffer encode(const std::string& message) const override {
        LengthHeaderCodec codec;
        return codec.encode(message);
    }

    DecodeResult decode(Buffer&) const override {
        throw std::runtime_error("test decode failure");
    }
};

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
    check(conflicting_server.init(rejected_config), "a second Server has an independent Loop config");

    server.set_message_callback([](ConnectionPtr connection, std::string data) {
        (void)connection->send(data);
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

        check(first_client.connect("127.0.0.1", server.port()), "first TcpClient owns its runtime");
        check(second_client.connect("127.0.0.1", server.port()), "second TcpClient owns its runtime");
        const SendResult first_send = first_client.send("first");
        const SendResult second_send = second_client.send("second");
        check(first_send.accepted() && first_send.frame_bytes == 9,
              "first TcpClient accepts an encoded frame");
        check(second_send.accepted() && second_send.frame_bytes == 10,
              "second TcpClient accepts an encoded frame");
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

    {
        TcpClient client(std::make_unique<FailingCodec>());
        check(client.connect("127.0.0.1", server.port()),
              "TcpClient with a custom codec shares the Server runtime");
        const SendResult failed = client.send("message");
        check(failed.code == SendCode::encode_failed &&
                  failed.err_msg == "test encode failure" &&
                  !failed.accepted(),
              "TcpClient reports codec exceptions synchronously");
        client.close();
    }

    server.stop();
    server_thread.join();
    check(server_run_result.load(), "Server stops cleanly");

    {
        ServerConfig invalid_config;
        invalid_config.port = 0;
        invalid_config.send_queue.max_queued_messages = 0;
        Server invalid_server;
        check(!invalid_server.init(invalid_config), "Server rejects invalid send queue limits");

        ServerConfig queue_config;
        queue_config.port = 0;
        queue_config.callback_thread_num = 2;
        queue_config.send_queue.max_queued_messages = 2;
        queue_config.send_queue.max_queued_bytes = 100;
        Server queue_server;
        check(queue_server.init(queue_config), "Server accepts bounded send queue limits");

        std::mutex result_mutex;
        std::condition_variable result_condition;
        bool result_ready = false;
        SendResult byte_limited;
        SendResult first_accepted;
        SendResult second_accepted;
        SendResult message_limited;
        CloseInfo application_close;
        bool close_ready = false;
        queue_server.set_close_callback(
            [&](ConnectionPtr, const CloseInfo& close_info) {
                std::lock_guard<std::mutex> lock(result_mutex);
                application_close = close_info;
                close_ready = true;
                result_condition.notify_one();
            });
        queue_server.set_connect_callback([&](ConnectionPtr connection) {
            const SendResult local_byte_limited = connection->send(std::string(97, 'x'));
            const SendResult local_first_accepted = connection->send("a");
            const SendResult local_second_accepted = connection->send("b");
            const SendResult local_message_limited = connection->send("c");
            {
                std::lock_guard<std::mutex> lock(result_mutex);
                byte_limited = local_byte_limited;
                first_accepted = local_first_accepted;
                second_accepted = local_second_accepted;
                message_limited = local_message_limited;
                result_ready = true;
            }
            result_condition.notify_one();
            connection->close(7001, "bounded queue test complete");
        });

        std::atomic<bool> queue_run_result{false};
        std::thread queue_thread([&]() {
            queue_run_result = queue_server.run();
        });

        const int queue_client = connect_to_loopback(queue_server.port());
        check(queue_client >= 0, "raw client connects to bounded queue Server");
        {
            std::unique_lock<std::mutex> lock(result_mutex);
            check(result_condition.wait_for(lock, 3s, [&]() {
                return result_ready;
            }), "bounded queue callback completes");
        }
        check(byte_limited.code == SendCode::queue_full && byte_limited.frame_bytes == 101,
              "send rejects a frame above the byte limit");
        check(first_accepted.accepted() && second_accepted.accepted(),
              "send accepts frames within both queue limits");
        check(message_limited.code == SendCode::queue_full && message_limited.frame_bytes == 5,
              "send rejects a frame above the message limit");
        {
            std::unique_lock<std::mutex> lock(result_mutex);
            check(result_condition.wait_for(lock, 3s, [&]() {
                return close_ready;
            }), "application close callback completes");
        }
        check(application_close.code == CloseCode::application_closed &&
                  application_close.error_code == 7001 &&
                  application_close.error_msg == "bounded queue test complete",
              "application close preserves the user reason");

        if (queue_client >= 0) {
            ::close(queue_client);
        }
        queue_server.stop();
        queue_thread.join();
        check(queue_run_result.load(), "bounded queue Server stops cleanly");
    }

    {
        ServerConfig exception_config;
        exception_config.port = 0;
        exception_config.callback_thread_num = 2;
        Server exception_server;
        check(exception_server.init(exception_config), "exception isolation Server initializes");

        std::mutex close_mutex;
        std::condition_variable close_condition;
        CloseInfo close_info;
        int close_count = 0;
        exception_server.set_close_callback(
            [&](ConnectionPtr, const CloseInfo& info) {
                std::lock_guard<std::mutex> lock(close_mutex);
                close_info = info;
                ++close_count;
                close_condition.notify_one();
            });
        exception_server.set_connect_callback([](ConnectionPtr) {
            throw std::runtime_error("test connect callback failure");
        });

        std::atomic<bool> exception_run_result{false};
        std::thread exception_thread([&]() {
            exception_run_result = exception_server.run();
        });

        const int connect_failure_client = connect_to_loopback(exception_server.port());
        check(connect_failure_client >= 0, "client reaches throwing connect callback");
        {
            std::unique_lock<std::mutex> lock(close_mutex);
            check(close_condition.wait_for(lock, 3s, [&]() {
                return close_count == 1;
            }), "connect callback exception closes only its connection");
        }
        check(close_info.code == CloseCode::callback_error &&
                  close_info.error_msg == "test connect callback failure",
              "connect callback exception reports its close reason");
        if (connect_failure_client >= 0) {
            ::close(connect_failure_client);
        }

        exception_server.set_connect_callback({});
        exception_server.set_message_callback([](ConnectionPtr, std::string) {
            throw std::runtime_error("test message callback failure");
        });
        exception_server.set_close_callback(
            [&](ConnectionPtr, const CloseInfo& info) {
                {
                    std::lock_guard<std::mutex> lock(close_mutex);
                    close_info = info;
                    ++close_count;
                }
                close_condition.notify_one();
                throw std::runtime_error("test close callback failure");
            });

        const int message_failure_client = connect_to_loopback(exception_server.port());
        check(message_failure_client >= 0, "client reaches throwing message callback");
        if (message_failure_client >= 0) {
            check(send_frame(message_failure_client, "trigger"),
                  "client triggers message callback exception");
        }
        {
            std::unique_lock<std::mutex> lock(close_mutex);
            check(close_condition.wait_for(lock, 3s, [&]() {
                return close_count == 2;
            }), "message callback exception closes only its connection");
        }
        check(close_info.code == CloseCode::callback_error &&
                  close_info.error_msg == "test message callback failure",
              "message callback exception reports its close reason");
        if (message_failure_client >= 0) {
            ::close(message_failure_client);
        }

        exception_server.set_message_callback([](ConnectionPtr connection, std::string data) {
            (void)connection->send(data);
        });
        exception_server.set_close_callback({});
        const int healthy_client = connect_to_loopback(exception_server.port());
        check(healthy_client >= 0, "Server accepts a connection after callback exceptions");
        if (healthy_client >= 0) {
            check(send_frame(healthy_client, "still alive"),
                  "healthy connection sends after callback exceptions");
            std::string response;
            check(receive_frame(healthy_client, response) && response == "still alive",
                  "Server continues after callback exceptions");
            ::close(healthy_client);
        }

        exception_server.stop();
        exception_thread.join();
        check(exception_run_result.load(), "exception isolation Server stops cleanly");
    }

    int raw_server_port = 0;
    const int listener = create_listener(raw_server_port);
    check(listener >= 0, "raw echo listener starts");

    std::atomic<bool> raw_server_result{false};
    std::thread raw_server_thread([listener, &raw_server_result]() {
        const int client = ::accept(listener, nullptr, nullptr);
        if (client >= 0) {
            bool success = true;
            for (int index = 0; index < 2; ++index) {
                std::string request;
                if (!receive_frame(client, request) || !send_frame(client, request)) {
                    success = false;
                    break;
                }
            }
            raw_server_result = success;
            char byte = 0;
            while (::recv(client, &byte, sizeof(byte), 0) < 0 && errno == EINTR) {
            }
            ::close(client);
        }
        ::close(listener);
    });

    if (listener >= 0) {
        TcpClientConfig client_queue_config;
        client_queue_config.send_queue.max_queued_messages = 1;
        client_queue_config.send_queue.max_queued_bytes = 16;
        TcpClient client(std::make_unique<LengthHeaderCodec>(12), client_queue_config);
        std::mutex response_mutex;
        std::condition_variable response_condition;
        std::string response;
        std::atomic<bool> close_fired{false};
        client.set_message_callback([&](ConnectionPtr, std::string data) {
            std::lock_guard<std::mutex> lock(response_mutex);
            response = std::move(data);
            response_condition.notify_one();
        });
        client.set_close_callback([&close_fired](ConnectionPtr, const CloseInfo&) {
            close_fired = true;
        });

        check(client.connect("127.0.0.1", raw_server_port), "TcpClient connects to raw server");
        const SendResult oversized = client.send("hello client!");
        check(oversized.code == SendCode::message_too_large && !oversized.accepted(),
              "TcpClient rejects an oversized message synchronously");
        const SendResult accepted = client.send("hello client");
        check(accepted.accepted() && accepted.frame_bytes == 16,
              "TcpClient reports the accepted encoded byte count");
        {
            std::unique_lock<std::mutex> lock(response_mutex);
            const bool received = response_condition.wait_for(lock, 3s, [&response]() {
                return !response.empty();
            });
            check(received && response == "hello client", "TcpClient receives the framed response");
        }
        {
            std::lock_guard<std::mutex> lock(response_mutex);
            response.clear();
        }
        const SendResult reused = client.send("again");
        check(reused.accepted() && reused.frame_bytes == 9,
              "TcpClient reuses queue capacity after a frame is written");
        {
            std::unique_lock<std::mutex> lock(response_mutex);
            const bool received = response_condition.wait_for(lock, 3s, [&response]() {
                return !response.empty();
            });
            check(received && response == "again", "TcpClient receives a second framed response");
        }
        client.close();
        check(!close_fired.load(), "active close does not invoke the close callback");
        const SendResult after_close = client.send("late");
        check(after_close.code == SendCode::connection_closed && !after_close.accepted(),
              "TcpClient reports sends after close");
    }

    raw_server_thread.join();
    check(raw_server_result.load(), "raw echo server completes the exchange");

    int decode_server_port = 0;
    const int decode_listener = create_listener(decode_server_port);
    check(decode_listener >= 0, "decode exception listener starts");
    std::thread decode_server_thread([decode_listener]() {
        const int client = ::accept(decode_listener, nullptr, nullptr);
        if (client >= 0) {
            std::string request;
            if (receive_frame(client, request)) {
                (void)send_frame(client, request);
            }
            char byte = 0;
            while (::recv(client, &byte, sizeof(byte), 0) < 0 && errno == EINTR) {
            }
            ::close(client);
        }
        ::close(decode_listener);
    });

    if (decode_listener >= 0) {
        TcpClient decode_client(std::make_unique<FailingDecodeCodec>());
        std::mutex decode_mutex;
        std::condition_variable decode_condition;
        bool decode_closed = false;
        CloseInfo decode_close_info;
        decode_client.set_message_callback([](ConnectionPtr, std::string) {
        });
        decode_client.set_close_callback(
            [&](ConnectionPtr, const CloseInfo& info) {
                std::lock_guard<std::mutex> lock(decode_mutex);
                decode_close_info = info;
                decode_closed = true;
                decode_condition.notify_one();
            });
        check(decode_client.connect("127.0.0.1", decode_server_port),
              "TcpClient with throwing decoder connects");
        check(decode_client.send("decode").accepted(),
              "TcpClient sends before decoder exception");
        {
            std::unique_lock<std::mutex> lock(decode_mutex);
            check(decode_condition.wait_for(lock, 3s, [&]() {
                return decode_closed;
            }), "codec exception closes only its connection");
        }
        check(decode_close_info.code == CloseCode::codec_error &&
                  decode_close_info.error_msg == "test decode failure",
              "codec exception reports its close reason");
    }

    decode_server_thread.join();

    std::printf("---\n%d passed, %d failed\n", pass_count, fail_count);
    return fail_count == 0 ? 0 : 1;
}
