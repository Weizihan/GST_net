#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

using namespace GST::NET;
using namespace std::chrono_literals;

int main() {
    ServerConfig config;
    config.port = 0;
    Server server(config);
    std::atomic_bool stop{false};
    std::atomic_int received{0};
    std::mutex senders_mutex;
    std::vector<std::thread> senders;
    server.set_message_callback([](ConnectionPtr, std::string) {
    });
    server.set_connect_callback([&](ConnectionPtr connection) {
        std::lock_guard<std::mutex> lock(senders_mutex);
        senders.emplace_back([connection, &stop] {
            const std::string message(64, 'y');
            while (!stop) {
                if (connection->send(message).code == SendCode::connection_closed) {
                    break;
                }
            }
        });
    });
    if (!server.init()) {
        return 1;
    }
    bool run_result = false;
    std::thread runner([&] {
        run_result = server.run();
    });
    int connected = 0;
    for (int i = 0; i < 200; ++i) {
        auto client = std::make_unique<TcpClient>(std::make_unique<LengthHeaderCodec>());
        client->set_message_callback([&](ConnectionPtr, std::string) {
            ++received;
            std::this_thread::sleep_for(50us);
        });
        if (client->connect("127.0.0.1", server.port())) {
            ++connected;
            std::this_thread::sleep_for(2ms);
        }
        client.reset();
    }
    stop = true;
    server.stop();
    runner.join();
    // 不沿用原探针的 detach：先回收发送线程，再释放它们引用的 stop。
    for (auto& sender : senders) {
        sender.join();
    }
    std::printf("destroy stress: connected=%d/200, received=%d\n", connected, received.load());
    return run_result && connected == 200 && received > 0 ? 0 : 2;
}
