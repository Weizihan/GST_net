#include "LengthHeaderCodec.h"
#include "Server.h"
#include "TcpClient.h"

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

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

} // namespace

int main() {
    const int port = 18402;

    Server server;
    SockOption opt;
    opt.port = port;
    if (!server.init(opt)) {
        std::printf("server init failed (port %d occupied?)\n", port);
        return 1;
    }
    server.set_message_callback([](ConnectionPtr conn, std::string data) {
        conn->send(data);
    });
    std::thread server_thread([&server]() {
        server.run();
    });
    std::this_thread::sleep_for(200ms);

    {
        TcpClient no_codec(nullptr);
        check(!no_codec.connect("127.0.0.1", port), "connect without codec rejected");
    }

    {
        TcpClient client(std::make_unique<LengthHeaderCodec>());
        std::mutex mtx;
        std::condition_variable cv;
        std::string received;
        client.set_message_callback([&](ConnectionPtr, std::string data) {
            std::lock_guard<std::mutex> lock(mtx);
            received = std::move(data);
            cv.notify_one();
        });
        bool close_fired = false;
        client.set_close_callback([&](ConnectionPtr) {
            close_fired = true;
        });

        check(client.connect("127.0.0.1", port), "connect ok");
        check(client.send("hello gst"), "send ok");
        {
            std::unique_lock<std::mutex> lock(mtx);
            bool got = cv.wait_for(lock, 3s, [&]() {
                return !received.empty();
            });
            check(got && received == "hello gst", "echo roundtrip");
        }

        client.close();
        std::this_thread::sleep_for(300ms);
        check(!close_fired, "active close does not fire close_cb");
        check(!client.send("x"), "send after close rejected");
        check(client.connect("127.0.0.1", port), "reconnect ok");
    }

    // 4 线程同时打第一枪:engine 不 double-start、事后连接可用
    {
        TcpClient client(std::make_unique<LengthHeaderCodec>());
        std::atomic<int> ok_cnt{0};
        std::atomic<bool> go{false};
        std::vector<std::thread> threads;
        for (int i = 0; i < 4; ++i) {
            threads.emplace_back([&]() {
                while (!go.load()) {
                    std::this_thread::yield();
                }
                if (client.connect("127.0.0.1", port)) {
                    ++ok_cnt;
                }
            });
        }
        go = true;
        for (auto& t : threads) {
            t.join();
        }
        check(ok_cnt.load() >= 1, "concurrent first connect: at least one wins");
        std::this_thread::sleep_for(200ms);
        check(client.send("after race"), "send works after concurrent connect");
    }

    std::printf("---\n%d passed, %d failed\n", pass_count, fail_count);
    // Server 暂时没有完整的优雅退出流程，因此直接结束测试进程。
    std::fflush(stdout);
    _exit(fail_count == 0 ? 0 : 1);
}
