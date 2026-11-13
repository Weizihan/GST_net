#include <gst/event_loop/EventLoop.h>
#include <gst/log/GstLog.h>
#include <gst/net/LengthHeaderCodec.h>
#include <gst/net/Server.h>
#include <gst/net/TcpClient.h>

#include <chrono>
#include <cstdio>
#include <future>
#include <memory>
#include <string>
#include <thread>

using namespace std::chrono_literals;

int main() {
    auto logger = GST::LOG::get_Instance();
    if (!logger->init()) {
        return 1;
    }
    bool ok = false;
    {
        GST::BASE::EventLoop application;
        if (!application.start()) {
            return 2;
        }
        GST::NET::ServerConfig config;
        config.port = 0;
        GST::NET::Server server(config);
        server.set_message_callback([](GST::NET::ConnectionPtr connection, std::string message) {
            (void)connection->send(message);
        });
        if (!server.init()) {
            return 3;
        }
        bool run_result = false;
        std::thread runner([&] {
            run_result = server.run();
        });
        std::promise<std::string> reply;
        auto response = reply.get_future();
        GST::NET::TcpClient client(std::make_unique<GST::NET::LengthHeaderCodec>());
        client.set_message_callback([&](GST::NET::ConnectionPtr, std::string message) {
            reply.set_value(std::move(message));
        });
        ok = client.connect("127.0.0.1", server.port());
        ok = ok && client.send("installed-only").accepted();
        ok = ok && response.wait_for(3s) == std::future_status::ready;
        if (ok) {
            ok = response.get() == "installed-only";
        }
        client.close();
        server.stop();
        runner.join();
        application.stop();
        ok = application.run() && run_result && ok;
    }
    GST_LOG_INFO("external installed consumer: %s", ok ? "PASS" : "FAIL");
    return logger->shutdown() && ok ? 0 : 4;
}
