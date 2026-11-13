#include <gst/event_loop/EventLoop.h>
#include <gst/log/GstLog.h>
#include <gst/net/Server.h>

int main() {
    auto logger = GST::LOG::get_Instance();
    if (!logger->init()) {
        return 1;
    }
    {
        GST::BASE::EventLoop loop;
        if (!loop.start()) {
            return 2;
        }
        GST::NET::ServerConfig config;
        config.port = 0;
        GST::NET::Server server(config);
        if (!server.init()) {
            return 3;
        }
        loop.stop();
        if (!loop.run()) {
            return 4;
        }
    }
    return logger->shutdown() ? 0 : 5;
}
