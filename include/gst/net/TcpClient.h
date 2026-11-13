#pragma once

#include <memory>
#include <cstddef>
#include <mutex>
#include <string>

#include <gst/net/Connection.h>
#include <gst/net/SendQueueConfig.h>

namespace GST {
namespace NET {

class Codec;
namespace detail {
class EventLoopRuntime;
}

struct TcpClientConfig {
    std::string logger_name{"gst.net"};
    // 0：IO 在 engine 执行，Timer 使用独立线程，不创建回调线程池。
    std::size_t callback_thread_num{0};
    SendQueueConfig send_queue;
};

class TcpClient {
public:
    using MessageCb = Connection::MessageCb;
    using CloseCb = Connection::CloseCb;

    // codec 必须显式传入,不设默认:默认协议会让"忘了配 codec"悄悄跑起来,
    // 和对端各说各话;不给 codec 则 connect 直接失败
    explicit TcpClient(std::unique_ptr<Codec> codec,
                       TcpClientConfig config = TcpClientConfig{});
    ~TcpClient();

    // 阻塞式建连,成功返回后即可 send。对端不可达会阻塞到内核超时(约两分钟),
    // 别在 UI 线程调;connect 超时/自动重连等定时器就位后再补
    bool connect(const std::string& ip, int port);

    [[nodiscard]] SendResult send(const std::string& data);

    // 主动断开,不触发 close_callback(用户自己调的自己知道)
    void close();

    // 默认在 engine 线程执行；耗时业务应自行转交执行器或配置回调线程池。
    // 首次连接启动后冻结；后续设置返回 false。
    bool set_message_callback(MessageCb cb);

    // 只在被动断线(对端关闭/出错)时触发
    bool set_close_callback(CloseCb cb);

private:
    std::shared_ptr<const Codec> _codec;
    TcpClientConfig _config;
    bool _callbacks_frozen{false};
    CloseCb _close_cb;
    ConnectionCallbacks _cbs;

    std::mutex _connect_mutex;
    std::mutex _conn_mutex;
    ConnectionPtr _conn;
    std::shared_ptr<detail::EventLoopRuntime> _runtime;
};

} // namespace NET
} // namespace GST
