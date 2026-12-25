# GST_net

基于 `GST_EventLoop` 的 C++17 Linux TCP 网络库，采用 Reactor 模式并提供消息分帧。`Server` 在内部管理 EventLoop，应用只需要配置和管理 Net 对象。

---

## 特性

- **内部托管 EventLoop**：GST_net 负责 Socket、Connection、Buffer 和协议，epoll、eventfd、IO 注册与回调调度由内部 EventLoop 完成，应用不需要额外管理 Loop。
- **明确的执行模型**：Engine owner 线程只管理 epoll 和注册状态；`callback_thread_num` 个 EventLoop 回调线程执行网络回调，同一 Connection 串行、不同 Connection 可并行。
- **Client 默认内联**：TcpClient 默认仅 2 个内部线程（engine、独立 Timer），IO 及用户网络回调直接在 engine 执行；Server 默认仍为线程池模式。
- **消息流而非裸字节流**：`send(message)` 即可，库自动加 4 字节大端长度头、自动拆包，用户不碰粘包/半包。
- **明确的 send 提交结果**：`Connection::send()` 在调用线程完成校验和编码，返回 `SendResult`；空队列优先直写，余量排队，accepted 表示本地接纳，不表示对端收到。
- **有界发送队列**：每个连接同时限制待发送消息数量和剩余字节数；慢客户端达到上限后，新的 `send()` 返回 `queue_full`，不会无限占用服务端内存。
- **异常按连接隔离**：connect、message、close callback 和 Codec 解码异常都不会越过 Net 边界；出错时只关闭当前连接，其他连接继续工作。
- **明确的关闭原因**：close callback 通过 `CloseInfo` 区分对端关闭、IO、协议、Codec、callback、业务主动关闭和 Server 停止。
- **启动前配置 callback**：Server 在 run 前、TcpClient 在 connect 前设置回调；开始工作后冻结，setter 返回 false，不再为每条消息加锁或复制回调。
- **业务调度由应用决定**：默认用户 callback 在 EventLoop callback worker 执行；耗时业务应由应用显式投递到自己的业务执行器。
- **非阻塞 I/O 全链路**：所有 fd `O_NONBLOCK`，写不完进发送缓冲 + 按需注册/注销 `EPOLLOUT`。
- **健壮性**：半关闭（对端 FIN 后发完积压再关）、防伪造超大长度头 OOM、`MSG_NOSIGNAL` 防 SIGPIPE 杀进程、连接关闭时 epoll/回调账本全清理。

## 消息协议

本库是**消息流**库，不是裸字节流。每条消息在线路上的格式：

```
+------------------+--------------------------+
| 4 字节大端长度头  |   body（length 字节）     |
|   (htonl)        |                          |
+------------------+--------------------------+
```

任何客户端接入都必须讲这个协议（裸 socket 自己 `htonl` 加头、按头拆包，参见 `test_server.py`）；将来 `TcpClient` 会替 C++ 调用方把这层包掉。单条消息上限 16MB（防 OOM）。

## 目录结构

```
GST_net/
├── CMakeLists.txt              # 复用外层提供的 Log 与 EventLoop target
├── main.cpp                    # 示例：echo 服务器
├── test_server.py             # 9 项压测/边界测试（裸 socket 自己讲协议）
└── src/
    ├── Server.h/.cpp           # 顶层入口，连接管理 + 用户回调
    ├── Connection.h/.cpp       # 单连接：分帧收发、send、关闭状态机
    ├── Socket.h/.cpp           # socket 系统调用封装，NativeHandle 唯一拥有 fd
    ├── Buffer.h/.cpp           # 收发缓冲（vector + 双指针 + compaction）
tests/
    └── test_tcpclient.cpp      # Server 配置、生命周期和 TcpClient 集成测试
```

## 架构

当前默认只有 EventLoop 内部的一个 callback 线程池：

```
        ┌──────────────────────────────────────────┐
        │ EventLoop Engine owner（当前 1 条线程）     │
        │ epoll_wait / IO 命令 / rearm               │
        └───────────────────┬──────────────────────┘
                            │ callback task
        ┌───────────────────▼──────────────────────┐
        │ EventLoop callback ThreadPool              │
        │ 线程数由 callback_thread_num 配置            │
        │ accept / read / write / 用户 callback      │
        │ 同一 Handle 串行，不同 Handle 可并行         │
        └──────────────────────────────────────────┘
```

## 构建

依赖：Linux、C++17、CMake ≥ 3.16、GST-Log 与 GST-EventLoop。推荐由最外层工程先创建依赖 target，再加入 GST_net：

```cmake
add_subdirectory(path/to/GST-Log)

set(GST_EVENTLOOP_USE_GST_LOG ON)
add_subdirectory(path/to/GST-EventLoop)

add_subdirectory(path/to/GST_net)
```

GST_net 会复用已经存在的 `GST::Log` 和 `GST::EventLoop`，不会重复创建库，也不会用 `FORCE` 覆盖最外层配置。配置必须在对应 target 第一次创建前完成。

独立构建时可以直接提供两个源码目录：

```bash
cmake -S . -B build \
    -DGST_LOG_DIR=/path/to/GST-Log \
    -DGST_EVENTLOOP_DIR=/path/to/GST-EventLoop \
    -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

不设置源码目录时，CMake 会通过 `find_package` 查找已经安装的 `GSTLog` 和 `GSTEventLoop`。GST_net 安装后，下游可以直接使用：

```cmake
find_package(GSTNet CONFIG REQUIRED)
target_link_libraries(my_app PRIVATE GST::Net)
```

可用的构建开关包括 GST_NET_BUILD_EXAMPLES、GST_NET_BUILD_TESTS 和 GST_NET_STRICT_WARNINGS；独立或作为子工程构建时，示例和测试均默认关闭。公开头文件统一位于 include/gst/net，源码构建和安装后的 include 写法一致，不公开 src。

## 快速开始

```cpp
#include <gst/net/CloseInfo.h>
#include <gst/net/Server.h>

int main() {
    GST::NET::ServerConfig config;
    config.port = 8002;
    config.engine_num = 1;
    config.callback_thread_num = 4;

    GST::NET::Server server(config);
    if (!server.init()) {
        return -1;
    }

    // 回调统一注册在 Server 上，作用于所有连接
    server.set_connect_callback([](GST::NET::ConnectionPtr) {
        // 新连接建立
    });
    server.set_message_callback([](GST::NET::ConnectionPtr conn, std::string data) {
        const auto result = conn->send(data);   // echo：同步编码并提交，Socket 异步写入
        if (!result.accepted()) {
            // 消息未进入发送队列。
        }
    });
    server.set_close_callback(
        [](GST::NET::ConnectionPtr, const GST::NET::CloseInfo& info) {
            // info.code、error_code 和 error_msg 由 Net 根据关闭路径填写。
        });

    server.run();  // 阻塞
    return 0;
}
```

也可以先默认构造，再在初始化时传入完整配置：

```cpp
GST::NET::Server server;
GST::NET::ServerConfig config;
config.port = 9000;

if (!server.init(config)) {
    return -1;
}
```

构造函数只保存配置，不创建 Socket、线程或 EventLoop，因此失败统一由 `init()` 返回。若构造时保存了 `config1`，随后调用 `init(config2)`，以 `config2` 为准。第一次初始化成功后再次调用 `init()` 会返回 `false`；运行期热加载暂未实现。

每个 Server/TcpClient 独立拥有内部 EventLoopRuntime，配置和停止互不影响，也不占用应用自己创建的 Loop。这里的实例独立与构建时只链接一份库是两件事。Runtime 不额外创建协调线程；Server::run() 在调用线程阻塞，init() 后、run() 前不会接受连接。显式共享运行环境的 NetContext 留在 TODO，不使用隐藏单例。

## send 结果语义

`Connection::send()` 和 `TcpClient::send()` 返回 `SendResult`。`result.accepted()` 为 true 表示完整帧已被本地发送路径接纳，可能已写入内核，也可能仍有余量排队；frame_bytes 是编码后的完整长度。这不表示对端已经收到或处理消息。

连接已激活、队列为空时，在发送锁内尝试一次非阻塞直写；部分写/EAGAIN 时把剩余数据入队，已有积压时新帧只能排到队尾。WRITE 只在首次需要排队时开启，排空后关闭。connect callback 阶段尚未激活 IO，仍只排队，待 callback 返回后启动 IO。队列上限在任何直写前检查，queue_full 不会留下已发送的半帧。

一次可写回调可以连续发送多帧，实际写入最多 256 KiB；预算耗尽或 EAGAIN 后交回 engine，剩余数据保留 WRITE 关注。EINTR 重试，不计入已写字节。

一次可读回调也按 256 KiB 预算连续读取，每次 recv 最多 64 KiB，直接写入 Buffer，不再经过临时字符串。预算耗尽或 EAGAIN 后交回 engine；停止后不再继续本批次中的消息回调。

Codec::max_frame_size() 返回完整线路帧的最大长度（包含协议头），自定义 Codec 必须实现此接口；接收未解码数据的上限复用这个值，不另设配置。默认长度头协议仍允许 16 MiB 消息体，长度头另占 4 字节。Buffer 增长不越过该帧长上限（初始容量至少 1024 字节）；在读批次结束、EAGAIN 或 EOF 时，若容量超过 64 KiB 且未读数据不超过容量四分之一，就压缩为 max(1024, 未读字节数)。连接注册退休后也会清空并回收大缓冲。

code 区分连接关闭、连接正在停止、消息过大、队列已满和编码失败。IO 错误或关闭不代表对端完全没有收到之前的数据；需要重试去重或可靠确认时应由应用协议提供消息 ID/ACK。

`ServerConfig::send_queue` 和 `TcpClientConfig::send_queue` 控制每个连接的队列上限，默认最多积压 4096 条消息和 64 MiB 尚未写入 Socket 的编码数据。超过任意一项时，本次发送返回 `SendCode::queue_full`；库不会自动丢弃旧消息或关闭连接，由上层决定如何处理慢客户端。

TcpClient 的第二个构造参数为总配置 TcpClientConfig；callback_thread_num 默认为 0，可设置为正数启用回调线程池。默认 Client 的线程数为 1 个 engine 加 1 个 Timer；默认 Server 则为 1 个 engine、1 个 Timer、4 个回调线程，调用 run 的应用线程另算。Timer 未合入 epoll。内联回调阻塞期间会阻塞该 engine 的全部 IO，应自行转移耗时业务。reuse_port 默认 false，仅显式开启时允许共享监听端口；所有 Socket 均为非阻塞。

UDP 暂未实现，已删除误导性的 UDP 枚举；后续需求见 TODO.md。

ServerConfig/TcpClientConfig 的 logger_name 默认 gst.net，创建的 Socket、Connection 和内部 Loop 都沿用该名称；应用直接创建的 Loop 默认 gst.event_loop。名称必须非空。库内部通过 GST_* 和 LoggerRef 按名称记录，未注册对应 Logger 时 DEBUG/INFO 静默丢弃，WARN 及以上只回退用户的默认运行 Logger；已注册但级别被过滤时不回退。默认 Logger 是第一个成功注册的对象，GST_*_ALL 才显式广播；库内部不广播。

Server 的内联模式要求 engine_num=1；callback_thread_num=0 且 engine_num>1 时 init 返回 false。IO 按 fd % engine_num 路由：监听 fd 和新连接 fd 可能属于不同 engine，这由库自动决定，与用户是否指定 engine 无关。内联 accept 回调不能同步等待另一条 engine 完成注册，因此多 engine Server 必须启用回调线程池。默认 Server 和默认 TcpClient 均不受此限制影响。

## 关闭原因与异常边界

`CloseInfo::code` 由 Net 根据实际关闭路径填写，可以区分 `peer_closed`、`io_error`、`protocol_error`、`codec_error`、`callback_error`、`application_closed`、`local_closed` 和 `server_stopping`。IO 错误的 `error_code` 保存原始 `errno`；`error_msg` 保存当时的错误说明。

业务需要主动关闭 Server 侧连接时，可以附带自己的错误码和说明：

```cpp
connection->close(1001, "authentication failed");
```

close callback 将收到 `application_closed`、`1001` 和对应说明。业务协议错误与 Net 内部错误通过 `CloseCode` 分开，不会混用同一个错误类别。

connect 或 message callback 抛出异常时，Net 会记录异常并以 `callback_error` 关闭当前连接；Codec 解码异常对应 `codec_error`。close callback 自身抛出的异常只会被记录和吞掉，不会逃出 Net 或影响其他连接。

## 测试

```bash
./build/GST_net_echo_server
python3 test_server.py
```

## Callback 与关闭线程

- message callback 必须设置，否则 Server::run/TcpClient::connect 返回 false；connect/close callback 可选。校验失败仍可补充配置后重试。
- setter 返回 bool，冻结前设置成功返回 true；首次启动后永久冻结，运行中或停止/关闭后再设置返回 false，原回调继续生效。手动重连沿用原回调，不增加解冻与热替换机制。
- message callback 或 Codec 解码异常只关闭当前连接；close callback 异常会被捕获，不会中断 EventLoop callback worker。
- 网络被动关闭（FIN、RST、不可恢复的收发错误或非法协议帧）产生的 close callback 在 EventLoop callback worker 上执行。
- `Server::stop()` 主动关闭剩余连接时，close callback 在 `Server::run()` 所在线程执行；同一 Connection 最多通知一次。
- Connection 关闭时取消 IO，fd 在最后一份在途回调退休后才关闭。外部保留的 `ConnectionPtr` 仍可安全持有，但 `send()` 返回 `SendCode::connection_closed`。

## 析构与完成屏障

Server/TcpClient 析构时先停止自己的 Loop，等待内部回调退出，再关闭剩余连接、释放回调表和 Codec。因此正常的 client.reset() 可以与内部收发并发，用户不需要猜测后台是否还有回调。

不能在对象自己的回调中析构它；库会打印错误并 terminate，应改用 close()/stop()，回到外部线程后再析构。在另一个独立 TcpClient 的回调中析构本对象是合法的，但不得让两边的回调互相等待。

用户必须协调外部线程对同一对象的方法调用与析构；库不保证“外部仍调用 send/connect，而另一个外部线程同时析构”的用法。Server 的 run 线程可以由外部析构唤醒并完成收尾，调用者仍应 join 自己创建的线程。Server 停止时的 close callback 在 run 线程执行，同样不能在其中析构本 Server。

## 连接数与 fd 限制

ServerConfig::max_connections 默认为 0：init 读取 RLIMIT_NOFILE 软上限，减去 64 后作为本 Server 的连接上限，结果至少为 1，并向 gst.net 记录计算结果。显式设置时，连接数加 64 必须不超过当前软上限，否则 init 失败，并提示调整 ulimit -n 或减小配置。库不修改进程的 fd 限制；多个实例和应用自身仍需共同规划 fd 用量。

监听 backlog 使用 SOMAXCONN，每轮最多 accept4 64 个连接；达到连接上限时关闭新接受的 Socket。发生 EMFILE/ENFILE 时用预留 fd 接受并丢弃一条连接；如果无法重新打开预留 fd，暂停监听，通过独立 Timer 每 100 ms 重试，避免 IO 空转。

`test_server.py` 仍可用于裸 Socket 协议和边界场景验证，需要先启动 `./output/main`。
