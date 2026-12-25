# 联合修改验证记录

以下编号项保留既有提交的历史验证；文末 R1 是用户审核中的日志路由配套迁移，覆盖旧的缺失名称广播回退规则。

## B1：独立 Runtime

- 每个 Server/TcpClient 创建独立的 EventLoop，不再通过进程级弱引用共享配置和停止状态。
- 删除 Runtime 协调线程；Server::run 在调用线程完成等待与收尾。
- init 准备监听 Socket，run 才注册 accept；新增 Client 先启动时不提前接受连接的回归。
- 原集成测试中的共享 Runtime 断言迁移为独立 Runtime 断言，新增多实例配置及停止隔离、应用 Loop 共存回归。
- 普通与 ASan/UBSan（包含泄漏检测）各 13/13 个 CTest 通过：Net 原集成测试 52 条断言、新 Runtime 回归及 Log 的 11 项测试。
- EventLoop 使用 A6 已验证的同一份源码，普通、ASan/UBSan、TSan 各 88/88 通过。

## B2：析构屏障

- TcpClient 先停止并回收独立 Loop，再关闭连接及释放成员；Server 先等待 run 收尾，对仅 init 未 run 的对象也回收 Loop。
- Connection 持有 shared_ptr<const Codec>，关闭后的外部 ConnectionPtr 可安全保留；fd 在 on_done 中关闭，避免取消返回时仍有回调借用。
- 仅检测本 Loop 的当前回调；自身回调析构打印 close()/stop() 提示后 terminate，跨 Client 回调析构合法。Server 的 run 线程收尾回调另按线程身份检测，避免等待自身。
- 注册建立期间的关闭同样等待注册退休；修复监听注册成功后立即 stop 导致 run 偶尔误报失败的交错。
- 新增 Client/Server 屏障、共享 Codec、跨 Client、自析构诊断（线程池及内联）、run 收尾自析构和立即停止测试。
- 普通及 ASan/UBSan（包含泄漏检测）各 22/22 个 CTest 通过；原 Net 集成测试仍为 52 条断言。
- 持续推送析构探针在 ASan/UBSan 下连续 20 轮通过，累计 4000 次 reset，用时 14.89 秒，无 use-after-free；每轮校验实际建立 200 个连接且确有接收消息。
- 探针改动：保留 200 次连接/2 ms 等待/50 us 回调，增加 Server message callback 以适配后续冻结校验，回收原 detach 的发送线程，避免探针自身引用已析构的 stop。

## B3：accept 与 fd 边界

- backlog 改为 SOMAXCONN，accept4 使用 NONBLOCK/CLOEXEC，每轮预算 64，监听端始终非阻塞以允许循环到 EAGAIN。
- max_connections 默认 0；自动读取当前 fd 软上限减 64、至少为 1，在 gst.net 记录 INFO。显式越界返回 false，日志包含当前上限及 ulimit/减小配置提示；不调用 setrlimit。
- 保留一个 /dev/null fd；EMFILE/ENFILE 时空出 fd 接受并丢弃一条连接。重开失败则取消当前监听，由 100 ms Timer 重试并恢复。
- listener 凭证使用回调参数，不保留跨 run/回调写入的共享指针；暂停期间不关闭监听 fd，整个 Loop 收尾后才关闭。
- 新增自动值（含低软上限、无限值）、显式边界及溢出、禁止更改限制、连接配额、1000 突发连接、64 预算和两类 fd 故障注入回归。
- 普通及 ASan/UBSan（包含泄漏检测）各 29/29 个 CTest 通过。
- 1000 个突发连接：普通 76.528 ms，ASan/UBSan 143.010 ms，最大单轮均为 64；两次重开失败的退避约 201–202 ms，accept 调用仅 4–5 次，没有空转。

## B4：Client 默认内联与 Socket 精简

- TcpClientConfig 统一保存 callback_thread_num 和 send_queue；默认 0，实际为 engine、Timer 两个线程；可显式启用回调线程池。
- Server 默认仍为 engine、Timer 和 4 个回调线程，run 调用线程属于应用，不是隐藏协调线程。
- 删除 UDP、is_block 和未使用的 _type；is_unique_port 改为 reuse_port，默认 false；Socket 按值持有 NativeHandle，保留 IO 互斥锁。
- 内联模式等待 IO owner 前释放发送锁；失败时关闭连接，不在解锁后按旧队尾位置回滚。
- 新增实际线程数量和全部回收检查、端口复用开关、500 条并发内联回显；已有自身析构与跨 Client 析构回归改在默认内联模式执行。
- 线程已 join 后 /proc task 条目可能短暂滞留，测试仅在核对内核条目消失时允许 100 ms 可见性窗口；库没有增加等待超时兜底。
- 普通及 ASan/UBSan（包含泄漏检测）各 33/33 个 CTest 通过。

## C1：直写与按需 WRITE

- 连接已激活且队列为空时，在发送锁内尝试直写；部分写/EAGAIN 入队余量，已有积压时只追加队尾，多个发送者不会交错帧。
- 完整帧的队列准入检查发生在任何直写前，queue_full 不发送半帧；connect callback 阶段仍只排队，保留发布顺序。
- WRITE 使用待发送状态去重，开启操作不持发送锁等待 engine；空队列的延迟 WRITE 事件也会被清理，避免永久可写空转。
- 新增直写、强制 EAGAIN、部分写、4 生产者帧完整性和拒绝前无 IO 副作用回归。
- 实测完整直写 send=1、WRITE 开启=0；部分写/排队以及 65 帧多线程发送仅开启 WRITE 一次；拒绝的帧 send=0。
- 普通及 ASan/UBSan（包含泄漏检测）各 38/38 个 CTest 通过。

## C2：256 KiB 多帧写

- 一次可写回调连续处理队头帧，实际发送总量不超过 256 KiB；跨帧累计预算，最后一帧可部分发送。
- EAGAIN 交回 owner，EINTR 重试，错误按连接关闭；排空后沿用关闭 WRITE 和半关闭排空语义。
- 确定性测试先用 EAGAIN 排队 1 MiB，再模拟写成功并注入一次 EINTR；实际观察 4 个写回调，最大每批 262144 字节，WRITE 只开启一次。
- 普通及 ASan/UBSan（包含泄漏检测）各 39/39 个 CTest 通过。

## C3：连续读、帧长边界与缩容

- 单次可读回调最多接收 256 KiB，每次 recv 最多 64 KiB，直接写入 Buffer；EINTR 重试，EAGAIN 或预算耗尽后让出。
- Codec::max_frame_size() 明确完整线路帧的上限；未解码数据和扩容复用此边界，默认消息体上限保持 16 MiB，不新增接收配置。
- 读批次结束、EAGAIN、EOF 时按占用率缩容；注册退休后清理残留接收数据。HUP 不再直接丢弃尚未读完的长消息，由 recv 观察 EOF。
- 每个消息及读批次检查注册资格；stop 后不继续调用同批次中剩余的业务消息回调。未放宽原有析构压力测试超时，也没有减少其推送或回调负载。
- 新增 8 项回归：Buffer 缩容、连续读预算、批次中停止、分片精确上限、空消息、超长头、Codec 不消耗数据、大消息后缩容。
- 实测 1 MiB 分为 4 批，每批最大 262144 字节；8 MiB 消息后接收容量由 16777216 降为 65536 字节；首条消息 stop 后只执行 1 条回调。
- 普通及 ASan/UBSan（包含泄漏检测）各 47/47 个 CTest 通过；原集成测试仍含 52 条断言。

## B4 补充：Server 内联模式组合（用户后续决定）

- 用户确认采用配置限制，而不是引入异步跨 engine 注册：Server::init 拒绝 engine_num>1 且 callback_thread_num=0，错误提示单 engine 或启用回调线程池。
- 原因是新 fd 按 fd%N 自动路由，监听 fd 与 accept 得到的 fd 不保证属于同一 engine；此问题不要求用户回调显式指定 engine 才会出现。
- 拒绝发生在资源创建前；测试覆盖不创建线程、失败后修正配置重试，以及单 engine 内联、多 engine 线程池各 500 条真实回显。
- 普通及 ASan/UBSan（包含泄漏检测）各 48/48 个 CTest 通过。
- 此项为 C3 完成后收到的用户决定，按 B4 补充单独提交，不重写已经完成的历史。

## C4：回调冻结与内部接口

- Server::run、TcpClient::connect 检查必需的 message callback；connect/close callback 可选，验证失败可补充配置后重试。
- setter 返回 bool；首次启动前设置成功返回 true，启动后返回 false 并保留原函数。停止、关闭和手动重连不引入解冻机制。
- 删除回调表热替换互斥锁和每次消息/连接的 std::function 快照；初始化阶段复用对象已有的状态锁，调度路径直接读取固定回调。
- Connection 的 init/start/handle_read/handle_write 改为内部私有接口；外部只使用 send/close。
- 原异常隔离用例改为启动前设置回调、按连接序号和消息内容触发异常，原有 52 条断言保留。新增校验失败重试、内联/线程池冻结、回调中 setter 重入、手动重连和函数复制计数回归。
- 内联与线程池各完成 200 条回显及重连，调度产生的回调复制次数均为 0。
- 普通及 ASan/UBSan（包含泄漏检测）各 51/51 个 CTest 通过。

## D1：日志宏迁移

- 内部调用统一迁移到 GST_LOG_*；本项仅改名称，按名称路由在 D3 完成。
- Net/Log 普通与 ASan/UBSan（含泄漏检测）各 54/54 通过。

## D2：日志配置枚举迁移

- fd 上限诊断测试迁移到 LogType::Console，不保留字符串类型兼容。
- Net/Log 普通与 ASan/UBSan（含泄漏检测）各 55/55 通过。

## D3：最外层日志名传递

- ServerConfig/TcpClientConfig 的 logger_name 默认 gst.net，传入内部 Loop、Socket 和 Connection；空名称拒绝，避免误用广播路由。
- 全部内部日志改为按名称记录，新连接 INFO 不再广播给全部应用 Logger。
- 新增真实收发异常、端口冲突、epoll 创建失败和单独 Loop 的日志隔离测试；故障注入验证 Server/Client 的名称确实传到内部 Loop。
- Net/Log 普通和 ASan/UBSan（含泄漏检测）各 57/57 通过；首次新测试使用越界 NetType 枚举触发了 UBSan，已改为真实端口冲突，不修改生产枚举或关闭检查。

## D5：命名空间 include 与依赖复用

- 公开头文件移动到 include/gst/net，内部 Runtime 留在 src，不再公开源码 include 路径。
- 独立及子工程默认关闭测试/示例，未修改最外层提前配置的依赖目标。
- 新增 A/B 依赖工程，三库各重复加入一次仍正常构建运行；检查默认开关、Loop 无测试钩子、公开 include 不泄露 src。
- Net/Log 普通及 ASan/UBSan 各 60/60 通过；新项目开始前检查与考核写入 docs/before-next-project.md。

## D6：安装后完全外部工程与最终探针

- 独立复制的消费工程只调用 find_package、只链接导出 target；实际编译参数只有安装前缀的 include，没有三库源码 include。
- 29 个公开头文件逐个单独编译，C++17 且关闭扩展，开启 -Wall/-Wextra/-Werror；确认安装目录没有旧平铺头文件或 include/src。
- Debug 普通、ASan/UBSan 安装消费，以及默认无测试/示例/钩子的干净 Release 安装消费均完成真实回显。
- 最终 Net/Log 普通及 ASan/UBSan（含泄漏检测）各 61/61 通过；Loop 普通、ASan/UBSan、TSan 各 92/92 通过。
- 附件探针经新公开路径迁移后，仅使用安装产物：两个 Loop start 与 Server init 全部成功；20000 条消息全部回显，服务端拒绝 0 条（96.625 ms）；1000 个突发连接 50.943 ms 全部接受；-DDEBUG=1 与 -Werror 编译通过。
- 空闲连接 0/2000/6000，各 3000 次往返，平均 43.298/39.037/36.917 us，全部低于 200 us，不随连接数线性增长；不同档位的小幅差异不解读为更多连接更快。
- 安装后 ASan/UBSan 析构探针连续 20 轮、4000 次 reset 全部通过，16.29 秒，无 use-after-free；回收原探针 detach 线程，未减少消息负载或放宽库停止语义。
- 阶段 E 仍未实现。最终报告继续提醒用户讨论 Log TODO 中暂缓的默认广播/按名称使用体验。

## R1：Log 新接口配套迁移（待人工审核，未提交）

- Server/TcpClient/Socket/Connection 全部迁移为 GST_* 加 LoggerRef，不改 logger_name 的传递，不改变网络逻辑，不调用广播。
- logging 回归新增缺失名称的真实 Loop 创建失败和 Net 配置警告：只进入默认运行日志，其他三个专用日志的内容不变；已注册库日志仍保持隔离。
- Net + Log 普通和 ASan/UBSan（含泄漏检测）各 64/64，通过安装消费、29 个头文件独立编译及 -DDEBUG=1 编译检查。
- README/TODO/新项目提醒同步为默认、指定、显式广播规则；单 Logger 多输出仍暂缓。本轮不提交、不推送，保留用户原有未跟踪审查文档。
