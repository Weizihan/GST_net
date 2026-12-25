# 后续事项（本轮不实现）

- UDP：单独设计，当前仅提供 Linux IPv4 TCP。
- NetContext：显式共享运行环境，避免多个后端 Client 各自创建 engine/Timer 线程；不恢复隐藏单例。
- 连接超时、自动重连及退避、心跳、空闲踢除、优雅排空、高低水位、Codec factory、发送完成通知（N5.3）。
- 空闲扫描采用每个 Server 一个 1 秒周期 Timer，读取连接原子 last_active，不为每条连接创建 Timer。
- RPC 前置：Net 对外定时器（Server/TcpClient run_after 或 NetContext），支持自定义 Server Codec，业务执行器/post，以及低线程成本的共享运行环境。
- 聊天服务器和 RPC 应是独立项目，example 继续只展示库的使用。
- 开始下一个项目前检查三个库 TODO，并完成线程、生命周期、send/close/on_done、Timer/post、日志路由与资源边界问答。
- 新项目启动提醒与问答要求见 docs/before-next-project.md；Log 已区分默认/指定/显式广播，一个 Logger 多输出等实际场景需要时再设计。
