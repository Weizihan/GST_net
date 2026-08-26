cmake_minimum_required(VERSION 3.16)
project(GST_net)

option(GST_NET_STRICT_WARNINGS "Treat GST_net compiler warnings as errors" OFF)

# 生成 compile_commands.json，供 clangd / IDE 准确跳转与补全
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED True)

# 下载基础库依赖
include(FetchContent)
FetchContent_Declare(
    GST_log
    GIT_REPOSITORY https://github.com/Weizihan/GST-Log.git
    GIT_TAG        f5f5c8c62e83d211dbe49595d510939d029aadbf
)
FetchContent_MakeAvailable(GST_log)

set(GST_EVENTLOOP_USE_GST_LOG ON CACHE BOOL "" FORCE)
FetchContent_Declare(
    GST_EventLoop
    GIT_REPOSITORY https://github.com/Weizihan/GST-EventLoop.git
    GIT_TAG        5f9b35d8d91a302aaefe5786457d2f3c02ab87e9
)
FetchContent_MakeAvailable(GST_EventLoop)

# 生成静态库 GST_net
add_library(GST_net STATIC
    src/Buffer.cpp
    src/Connection.cpp
    src/LengthHeaderCodec.cpp
    src/Server.cpp
    src/Socket.cpp
    src/TcpClient.cpp
)
add_library(GST::Net ALIAS GST_net)
target_include_directories(GST_net
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/src>
)
target_link_libraries(GST_net
    PRIVATE GST::Log GST::EventLoop
)
if (GST_NET_STRICT_WARNINGS)
    target_compile_options(GST_net PRIVATE -Wall -Wextra -Wpedantic -Werror)
endif()

set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -pthread")

add_executable(main main.cpp)
target_link_libraries(main PRIVATE GST_net)
