cmake_minimum_required(VERSION 3.16)

if (TARGET GST::Net)
    return()
endif()

if (TARGET GST_net)
    message(FATAL_ERROR "GST_net target already exists without the GST::Net alias")
endif()

project(GST_net VERSION 0.4.0 LANGUAGES CXX)

if (NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "GST_net currently implements only the Linux backend")
endif()

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

if (CMAKE_SOURCE_DIR STREQUAL PROJECT_SOURCE_DIR)
    set(GST_NET_STANDALONE ON)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
else()
    set(GST_NET_STANDALONE OFF)
endif()

option(GST_NET_STRICT_WARNINGS "Treat GST_net compiler warnings as errors" OFF)
option(GST_NET_BUILD_EXAMPLES "Build GST_net examples" OFF)
option(GST_NET_BUILD_TESTS "Build GST_net tests" OFF)

if (NOT DEFINED GST_LOG_DIR)
    set(GST_LOG_DIR "" CACHE PATH "Optional path to the GST-Log source tree")
endif()
if (NOT DEFINED GST_EVENTLOOP_DIR)
    set(GST_EVENTLOOP_DIR "" CACHE PATH "Optional path to the GST-EventLoop source tree")
endif()
if (NOT DEFINED GST_EVENTLOOP_USE_GST_LOG)
    set(GST_EVENTLOOP_USE_GST_LOG ON CACHE BOOL "Build GST-EventLoop with GST-Log support")
endif()

if (NOT TARGET GST::Log)
    if (GST_LOG_DIR)
        if (NOT EXISTS "${GST_LOG_DIR}/CMakeLists.txt")
            message(FATAL_ERROR "GST-Log not found at ${GST_LOG_DIR}")
        endif()
        add_subdirectory("${GST_LOG_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/GST-Log")
    else()
        find_package(GSTLog CONFIG REQUIRED)
    endif()
endif()
if (NOT TARGET GST::Log)
    message(FATAL_ERROR "GST-Log did not provide GST::Log")
endif()

if (NOT TARGET GST::EventLoop)
    if (GST_EVENTLOOP_DIR)
        if (NOT EXISTS "${GST_EVENTLOOP_DIR}/CMakeLists.txt")
            message(FATAL_ERROR "GST-EventLoop not found at ${GST_EVENTLOOP_DIR}")
        endif()
        add_subdirectory("${GST_EVENTLOOP_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/GST-EventLoop")
    else()
        find_package(GSTEventLoop CONFIG REQUIRED)
    endif()
endif()
if (NOT TARGET GST::EventLoop)
    message(FATAL_ERROR "GST-EventLoop did not provide GST::EventLoop")
endif()

add_library(GST_net STATIC
    src/Buffer.cpp
    src/Codec.cpp
    src/Connection.cpp
    src/EventLoopRuntime.cpp
    src/LengthHeaderCodec.cpp
    src/SendQueueConfig.cpp
    src/SendResult.cpp
    src/Server.cpp
    src/Socket.cpp
    src/TcpClient.cpp
)
add_library(GST::Net ALIAS GST_net)
set_target_properties(GST_net PROPERTIES EXPORT_NAME Net)

target_include_directories(GST_net
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>
    PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
)
target_compile_features(GST_net PUBLIC cxx_std_17)
target_link_libraries(GST_net
    PUBLIC
        GST::EventLoop
    PRIVATE
        GST::Log
)

if (GST_NET_STRICT_WARNINGS)
    if (CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_compile_options(GST_net PRIVATE -Wall -Wextra -Wpedantic -Werror)
    else()
        message(WARNING "GST_NET_STRICT_WARNINGS is not configured for ${CMAKE_CXX_COMPILER_ID}")
    endif()
endif()

if (GST_NET_BUILD_EXAMPLES)
    add_executable(GST_net_echo_server main.cpp)
    target_link_libraries(GST_net_echo_server PRIVATE GST::Net)
endif()

if (GST_NET_BUILD_TESTS)
    enable_testing()
    add_test(NAME gst_net.installed COMMAND ${CMAKE_COMMAND}
        "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}" "-DBINARY=${CMAKE_CURRENT_BINARY_DIR}"
        "-DCONFIG=$<CONFIG>" "-DCOMPILER=${CMAKE_CXX_COMPILER}" "-DFLAGS=${CMAKE_CXX_FLAGS}"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/Installed_test.cmake")
    set_tests_properties(gst_net.installed PROPERTIES TIMEOUT 120)
    if(GST_LOG_DIR AND GST_EVENTLOOP_DIR)
        add_test(NAME gst_net.packaging COMMAND ${CMAKE_COMMAND}
            "-DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}" "-DBINARY=${CMAKE_CURRENT_BINARY_DIR}"
            "-DLOOP=${GST_EVENTLOOP_DIR}" "-DLOG=${GST_LOG_DIR}" "-DCONFIG=$<CONFIG>"
            "-DCOMPILER=${CMAKE_CXX_COMPILER}" "-DFLAGS=${CMAKE_CXX_FLAGS}"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/Packaging_test.cmake")
        set_tests_properties(gst_net.packaging PROPERTIES TIMEOUT 120)
    endif()
    add_executable(GST_net_tests tests/test_tcpclient.cpp)
    target_link_libraries(GST_net_tests PRIVATE GST::Net)
    add_test(NAME gst_net.integration COMMAND GST_net_tests)
    set_tests_properties(gst_net.integration PROPERTIES TIMEOUT 30)
    add_executable(GST_net_runtime_tests tests/test_runtime.cpp)
    target_link_libraries(GST_net_runtime_tests PRIVATE GST::Net GST::EventLoop)
    add_test(NAME gst_net.runtime COMMAND GST_net_runtime_tests)
    set_tests_properties(gst_net.runtime PROPERTIES TIMEOUT 20)
    add_executable(GST_net_lifetime_tests tests/test_lifetime.cpp)
    target_link_libraries(GST_net_lifetime_tests PRIVATE GST::Net)
    foreach(lifetime_case client_barrier server_barrier own_client own_server own_server_inline own_server_close cross_client immediate_stop)
        add_test(NAME gst_net.${lifetime_case} COMMAND GST_net_lifetime_tests ${lifetime_case})
        set_tests_properties(gst_net.${lifetime_case} PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(GST_net_destroy_stress tests/test_destroy_stress.cpp)
    target_link_libraries(GST_net_destroy_stress PRIVATE GST::Net)
    add_test(NAME gst_net.destroy_stress COMMAND GST_net_destroy_stress)
    set_tests_properties(gst_net.destroy_stress PROPERTIES TIMEOUT 30)
    add_executable(GST_net_callback_tests tests/test_callbacks.cpp)
    target_link_libraries(GST_net_callback_tests PRIVATE GST::Net)
    foreach(callback_case callback_validation callback_inline callback_pool)
        add_test(NAME gst_net.${callback_case} COMMAND GST_net_callback_tests ${callback_case})
        set_tests_properties(gst_net.${callback_case} PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(GST_net_logging_tests tests/test_logging.cpp)
    target_link_libraries(GST_net_logging_tests PRIVATE GST::Net GST::Log)
    target_link_options(GST_net_logging_tests PRIVATE "LINKER:--wrap=epoll_create")
    add_test(NAME gst_net.logging COMMAND GST_net_logging_tests)
    set_tests_properties(gst_net.logging PROPERTIES TIMEOUT 15)
    add_executable(GST_net_accept_tests tests/test_accept.cpp)
    target_link_libraries(GST_net_accept_tests PRIVATE GST::Net GST::Log)
    target_link_options(GST_net_accept_tests PRIVATE
        "LINKER:--wrap=getrlimit" "LINKER:--wrap=setrlimit" "LINKER:--wrap=accept4"
        "LINKER:--wrap=open" "LINKER:--wrap=epoll_ctl" "LINKER:--wrap=listen")
    foreach(accept_case auto_limit explicit_limit infinite_limit burst connection_cap emfile_backoff enfile_backoff)
        add_test(NAME gst_net.${accept_case} COMMAND GST_net_accept_tests ${accept_case})
        set_tests_properties(gst_net.${accept_case} PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(GST_net_inline_tests tests/test_inline.cpp)
    target_link_libraries(GST_net_inline_tests PRIVATE GST::Net)
    foreach(inline_case default_threads configured_threads reuse_port concurrent_send server_modes)
        add_test(NAME gst_net.${inline_case} COMMAND GST_net_inline_tests ${inline_case})
        set_tests_properties(gst_net.${inline_case} PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(GST_net_send_tests tests/test_send.cpp)
    target_link_libraries(GST_net_send_tests PRIVATE GST::Net)
    target_link_options(GST_net_send_tests PRIVATE
        "LINKER:--wrap=send" "LINKER:--wrap=accept4" "LINKER:--wrap=epoll_ctl")
    foreach(send_case direct_send queued_eagain partial_order parallel_order limit_before_write write_budget)
        add_test(NAME gst_net.${send_case} COMMAND GST_net_send_tests ${send_case})
        set_tests_properties(gst_net.${send_case} PROPERTIES TIMEOUT 15)
    endforeach()
    add_executable(GST_net_read_tests tests/test_read.cpp)
    target_link_libraries(GST_net_read_tests PRIVATE GST::Net)
    target_link_options(GST_net_read_tests PRIVATE
        "LINKER:--wrap=recv" "LINKER:--wrap=accept4" "LINKER:--wrap=connect" "LINKER:--wrap=epoll_ctl")
    foreach(read_case buffer_shrink read_budget stop_during_batch fragmented_frame empty_frame oversized_frame stuck_frame shrink_after_large)
        add_test(NAME gst_net.${read_case} COMMAND GST_net_read_tests ${read_case})
        set_tests_properties(gst_net.${read_case} PROPERTIES TIMEOUT 15)
    endforeach()
endif()

install(TARGETS GST_net EXPORT GSTNetTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    INCLUDES DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}
)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(EXPORT GSTNetTargets
    NAMESPACE GST::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/GSTNet
)

configure_package_config_file(
    cmake/GSTNetConfig.cmake.in
    ${CMAKE_CURRENT_BINARY_DIR}/GSTNetConfig.cmake
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/GSTNet
)
write_basic_package_version_file(
    ${CMAKE_CURRENT_BINARY_DIR}/GSTNetConfigVersion.cmake
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion
)
install(FILES
    ${CMAKE_CURRENT_BINARY_DIR}/GSTNetConfig.cmake
    ${CMAKE_CURRENT_BINARY_DIR}/GSTNetConfigVersion.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/GSTNet
)
