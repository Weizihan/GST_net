set(prefix "${BINARY}/external-three-prefix")
execute_process(COMMAND "${CMAKE_COMMAND}" --install "${BINARY}" --prefix "${prefix}" --config "${CONFIG}"
    RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "三库安装失败: ${result}")
endif()
foreach(flat_header Server.h Buffer.h Socket.h EventLoop.h GstLog.h src)
    if(EXISTS "${prefix}/include/${flat_header}")
        message(FATAL_ERROR "安装包含旧平铺路径: ${flat_header}")
    endif()
endforeach()
file(COPY "${SOURCE}/tests/external/" DESTINATION "${BINARY}/external-three-consumer-source")
execute_process(COMMAND "${CMAKE_COMMAND}" -S "${BINARY}/external-three-consumer-source"
    -B "${BINARY}/external-three-build" "-DCMAKE_PREFIX_PATH=${prefix}"
    "-DPUBLIC_INCLUDE_ROOT=${prefix}/include" "-DCMAKE_BUILD_TYPE=${CONFIG}"
    "-DCMAKE_CXX_COMPILER=${COMPILER}" "-DCMAKE_CXX_FLAGS=${FLAGS}"
    RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "完全外部工程配置失败: ${result}")
endif()
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${BINARY}/external-three-build" --parallel 2
    RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "完全外部工程构建失败: ${result}")
endif()
execute_process(COMMAND "${BINARY}/external-three-build/installed_consumer" RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "完全外部工程回显失败: ${result}")
endif()
