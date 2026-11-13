execute_process(COMMAND "${CMAKE_COMMAND}" -S "${SOURCE}/tests/packaging"
    -B "${BINARY}/packaging-build" "-DNET=${SOURCE}" "-DLOOP=${LOOP}" "-DLOG=${LOG}"
    "-DCMAKE_BUILD_TYPE=${CONFIG}" "-DCMAKE_CXX_COMPILER=${COMPILER}" "-DCMAKE_CXX_FLAGS=${FLAGS}"
    RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "默认配置或重复引入检查失败: ${result}")
endif()
execute_process(COMMAND "${CMAKE_COMMAND}" --build "${BINARY}/packaging-build" --parallel 2
    RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "重复依赖构建失败: ${result}")
endif()
execute_process(COMMAND "${BINARY}/packaging-build/reuse_check" RESULT_VARIABLE result)
if(NOT result EQUAL 0)
    message(FATAL_ERROR "重复依赖运行失败: ${result}")
endif()
