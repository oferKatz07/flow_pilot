cmake_minimum_required(VERSION 3.16)
project(flow_pilot VERSION 0.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Debug symbols for debugging - disable all optimizations
if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Debug)
endif()
set(CMAKE_CXX_FLAGS_DEBUG "-g -O0 -fno-omit-frame-pointer")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g -O0 -fno-omit-frame-pointer")
set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -g")

find_package(Boost QUIET CONFIG COMPONENTS system)
if(NOT TARGET Boost::system)
    find_path(BOOST_HEADER_ROOT boost/version.hpp
        PATHS /usr/local/include /usr/include
        NO_DEFAULT_PATH
    )

    if(NOT BOOST_HEADER_ROOT AND EXISTS "/usr/include/boost_back/version.hpp")
        set(BOOST_HEADER_ROOT "${CMAKE_BINARY_DIR}/boost_compat_include")
        file(MAKE_DIRECTORY "${BOOST_HEADER_ROOT}")
        file(CREATE_LINK
            "/usr/include/boost_back"
            "${BOOST_HEADER_ROOT}/boost"
            RESULT BOOST_COMPAT_LINK_RESULT
            SYMBOLIC
        )
        if(NOT BOOST_COMPAT_LINK_RESULT STREQUAL "0" AND NOT EXISTS "${BOOST_HEADER_ROOT}/boost/version.hpp")
            message(FATAL_ERROR "Failed to create Boost compatibility include link: ${BOOST_COMPAT_LINK_RESULT}")
        endif()
        message(STATUS "Using Boost headers from /usr/include/boost_back via ${BOOST_HEADER_ROOT}")
    endif()

    if(NOT BOOST_HEADER_ROOT)
        message(FATAL_ERROR "Boost headers not found. Install Boost headers and retry.")
    endif()

    add_library(Boost::system INTERFACE IMPORTED)
    target_include_directories(Boost::system INTERFACE "${BOOST_HEADER_ROOT}")
endif()

find_package(nlohmann_json 3.2.0 REQUIRED)
find_package(spdlog REQUIRED)
find_package(fmt REQUIRED)

# Find Google Test
find_package(GTest REQUIRED)

# Find sqlite3 (library)
find_library(SQLITE3_LIB sqlite3)
if(SQLITE3_LIB)
    set(SQLITE3_LIBS ${SQLITE3_LIB})
else()
    message(FATAL_ERROR "sqlite3 library not found")
endif()

find_library(NLOHMANN_JSON_SCHEMA_VALIDATOR_LIB
    NAMES nlohmann_json_schema_validator
    PATHS /usr/local/lib /usr/lib
)
if(NOT NLOHMANN_JSON_SCHEMA_VALIDATOR_LIB)
    message(FATAL_ERROR "nlohmann json schema validator library not found")
endif()

set(FLOW_PILOT_SOURCES
    src/logger.cpp
    src/redis_command_executor.cpp
    src/redis_db_async.cpp
    src/redis_db_async_admission.cpp
    src/redis_db_async_completion.cpp
    src/redis_db_async_execution_queue.cpp
    src/redis_db_async_jobs.cpp
    src/redis_db_async_retry.cpp
    src/redis_db_async_workflow.cpp
    src/redis_keys.cpp
    src/sqlite_db.cpp
    src/admission_failure_handler.cpp
    src/db_factory.cpp
    src/async_db.cpp
    src/client_sqlite_config_manager.cpp
    src/client_test_config_manager.cpp
    src/client_config_manager_factory.cpp
    src/request_handlers.cpp
    src/http_server.cpp
    src/workflow_runtime_generator.cpp
    src/workflow_admission_service.cpp
    src/flow_pilot_runtime.cpp
    src/completion_handler.cpp
    src/retry_handler.cpp
    src/scheduler.cpp
    src/worker_thread.cpp
)

# Build a library from all project sources (exclude main.cpp)
add_library(flow_pilot_lib STATIC ${FLOW_PILOT_SOURCES})
target_include_directories(flow_pilot_lib PUBLIC include)
target_compile_features(flow_pilot_lib PRIVATE cxx_std_20)
target_link_libraries(flow_pilot_lib PRIVATE
    nlohmann_json::nlohmann_json
    spdlog::spdlog
    fmt::fmt
    ${NLOHMANN_JSON_SCHEMA_VALIDATOR_LIB}
)
target_link_libraries(flow_pilot_lib PUBLIC Boost::system)

# Provide schema path to sources that use WORKFLOW_SCHEMA_PATH
target_compile_definitions(flow_pilot_lib PRIVATE WORKFLOW_SCHEMA_PATH="${CMAKE_SOURCE_DIR}/schema/workflow_request.schema.json")

# Link sqlite3 into the library if found
if(DEFINED SQLITE3_LIBS)
    target_link_libraries(flow_pilot_lib PRIVATE ${SQLITE3_LIBS})
endif()

# Main executable (keeps only main.cpp)
add_executable(flow_pilot src/main.cpp)
target_link_libraries(flow_pilot PRIVATE flow_pilot_lib)
target_compile_definitions(flow_pilot PRIVATE WORKFLOW_SCHEMA_PATH="${CMAKE_SOURCE_DIR}/schema/workflow_request.schema.json")

# Test executable
add_executable(flow_pilot_tests
    tests/workflow_validator_test.cpp
    tests/async_sqlite_db_test.cpp
    tests/redis_db_async_validator_test.cpp
    tests/completion_handler_test.cpp
    tests/flow_pilot_functional_test.cpp
    tests/scheduler_worker_test.cpp
    tests/process_shutdown_test.cpp
)

target_include_directories(flow_pilot_tests PRIVATE include)
target_compile_features(flow_pilot_tests PRIVATE cxx_std_20)
target_link_libraries(flow_pilot_tests PRIVATE
    GTest::gtest_main
    flow_pilot_lib
)

target_compile_definitions(flow_pilot_tests PRIVATE WORKFLOW_SCHEMA_PATH="${CMAKE_SOURCE_DIR}/schema/workflow_request.schema.json")
target_compile_definitions(flow_pilot_tests PRIVATE FLOW_PILOT_EXECUTABLE=\"$<TARGET_FILE:flow_pilot>\")

# Enable testing
enable_testing()
add_test(NAME workflow_validator_tests COMMAND flow_pilot_tests)

# Add a custom target to run tests
add_custom_target(run_tests
    COMMAND ${CMAKE_CTEST_COMMAND} --output-on-failure
    DEPENDS flow_pilot_tests
    COMMENT "Running all tests"
)
