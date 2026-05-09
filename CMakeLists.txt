cmake_minimum_required(VERSION 3.16)
project(lab3-distributed-join LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

find_package(CURL REQUIRED)
find_package(Threads REQUIRED)

# Common library: same module set as Lab 2 (networking + protocol + http +
# partitioner + storage backends), plus a metadata module specific to Lab 3.
add_library(common STATIC
    src/common/networking.cpp
    src/common/protocol.cpp
    src/common/http.cpp
    src/common/partitioner.cpp
    src/common/storage.cpp
    src/common/storage_peer.cpp
    src/common/metadata.cpp
)
target_include_directories(common PUBLIC src)
target_link_libraries(common PUBLIC CURL::libcurl Threads::Threads)

# Coordinator
add_executable(coordinator src/coordinator.cpp)
target_link_libraries(coordinator PRIVATE common)

# Worker (handles both partition and join phases)
add_executable(worker src/worker.cpp)
target_link_libraries(worker PRIVATE common)

# Unit tests
enable_testing()
add_executable(test_protocol tests/test_protocol.cpp)
target_link_libraries(test_protocol PRIVATE common)
add_test(NAME test_protocol COMMAND test_protocol)

add_executable(test_storage tests/test_storage.cpp)
target_link_libraries(test_storage PRIVATE common)
add_test(NAME test_storage COMMAND test_storage)

add_executable(test_metadata tests/test_metadata.cpp)
target_link_libraries(test_metadata PRIVATE common)
add_test(NAME test_metadata COMMAND test_metadata)
