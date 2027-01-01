cmake_minimum_required(VERSION 3.20)
project(quant_feed_handler VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -march=native -mtune=native -flto -pthread")
    set(CMAKE_CXX_FLAGS_RELEASE "${CMAKE_CXX_FLAGS_RELEASE} -DNDEBUG")
elseif(MSVC)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} /O2 /arch:AVX2 /GL /MT")
endif()

find_package(benchmark REQUIRED)
find_package(Threads REQUIRED)

add_library(feed_handler STATIC
    src/itch_parser.cpp
    src/udp_receiver.cpp
    src/message_dispatcher.cpp
    src/sequence_tracker.cpp
)

target_include_directories(feed_handler PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)

target_link_libraries(feed_handler PUBLIC Threads::Threads)

add_executable(feed_benchmark
    bench/feed_benchmark.cpp
)

target_link_libraries(feed_benchmark feed_handler benchmark::benchmark_main Threads::Threads)

add_executable(feed_tests
    test/itch_parser_test.cpp
    test/sequence_tracker_test.cpp
    test/udp_receiver_test.cpp
)

target_link_libraries(feed_tests feed_handler Threads::Threads)

install(TARGETS feed_handler
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/ DESTINATION include)