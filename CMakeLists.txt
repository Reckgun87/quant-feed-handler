cmake_minimum_required(VERSION 3.20)
project(quant_feed_handler VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(QUANT_FEED_BUILD_BENCH "Build the microbenchmark executable" ON)

find_package(Threads REQUIRED)

set(FEED_SOURCES
    src/itch_parser.cpp
    src/sequence_tracker.cpp
)

# UDPReceiver and FeedHandler use POSIX sockets and are Linux/POSIX only.
if(UNIX)
    list(APPEND FEED_SOURCES
        src/udp_receiver.cpp
        src/message_dispatcher.cpp
    )
endif()

add_library(feed_handler STATIC ${FEED_SOURCES})

target_include_directories(feed_handler PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)
target_compile_features(feed_handler PUBLIC cxx_std_20)
target_link_libraries(feed_handler PUBLIC Threads::Threads)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(feed_handler PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_executable(itch_parser_tests test/itch_parser_test.cpp)
target_link_libraries(itch_parser_tests PRIVATE feed_handler)

add_executable(sequence_tracker_tests test/sequence_tracker_test.cpp)
target_link_libraries(sequence_tracker_tests PRIVATE feed_handler)

enable_testing()
add_test(NAME itch_parser_tests COMMAND itch_parser_tests)
add_test(NAME sequence_tracker_tests COMMAND sequence_tracker_tests)

if(UNIX)
    add_executable(udp_receiver_tests test/udp_receiver_test.cpp)
    target_link_libraries(udp_receiver_tests PRIVATE feed_handler)
    add_test(NAME udp_receiver_tests COMMAND udp_receiver_tests)
endif()

if(QUANT_FEED_BUILD_BENCH)
    add_executable(feed_benchmark bench/feed_benchmark.cpp)
    target_link_libraries(feed_benchmark PRIVATE feed_handler)
endif()

install(TARGETS feed_handler
    ARCHIVE DESTINATION lib
    LIBRARY DESTINATION lib
)
install(DIRECTORY include/ DESTINATION include)
