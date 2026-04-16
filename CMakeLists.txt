cmake_minimum_required(VERSION 3.20)
project(SpanFSLite CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -O3 -flto -pthread")

find_package(liburing REQUIRED)
find_package(RocksDB REQUIRED)
find_package(blake3 REQUIRED)

# The Public API Header path
include_directories(include)

# The Core Engine Library (No executable yet, just the hardened static lib)
add_library(spanfs_core STATIC
    src/core/block_allocator.cpp
    src/core/io_uring_backend.cpp
    src/core/dedupe_chunker.cpp
    src/core/storage_pipeline.cpp
    src/network/cluster_gossip.cpp
)

target_link_libraries(spanfs_core PRIVATE 
    uring::uring 
    RocksDB::rocksdb 
    blake3::blake3
)