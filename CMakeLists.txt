cmake_minimum_required(VERSION 3.22)
project(ticker_relay LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# cx is used the way any outside project would: a tagged release fetched at configure time.
set(CX_TAG v0.5.0 CACHE STRING "cx release to build against")
set(CX_NET_TLS ON CACHE BOOL "" FORCE) # wss:// to the exchange
option(RELAY_IOURING "Build cx::net with io_uring for TCP reads and writes (Linux 5.19 or newer)" OFF)
set(CX_NET_IOURING ${RELAY_IOURING} CACHE BOOL "" FORCE)
include(FetchContent)
FetchContent_Declare(cx GIT_REPOSITORY https://github.com/cx-cpp/cx.git GIT_TAG ${CX_TAG})
FetchContent_MakeAvailable(cx)

add_executable(relay src/relay.cpp)
target_link_libraries(relay PRIVATE cx::net_tls)
add_executable(load src/load.cpp)
target_link_libraries(load PRIVATE cx::net)
foreach(target relay load)
  target_compile_options(${target} PRIVATE -Wall -Wextra)
endforeach()
