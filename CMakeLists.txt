cmake_minimum_required(VERSION 3.22)
project(ticker_relay LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ieum is used the way any outside project would: a tagged release fetched at configure time.
set(IEUM_TAG v0.4.0 CACHE STRING "ieum release to build against")
set(ITDA_TLS ON CACHE BOOL "" FORCE) # wss:// to the exchange
option(RELAY_IOURING "Build itda with io_uring for TCP reads and writes (Linux 5.19 or newer)" OFF)
set(ITDA_IOURING ${RELAY_IOURING} CACHE BOOL "" FORCE)
include(FetchContent)
FetchContent_Declare(ieum GIT_REPOSITORY https://github.com/ieum-cpp/ieum.git GIT_TAG ${IEUM_TAG})
FetchContent_MakeAvailable(ieum)

add_executable(relay src/relay.cpp)
target_link_libraries(relay PRIVATE ieum::itda_tls)
add_executable(load src/load.cpp)
target_link_libraries(load PRIVATE ieum::itda)
foreach(target relay load)
  target_compile_options(${target} PRIVATE -Wall -Wextra)
endforeach()
