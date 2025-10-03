cmake_minimum_required(VERSION 3.10)
project(ranbytes)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
add_compile_definitions(_WIN32_WINNT=0x0601)

add_executable(ranbytes_server main.cpp server.cpp)

if(WIN32)
  target_link_libraries(ranbytes_server ws2_32)
endif()

target_include_directories(ranbytes_server PRIVATE include)