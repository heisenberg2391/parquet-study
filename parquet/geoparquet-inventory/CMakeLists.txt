cmake_minimum_required(VERSION 3.16)
project(geoparquet_inventory LANGUAGES CXX)

add_executable(parquet_footer src/footer_reader.cpp)
target_compile_features(parquet_footer PRIVATE cxx_std_17)
set_target_properties(parquet_footer PROPERTIES CXX_EXTENSIONS OFF)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    target_compile_options(parquet_footer PRIVATE -Wall -Wextra -Wpedantic)
endif()
