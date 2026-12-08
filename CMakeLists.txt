# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Yoav Bendor

cmake_minimum_required(VERSION 3.24)
project(nanoarrow2parquet LANGUAGES C CXX VERSION 0.1.0)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_C_STANDARD 11)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

option(N2P_BUILD_TESTS "Build nanoarrow2parquet tests" OFF)
option(N2P_BUILD_EXAMPLES "Build nanoarrow2parquet examples" ON)

# Detect whether we are the top-level project (standalone) so an embedding parent
# can supply nanoarrow / zstd targets itself.
if(CMAKE_SOURCE_DIR STREQUAL CMAKE_CURRENT_SOURCE_DIR)
    set(N2P_STANDALONE TRUE)
else()
    set(N2P_STANDALONE FALSE)
endif()

# Park FetchContent downloads in a stable, gitignored ./.deps that survives
# `rm -rf build` (honour a caller-provided base dir, e.g. a CI cache).
if(NOT DEFINED FETCHCONTENT_BASE_DIR)
    set(FETCHCONTENT_BASE_DIR "${CMAKE_SOURCE_DIR}/.deps" CACHE PATH "Fetched dependency sources")
endif()
include(FetchContent)

# --- nanoarrow (pinned to the same commit nanolance uses) ---
if(NOT TARGET nanoarrow_static)
    set(NANOARROW_IPC OFF CACHE BOOL "" FORCE)
    set(NANOARROW_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(NANOARROW_BUILD_APPS OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(nanoarrow
        GIT_REPOSITORY https://github.com/apache/arrow-nanoarrow.git
        GIT_TAG ffe61d3cd2d02da9e60cfc405cd6c50c512f64b9
    )
    FetchContent_MakeAvailable(nanoarrow)
endif()

# --- nanom (header-only): the Parquet metadata model and its Thrift compact encoder ---
# Page headers and the footer are nanom_formats::parquet structs (the same model
# parquet2nanoarrow reads), written with nanom/tagged_encode.hpp. Pinned; point
# FETCHCONTENT_SOURCE_DIR_NANOM at a local checkout to develop both together.
if(NOT TARGET nanom::nanom)
    FetchContent_Declare(nanom
        GIT_REPOSITORY https://github.com/yoavbendor/nanom.git
        GIT_TAG 16f8ec1d1113bb6b99160949d1a9b87dcf88c374
    )
    FetchContent_GetProperties(nanom)
    if(NOT nanom_POPULATED)
        FetchContent_Populate(nanom)  # headers only: do not pull nanom's tests/benches into this build
    endif()
    add_library(n2p_nanom INTERFACE)
    target_include_directories(n2p_nanom SYSTEM INTERFACE ${nanom_SOURCE_DIR}/include)
    add_library(nanom::nanom ALIAS n2p_nanom)
endif()

# --- zstd (page compression) ---
set(N2P_ZSTD_TARGET "")
if(TARGET libzstd_static)
    set(N2P_ZSTD_TARGET libzstd_static)
elseif(TARGET zstd::libzstd_static)
    set(N2P_ZSTD_TARGET zstd::libzstd_static)
elseif(TARGET zstd::libzstd)
    set(N2P_ZSTD_TARGET zstd::libzstd)
else()
    find_package(zstd QUIET)
    if(TARGET zstd::libzstd_static)
        set(N2P_ZSTD_TARGET zstd::libzstd_static)
    elseif(TARGET zstd::libzstd)
        set(N2P_ZSTD_TARGET zstd::libzstd)
    endif()
endif()
if(NOT N2P_ZSTD_TARGET)
    set(ZSTD_BUILD_PROGRAMS OFF CACHE BOOL "" FORCE)
    set(ZSTD_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(ZSTD_BUILD_SHARED OFF CACHE BOOL "" FORCE)
    set(ZSTD_BUILD_STATIC ON CACHE BOOL "" FORCE)
    FetchContent_Declare(_n2p_zstd
        GIT_REPOSITORY https://github.com/facebook/zstd.git
        GIT_TAG v1.5.6
        SOURCE_SUBDIR build/cmake
    )
    FetchContent_MakeAvailable(_n2p_zstd)
    if(TARGET libzstd_static)
        set(N2P_ZSTD_TARGET libzstd_static)
        # zstd's CMake doesn't always export usable include dirs for in-tree use.
        target_include_directories(libzstd_static INTERFACE
            $<BUILD_INTERFACE:${_n2p_zstd_SOURCE_DIR}/lib>)
    endif()
endif()

# --- library ---
add_library(nanoarrow2parquet STATIC src/writer.cpp)

# s3:// outputs (N2P_S3=ON): nanos3reader's spilling writer, which needs libcurl. Off by default, so the library
# keeps no network dependency. The pin is a commit (nanos3reader's 0.6.0 range adapters); switch to its tag once
# that exists.
option(N2P_S3 "Write s3:// outputs through nanos3reader (needs libcurl)" OFF)
if(N2P_S3)
    find_package(CURL REQUIRED)
    set(NANOS3READER_CRYPTO bundled CACHE STRING "" FORCE)  # no OpenSSL dependency
    set(NANOS3READER_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(NANOS3READER_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    set(NANOS3READER_BUILD_TOOLS OFF CACHE BOOL "" FORCE)
    set(NANOS3READER_BUILD_INTEGRATION_TESTS OFF CACHE BOOL "" FORCE)
    set(NANOS3READER_BUILD_PYTHON_BINDINGS OFF CACHE BOOL "" FORCE)
    FetchContent_Declare(nanos3reader
        GIT_REPOSITORY https://github.com/yoavbendor/nanos3reader.git
        GIT_TAG 65aa2e7a561a934d59b9f7c123420018502213de
    )
    FetchContent_MakeAvailable(nanos3reader)
    target_sources(nanoarrow2parquet PRIVATE src/s3_output.cpp)
    target_compile_definitions(nanoarrow2parquet PRIVATE N2P_HAVE_S3=1)
    target_link_libraries(nanoarrow2parquet PRIVATE nanos3reader::nanos3reader)
    if(N2P_BUILD_TESTS)
        # Writes the same batches to a local file and to s3://, and compares them (needs an S3 endpoint).
        add_executable(test_s3_output tests/test_s3_output.cpp)
        target_link_libraries(test_s3_output PRIVATE nanoarrow2parquet nanoarrow_static nanos3reader::nanos3reader)
        add_test(NAME s3_output COMMAND test_s3_output)
        set_tests_properties(s3_output PROPERTIES SKIP_RETURN_CODE 77)
    endif()
endif()
target_include_directories(nanoarrow2parquet PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>)
target_include_directories(nanoarrow2parquet PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(nanoarrow2parquet PUBLIC nanoarrow_static PRIVATE nanom::nanom ${N2P_ZSTD_TARGET})
add_library(nanoarrow2parquet::nanoarrow2parquet ALIAS nanoarrow2parquet)

# --- single-header amalgamation ---
# The split sources above are the source of truth; single_include/ is generated
# from them by scripts/amalgamate.py and committed so consumers can vendor one
# file. `make n2p_amalgamate` regenerates it; the single-header test below keeps
# it honest at build time.
find_package(Python3 COMPONENTS Interpreter QUIET)
set(N2P_SINGLE_HEADER ${CMAKE_CURRENT_SOURCE_DIR}/single_include/nanoarrow2parquet.h)
if(Python3_Interpreter_FOUND)
    add_custom_target(n2p_amalgamate
        COMMAND ${Python3_EXECUTABLE}
                ${CMAKE_CURRENT_SOURCE_DIR}/scripts/amalgamate.py
                -o ${N2P_SINGLE_HEADER}
        BYPRODUCTS ${N2P_SINGLE_HEADER}
        WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
        COMMENT "Regenerating single_include/nanoarrow2parquet.h")
endif()

# Header-only interface target for embedders who prefer the single header. They
# still link nanoarrow + zstd and need nanom's headers (the implementation uses all three).
add_library(nanoarrow2parquet_single INTERFACE)
target_include_directories(nanoarrow2parquet_single INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/single_include>)
target_link_libraries(nanoarrow2parquet_single INTERFACE nanom::nanom)  # header-only
add_library(nanoarrow2parquet::single ALIAS nanoarrow2parquet_single)

if(N2P_BUILD_EXAMPLES)
    add_executable(arrow2parquet_demo examples/arrow2parquet_demo.cpp)
    target_link_libraries(arrow2parquet_demo PRIVATE nanoarrow2parquet nanoarrow_static)

    # pcapng2parquet: full pcap/pcapng parsing (L1 + L2/L3/L4 + PTP) -> per-PDU Parquet tables, the
    # Parquet-output twin of nanolance's pcapng2lance. It vendors the SAME nanotins parsing stack (as a
    # git submodule) and reuses its soatins -> Arrow reflection; only the output endpoint is
    # nanoarrow2parquet instead of nanolance. We pull in JUST soatins (the reflection nucleus: boost +
    # nanoarrow, reusing OUR nanoarrow_static target) and add nanotins's header-only include dir directly
    # -- deliberately NOT add_subdirectory(extern/nanotins), so nanotins's stdexec FetchContent (only
    # needed for its bulk path, which this example does not use -- decode runs serially) never runs.
    set(N2P_NANOTINS_DIR ${CMAKE_CURRENT_SOURCE_DIR}/examples/pcapng2parquet/extern/nanotins)
    if(NOT EXISTS "${N2P_NANOTINS_DIR}/CMakeLists.txt")
        # The other examples (and the tests that use them) do not need nanotins: skip only this one.
        message(WARNING
            "examples/pcapng2parquet/extern/nanotins is empty -- pcapng2parquet is skipped "
            "(run: git submodule update --init --recursive)")
    else()
        add_subdirectory(${N2P_NANOTINS_DIR}/soatins ${CMAKE_CURRENT_BINARY_DIR}/soatins)

        add_executable(pcapng2parquet examples/pcapng2parquet/src/pcapng2parquet_main.cpp)
        target_include_directories(pcapng2parquet PRIVATE
            ${CMAKE_CURRENT_SOURCE_DIR}/examples/pcapng2parquet/include
            ${N2P_NANOTINS_DIR}/nanotins/include
            ${N2P_NANOTINS_DIR}/examples/lldp)  # the user-written LLDP DPAR palette (lldp.hpp)
        target_link_libraries(pcapng2parquet PRIVATE nanoarrow2parquet nanoarrow_static soatins_core)
    endif()
endif()

# --- benchmarks (vs Apache Parquet C++) ---
option(N2P_BUILD_BENCHMARKS "Build write benchmarks vs Apache Parquet C++" OFF)
if(N2P_BUILD_BENCHMARKS)
    add_executable(bench_n2p bench/bench_n2p.cpp)
    target_include_directories(bench_n2p PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/bench)
    target_link_libraries(bench_n2p PRIVATE nanoarrow2parquet nanoarrow_static)

    # Compile-time SoA path benchmark. Links only nanoarrow2parquet (no nanoarrow),
    # matching how the SoA front-end is meant to be consumed.
    add_executable(bench_n2p_soa bench/bench_n2p_soa.cpp)
    target_include_directories(bench_n2p_soa PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/bench)
    target_link_libraries(bench_n2p_soa PRIVATE nanoarrow2parquet)

    # The Apache baseline links the Parquet C++ libraries. By default we discover
    # the ones bundled in an installed pyarrow wheel (headers + libarrow/libparquet
    # shared objects), which avoids building Arrow from source. Override with
    # -DARROW_INCLUDE_DIR=... -DARROW_LIB_DIR=... to use a system/conda Arrow.
    if(NOT DEFINED ARROW_INCLUDE_DIR OR NOT DEFINED ARROW_LIB_DIR)
        find_package(Python3 COMPONENTS Interpreter QUIET)
        if(Python3_Interpreter_FOUND)
            execute_process(
                COMMAND ${Python3_EXECUTABLE} -c
                    "import pyarrow,os;print(pyarrow.get_include());print(os.path.dirname(pyarrow.__file__))"
                OUTPUT_VARIABLE _pa_out OUTPUT_STRIP_TRAILING_WHITESPACE
                RESULT_VARIABLE _pa_rc ERROR_QUIET)
            if(_pa_rc EQUAL 0)
                string(REGEX MATCHALL "[^\n]+" _pa_lines "${_pa_out}")
                list(GET _pa_lines 0 _pa_inc)
                list(GET _pa_lines 1 _pa_lib)
                if(NOT DEFINED ARROW_INCLUDE_DIR)
                    set(ARROW_INCLUDE_DIR "${_pa_inc}")
                endif()
                if(NOT DEFINED ARROW_LIB_DIR)
                    set(ARROW_LIB_DIR "${_pa_lib}")
                endif()
            endif()
        endif()
    endif()

    if(DEFINED ARROW_INCLUDE_DIR AND DEFINED ARROW_LIB_DIR)
        file(GLOB _arrow_so "${ARROW_LIB_DIR}/libarrow.so*")
        file(GLOB _parquet_so "${ARROW_LIB_DIR}/libparquet.so*")
        if(_arrow_so AND _parquet_so)
            list(GET _arrow_so 0 ARROW_SO)
            list(GET _parquet_so 0 PARQUET_SO)
            add_executable(bench_arrow bench/bench_arrow.cpp)
            target_include_directories(bench_arrow PRIVATE
                ${CMAKE_CURRENT_SOURCE_DIR}/bench ${ARROW_INCLUDE_DIR})
            target_link_libraries(bench_arrow PRIVATE ${PARQUET_SO} ${ARROW_SO})
            set_target_properties(bench_arrow PROPERTIES
                BUILD_RPATH "${ARROW_LIB_DIR}" INSTALL_RPATH "${ARROW_LIB_DIR}")
            message(STATUS "bench_arrow: using Arrow at ${ARROW_LIB_DIR}")
        else()
            message(WARNING "bench_arrow skipped: no libarrow/libparquet in ${ARROW_LIB_DIR}")
        endif()
    else()
        message(WARNING "bench_arrow skipped: Arrow C++ not found (install pyarrow "
                        "or set -DARROW_INCLUDE_DIR / -DARROW_LIB_DIR). bench_n2p still builds.")
    endif()
endif()

if(N2P_BUILD_TESTS)
    enable_testing()

    # The writer as a shared C library, so tests/oracle_roundtrip.py can drive it from Python
    # (ctypes + the Arrow C Data Interface) with any pyarrow table.
    add_library(n2p_oracle_c SHARED src/writer.cpp)
    target_include_directories(n2p_oracle_c PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/include ${CMAKE_CURRENT_SOURCE_DIR}/src)
    # A shared library cannot take a distro's static libzstd.a (built without -fPIC): link the
    # package's shared zstd when there is one, else the in-tree static build, compiled with -fPIC.
    set(_n2p_oracle_zstd ${N2P_ZSTD_TARGET})
    if(TARGET zstd::libzstd_shared)
        set(_n2p_oracle_zstd zstd::libzstd_shared)
    elseif(TARGET libzstd_static)
        set_target_properties(libzstd_static PROPERTIES POSITION_INDEPENDENT_CODE ON)
    endif()
    target_link_libraries(n2p_oracle_c PRIVATE nanoarrow_static nanom::nanom ${_n2p_oracle_zstd})
    add_executable(test_roundtrip tests/test_roundtrip.cpp)
    target_include_directories(test_roundtrip PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    target_link_libraries(test_roundtrip PRIVATE nanoarrow2parquet nanoarrow_static nanom::nanom)
    add_test(NAME test_roundtrip COMMAND test_roundtrip)

    # Single-header build: two TUs share the amalgamated header (one defines the
    # implementation macro), proving it compiles and links with no ODR clashes.
    add_executable(test_single_header
        tests/test_single_header.cpp
        tests/test_single_header_decls.cpp)
    target_link_libraries(test_single_header PRIVATE
        nanoarrow2parquet::single nanoarrow_static ${N2P_ZSTD_TARGET})
    add_test(NAME test_single_header COMMAND test_single_header)

    # Keep the committed amalgamation in sync with the split sources.
    if(Python3_Interpreter_FOUND)
        add_test(NAME amalgamation_up_to_date
                 COMMAND ${Python3_EXECUTABLE}
                         ${CMAKE_CURRENT_SOURCE_DIR}/scripts/amalgamate.py
                         -o ${N2P_SINGLE_HEADER} --check)
    endif()

    # Nullable (OPTIONAL columns / definition levels) + Arrow null type roundtrip.
    add_executable(test_nullable tests/test_nullable.cpp)
    target_link_libraries(test_nullable PRIVATE nanoarrow2parquet nanoarrow_static)

    # Nested struct column roundtrip (multi-level definition levels).
    add_executable(test_struct tests/test_struct.cpp)
    target_link_libraries(test_struct PRIVATE nanoarrow2parquet nanoarrow_static)
    # Malformed lists and maps (offsets backwards / past the child, nulls where none are allowed,
    # slices) are refused, never read out of bounds.
    add_executable(test_list_refusals tests/test_list_refusals.cpp)
    target_link_libraries(test_list_refusals PRIVATE nanoarrow2parquet nanoarrow_static)
    add_test(NAME list_refusals COMMAND test_list_refusals ${CMAKE_CURRENT_BINARY_DIR}/n2p_list_refusals.parquet)

    # Mixed-type wide table (uint8/16/32/64, float32/64) across the 16384 boundary,
    # REQUIRED and nullable -- regression guard for the mixed-type corruption report.
    add_executable(test_mixed_types tests/test_mixed_types.cpp)
    target_link_libraries(test_mixed_types PRIVATE nanoarrow2parquet nanoarrow_static)

    # BYTE_ARRAY encoding chooser: PLAIN fallback vs RLE_DICTIONARY.
    add_executable(test_strings tests/test_strings.cpp)
    target_link_libraries(test_strings PRIVATE nanoarrow2parquet nanoarrow_static)

    # Arrow dictionary columns (dict<uint16|int8|uint32, utf8|binary>) over three batches, plus the refusals.
    add_executable(test_dictionary tests/test_dictionary.cpp)
    target_link_libraries(test_dictionary PRIVATE nanoarrow2parquet nanoarrow_static)

    # Native struct-of-arrays path. Links only nanoarrow2parquet -- NOT nanoarrow --
    # to prove the SoA front-end reaches Parquet without the Arrow C builders.
    add_executable(test_soa tests/test_soa.cpp)
    target_link_libraries(test_soa PRIVATE nanoarrow2parquet)

    add_executable(test_soa_nullable tests/test_soa_nullable.cpp)
    target_link_libraries(test_soa_nullable PRIVATE nanoarrow2parquet)

    add_executable(test_soa_strings tests/test_soa_strings.cpp)
    target_link_libraries(test_soa_strings PRIVATE nanoarrow2parquet)

    add_executable(test_soa_bool tests/test_soa_bool.cpp)
    target_link_libraries(test_soa_bool PRIVATE nanoarrow2parquet)

    add_executable(test_soa_struct tests/test_soa_struct.cpp)
    target_link_libraries(test_soa_struct PRIVATE nanoarrow2parquet)

    add_executable(test_soa_fixed_binary tests/test_soa_fixed_binary.cpp)
    target_link_libraries(test_soa_fixed_binary PRIVATE nanoarrow2parquet)

    find_package(Python3 COMPONENTS Interpreter)
    if(Python3_Interpreter_FOUND)
        # End-to-end: pcapng2parquet decodes a synthesized capture (Ethernet/IPv4/UDP + LLDP) and the
        # per-layer Parquet tables read back correctly via pyarrow. Skips (77) when pyarrow is absent or
        # the example was not built (needs the nanotins submodule).
        if(TARGET pcapng2parquet)
            add_test(NAME pcapng2parquet_check
                     COMMAND ${Python3_EXECUTABLE}
                             ${CMAKE_CURRENT_SOURCE_DIR}/examples/pcapng2parquet/tests/check_pcapng2parquet.py
                             $<TARGET_FILE:pcapng2parquet>)
            set_tests_properties(pcapng2parquet_check PROPERTIES SKIP_RETURN_CODE 77)
        endif()

        # Format correctness against independent readers: every written table must read back
        # exactly in pyarrow, arrow-rs (tests/arrow_rs_oracle, built by cargo when available) and,
        # when N2P_P2N_C_LIB points at libparquet2nanoarrow_c, parquet2nanoarrow; footers must agree.
        set(N2P_P2N_C_LIB "-" CACHE STRING "parquet2nanoarrow C ABI library for the oracle test (- = skip)")
        find_program(N2P_CARGO cargo)
        set(_n2p_rs_oracle "-")
        if(N2P_CARGO)
            set(_n2p_rs_dir ${CMAKE_CURRENT_SOURCE_DIR}/tests/arrow_rs_oracle)
            add_test(NAME build_arrow_rs_oracle
                     COMMAND ${N2P_CARGO} build --release --quiet --manifest-path ${_n2p_rs_dir}/Cargo.toml
                             --target-dir ${CMAKE_CURRENT_BINARY_DIR}/arrow_rs_oracle)
            set_tests_properties(build_arrow_rs_oracle PROPERTIES FIXTURES_SETUP arrow_rs_oracle TIMEOUT 1800)
            set(_n2p_rs_oracle ${CMAKE_CURRENT_BINARY_DIR}/arrow_rs_oracle/release/arrow_rs_oracle)
        endif()
        add_test(NAME oracle_roundtrip
                 COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/oracle_roundtrip.py
                         $<TARGET_FILE:n2p_oracle_c> ${_n2p_rs_oracle} ${N2P_P2N_C_LIB})
        set_tests_properties(oracle_roundtrip PROPERTIES SKIP_RETURN_CODE 77)
        if(N2P_CARGO)
            set_tests_properties(oracle_roundtrip PROPERTIES FIXTURES_REQUIRED arrow_rs_oracle)
        endif()

        # The demo binary exists only when examples are built.
        if(N2P_BUILD_EXAMPLES)
            add_test(NAME smoke_pyarrow
                     COMMAND ${CMAKE_COMMAND} -E env
                             N2P_DEMO=$<TARGET_FILE:arrow2parquet_demo>
                             PYTHON=${Python3_EXECUTABLE}
                             bash ${CMAKE_CURRENT_SOURCE_DIR}/tests/smoke_pyarrow_roundtrip.sh)
        endif()

        add_test(NAME nullable_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_nullable> ${CMAKE_CURRENT_BINARY_DIR}/n2p_nulls.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_nullable.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_nulls.parquet")

        add_test(NAME struct_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_struct> ${CMAKE_CURRENT_BINARY_DIR}/n2p_structs.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_struct.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_structs.parquet")

        add_test(NAME strings_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_strings> ${CMAKE_CURRENT_BINARY_DIR}/n2p_strings.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_strings.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_strings.parquet")

        add_test(NAME dictionary_writer COMMAND test_dictionary ${CMAKE_CURRENT_BINARY_DIR}/n2p_dictionary_writer.parquet)

        add_test(NAME dictionary_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_dictionary> ${CMAKE_CURRENT_BINARY_DIR}/n2p_dictionary.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_dictionary.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_dictionary.parquet")

        add_test(NAME soa_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa.parquet")

        add_test(NAME soa_nullable_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa_nullable> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_nullable.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa_nullable.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_nullable.parquet")

        add_test(NAME soa_strings_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa_strings> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_strings.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa_strings.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_strings.parquet")

        add_test(NAME soa_bool_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa_bool> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_bool.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa_bool.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_bool.parquet")

        add_test(NAME soa_struct_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa_struct> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_struct.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa_struct.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_struct.parquet")

        add_test(NAME soa_fixed_binary_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_soa_fixed_binary> ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_fixed_binary.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_soa_fixed_binary.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_soa_fixed_binary.parquet")

        add_test(NAME mixed_types_roundtrip
                 COMMAND bash -c
                     "$<TARGET_FILE:test_mixed_types> ${CMAKE_CURRENT_BINARY_DIR}/n2p_mixed.parquet \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_mixed_null.parquet && \
                      ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/check_mixed_types.py \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_mixed.parquet \
                      ${CMAKE_CURRENT_BINARY_DIR}/n2p_mixed_null.parquet")
    endif()

    # Performance/size regression gate vs Apache Parquet C++. Only registered when
    # the benchmarks are built (-DN2P_BUILD_BENCHMARKS=ON, which needs the Apache
    # baseline). Compares the two writers on the same machine, so the ratios are
    # stable under CI noise; a small fast matrix keeps it to a few seconds.
    if(Python3_Interpreter_FOUND AND TARGET bench_n2p AND TARGET bench_arrow)
        add_test(NAME bench_regression
                 COMMAND ${Python3_EXECUTABLE}
                         ${CMAKE_CURRENT_SOURCE_DIR}/bench/run_bench.py --check
                         --bin-dir ${CMAKE_CURRENT_BINARY_DIR}
                         --totals 128 --chunks 64 --codecs zstd,uncompressed --repeat 3)
    endif()
endif()
