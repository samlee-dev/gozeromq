# Runs the upstream libzmq test suite (tests/libzmq/tests, imported untouched
# by tools/import-libzmq.sh) against a libzmq shared library.
#
# The tests only use the C API, so the library can be the Go implementation
# (`make lib`, built from capi/) as well as the C++ one, which serves as
# the reference to validate this harness. Use `make test` / `make
# test-reference` from the repository root, or:
#
#   cmake -S tests -B build/tests -DZMQ_LIBRARY=/path/to/libzmq.so
cmake_minimum_required(VERSION 3.28)
project(gozmq_tests C CXX)

set(UPSTREAM "${CMAKE_CURRENT_LIST_DIR}/libzmq")
if(NOT EXISTS "${UPSTREAM}/tests/CMakeLists.txt")
  message(FATAL_ERROR "upstream snapshot missing, run tools/import-libzmq.sh")
endif()

# --- library under test -------------------------------------------------------
set(ZMQ_LIBRARY "" CACHE FILEPATH "The libzmq shared library to test")
if(NOT ZMQ_LIBRARY OR NOT EXISTS "${ZMQ_LIBRARY}")
  message(FATAL_ERROR "set -DZMQ_LIBRARY=/path/to/libzmq.so (got '${ZMQ_LIBRARY}')")
endif()
message(STATUS "Library under test: ${ZMQ_LIBRARY}")

add_library(libzmq SHARED IMPORTED GLOBAL)
set_target_properties(libzmq PROPERTIES IMPORTED_LOCATION "${ZMQ_LIBRARY}")
if(WIN32)
  # MinGW's linker links against a DLL directly: it is its own import
  # library.
  set_target_properties(libzmq PROPERTIES IMPORTED_IMPLIB "${ZMQ_LIBRARY}")
endif()

# --- what upstream's top-level CMakeLists.txt provides to tests/ ----------------
# Must agree with config/platform.hpp.
set(ZeroMQ_SOURCE_DIR "${UPSTREAM}")
set(ZeroMQ_BINARY_DIR "${CMAKE_CURRENT_LIST_DIR}/config") # where platform.hpp is
set(BUILD_SHARED ON)
set(BUILD_STATIC OFF)
set(ENABLE_DRAFTS ON)
set(ZMQ_HAVE_CURVE ON)
set(ZMQ_HAVE_IPC ON)
set(HAVE_FORK ON)
set(ZMQ_HAVE_BUSY_POLL ON)
if(WIN32)
  # Cross-compiled with MinGW-w64 and run under Wine (mingw-w64.cmake,
  # make test-windows): the Windows build configuration, which has no IPC
  # (Wine has no AF_UNIX sockets) and no fork. test_security_curve is not
  # built: it needs libsodium on the test side.
  set(ZeroMQ_BINARY_DIR "${CMAKE_CURRENT_LIST_DIR}/config-windows")
  set(ZMQ_HAVE_CURVE OFF)
  set(ZMQ_HAVE_IPC OFF)
  set(HAVE_FORK OFF)
  set(ZMQ_HAVE_BUSY_POLL OFF)
endif()
# TIPC is not ported: its tests are only built for a reference library
# that has it (make test-reference passes -DZMQ_HAVE_TIPC=ON).
option(ZMQ_HAVE_TIPC "The library under test supports tipc://" OFF)
if(ZMQ_HAVE_TIPC)
  add_definitions(-DZMQ_HAVE_TIPC)
endif()
set(ZMQ_HAVE_WS ON)
set(ZMQ_HAVE_WSS ON)
add_definitions(-DZMQ_CUSTOM_PLATFORM_HPP -DZMQ_BUILD_DRAFT_API)

find_package(Threads REQUIRED)
find_library(RT_LIBRARY rt)

# Upstream asks for CMake 2.8.1 compatibility, which CMake 4 refuses.
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)

enable_testing()
add_subdirectory("${UPSTREAM}/tests" upstream)

# The fuzzers and the library check are not built for Windows (upstream
# leaves the fuzzers out there; the check reads ELF dependencies).
if(NOT WIN32)
# A system libzmq has the same soname as the library under test. Fail loudly
# if the dynamic loader would pick anything else than ZMQ_LIBRARY, rather than
# report results for the wrong library.
# The fuzzer tests replay seed corpora read from the relative path
# tests/libzmq-fuzz-corpora/<test>_seed_corpus: run them from the root of the
# repository, where tools/import-libzmq.sh puts the corpora. Without the corpora
# they exit with 77, which ctest reports as skipped.
foreach(fuzzer test_bind_fuzzer test_connect_fuzzer test_bind_null_fuzzer
        test_connect_null_fuzzer test_bind_curve_fuzzer
        test_connect_curve_fuzzer test_z85_decode_fuzzer)
  set_tests_properties(${fuzzer} DIRECTORY "${UPSTREAM}/tests" PROPERTIES
    WORKING_DIRECTORY "${CMAKE_CURRENT_LIST_DIR}/..")
endforeach()

# --- test_bind_ws_fuzzer, test_connect_ws_fuzzer -------------------------------
# Upstream's CMake does not build these two fuzzers (its autotools build does,
# with WebSocket enabled). Built and run like the other fuzzers: they replay
# their seed corpora from the root of the repository.
foreach(fuzzer test_bind_ws_fuzzer test_connect_ws_fuzzer)
  add_executable(${fuzzer} "${UPSTREAM}/tests/${fuzzer}.cpp")
  target_include_directories(${fuzzer} PRIVATE "${ZeroMQ_BINARY_DIR}")
  target_link_libraries(${fuzzer} testutil)
  if(RT_LIBRARY)
    target_link_libraries(${fuzzer} ${RT_LIBRARY})
  endif()
  add_test(NAME ${fuzzer} COMMAND ${fuzzer})
  set_tests_properties(${fuzzer} PROPERTIES TIMEOUT 30 SKIP_RETURN_CODE 77
    WORKING_DIRECTORY "${CMAKE_CURRENT_LIST_DIR}/..")
endforeach()

# ldd cannot read the programs of another architecture.
if(NOT CMAKE_CROSSCOMPILING)
  add_test(NAME library_under_test
    COMMAND "${CMAKE_CURRENT_LIST_DIR}/check-library.sh" $<TARGET_FILE:test_ancillaries> "${ZMQ_LIBRARY}")
endif()
endif()

if(WIN32)
  # Wine finds the DLL next to the executables.
  file(COPY "${ZMQ_LIBRARY}" DESTINATION "${CMAKE_CURRENT_BINARY_DIR}/upstream")
endif()

# --- test_security_curve --------------------------------------------------------
# Upstream's CMake leaves it out on Linux (its autotools build runs it). It
# crafts CURVE handshakes by hand, so it needs libsodium and three libzmq
# source files on the test side.
if(CMAKE_SYSTEM_NAME MATCHES "Linux")
  find_package(PkgConfig)
  if(PkgConfig_FOUND)
    pkg_check_modules(SODIUM IMPORTED_TARGET libsodium)
  endif()
  if(SODIUM_FOUND)
    add_executable(test_security_curve
      "${UPSTREAM}/tests/test_security_curve.cpp"
      "${UPSTREAM}/src/err.cpp" "${UPSTREAM}/src/random.cpp" "${UPSTREAM}/src/clock.cpp")
    target_include_directories(test_security_curve PRIVATE "${ZeroMQ_BINARY_DIR}")
    target_link_libraries(test_security_curve testutil PkgConfig::SODIUM)
    add_test(NAME test_security_curve COMMAND test_security_curve)
    set_tests_properties(test_security_curve PROPERTIES TIMEOUT 60 SKIP_RETURN_CODE 77)
  else()
    message(WARNING "libsodium not found: test_security_curve will not be built")
  endif()
endif()

# test_req_relaxed and test_reconnect_options both bind the fixed endpoint
# tcp://127.0.0.1:5555 (ENDPOINT_0): run in parallel they can fail with
# EADDRINUSE.
set_tests_properties(test_req_relaxed test_reconnect_options
  DIRECTORY "${UPSTREAM}/tests" PROPERTIES RESOURCE_LOCK endpoint_0)
