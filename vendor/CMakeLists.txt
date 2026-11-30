# libzmq of the submodule vendor/libzmq, built for zmq/lib.c to link in:
# the component "libzmq" of app.manifest.toml, whose output is
# lib/libzmq.a and include/zmq.h of the build tree. A static library of
# position-independent code, with no optional dependency, so that the
# module needs nothing of the machine but the C library:
#  - no libsodium, pgm, norm, vmci, GnuTLS/NSS (websockets), libbsd; GSSAPI
#    is an autotools-only feature of libzmq;
#  - no draft API, tests, perf tools, docs, CPack;
#  - CURVE is asked for, but libzmq 4.3.5 has it with libsodium only: 4.3.4
#    and older build it with their bundled tweetnacl when libsodium is off,
#    4.3.5 removed tweetnacl. zmq.has('curve') tells.
# Out of the source: nothing is written into the submodule.
cmake_minimum_required(VERSION 3.15)
project(zmq_vendor C CXX)

# The flags of the environment (CFLAGS, CXXFLAGS: -Werror, sanitizers) are
# for the module, not for the code of libzmq: the build type gives the
# optimization, -O3 of Release.
set(CMAKE_C_FLAGS "")
set(CMAKE_CXX_FLAGS "")
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
# Hidden, as the autotools build of libzmq has it (-fvisibility=hidden) and
# the CMake one does not: position-independent code of default visibility
# may be interposed, so the compiler neither inlines nor binds directly a
# call to such a function. lib.map hides the rest of the module anyway.
set(CMAKE_C_VISIBILITY_PRESET hidden)
set(CMAKE_CXX_VISIBILITY_PRESET hidden)
set(CMAKE_VISIBILITY_INLINES_HIDDEN ON)
# The module is linked with --gc-sections: what it does not reach of
# libzmq is left out.
if(NOT APPLE)
  add_compile_options(-ffunction-sections -fdata-sections)
endif()

# With GCC, libzmq is optimized across its sources (LTO), as the libzmq of
# Debian and Ubuntu is (-flto=auto of their build flags): without it the
# send/recv path costs some 20% more. The LTO is done here, by an
# incremental link of the whole of libzmq into one object, not at the link
# of the module, which then takes a plain object whatever its compiler and
# linker. Other compilers build libzmq as it is.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND NOT APPLE)
  set(ZMQ_VENDOR_LTO ON)
  add_compile_options(-flto=auto -ffat-lto-objects)
else()
  set(ZMQ_VENDOR_LTO OFF)
endif()

macro(zmq_off)
  foreach(name ${ARGN})
    set(${name} OFF CACHE BOOL "" FORCE)
  endforeach()
endmacro()
zmq_off(BUILD_SHARED BUILD_TESTS WITH_PERF_TOOL WITH_DOC WITH_DOCS ENABLE_CPACK
  ENABLE_DRAFTS ENABLE_WS ENABLE_RADIX_TREE WITH_TLS WITH_NSS WITH_LIBBSD
  WITH_LIBSODIUM WITH_OPENPGM WITH_NORM WITH_VMCI ENABLE_CLANG
  ENABLE_PRECOMPILED LIBZMQ_WERROR ENABLE_ASAN ENABLE_TSAN ENABLE_UBSAN)
set(BUILD_STATIC ON CACHE BOOL "" FORCE)
set(ENABLE_CURVE ON CACHE BOOL "" FORCE)

# libzmq asks for CMake 2.8.12 (3.0.2 on macOS), which CMake 4 refuses
# below 3.5; its project works with the policies of 3.5.
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)
add_subdirectory(libzmq EXCLUDE_FROM_ALL)

# lib/libzmq.a: the library of libzmq-static, or, with LTO, one object of
# all of it, optimized as a whole.
set(zmq_archive "${CMAKE_BINARY_DIR}/lib/libzmq.a")
if(ZMQ_VENDOR_LTO)
  set(zmq_object "${CMAKE_BINARY_DIR}/lib/zmq-lto.o")
  add_custom_command(
    OUTPUT "${zmq_archive}"
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${CMAKE_BINARY_DIR}/lib"
    COMMAND "${CMAKE_CXX_COMPILER}" -r -nostdlib -fPIC -O3 -flto=auto
            -flinker-output=nolto-rel -o "${zmq_object}"
            -Wl,--whole-archive "$<TARGET_FILE:libzmq-static>" -Wl,--no-whole-archive
    COMMAND "${CMAKE_COMMAND}" -E rm -f "${zmq_archive}"
    COMMAND "${CMAKE_AR}" qc "${zmq_archive}" "${zmq_object}"
    COMMAND "${CMAKE_RANLIB}" "${zmq_archive}"
    DEPENDS libzmq-static
    VERBATIM)
else()
  add_custom_command(
    OUTPUT "${zmq_archive}"
    COMMAND "${CMAKE_COMMAND}" -E copy "$<TARGET_FILE:libzmq-static>" "${zmq_archive}"
    DEPENDS libzmq-static
    VERBATIM)
endif()
add_custom_target(zmq ALL DEPENDS "${zmq_archive}")

# zmq.h beside the library, for output of the component: the build tree is
# where tt takes the files from.
configure_file(libzmq/include/zmq.h include/zmq.h COPYONLY)
