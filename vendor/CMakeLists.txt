# libzmq of the submodule vendor/libzmq, with CURVE by the libsodium of the
# submodule vendor/libsodium, built for zmq/lib.c to link in: the component
# "libzmq" of app.manifest.toml, whose output is lib/libzmq.a,
# lib/libsodium.a and include/zmq.h of the build tree. Static libraries of
# position-independent code, with no other dependency, so that the module
# needs nothing of the machine but the C library:
#  - libsodium by its generated configure, --with-pic --disable-pie (code
#    for a shared object, not an executable), --enable-minimal (all libzmq
#    uses), portable: no --enable-opt (-march=native);
#  - libzmq with libsodium (4.3.5 has CURVE with libsodium only: it removed
#    the bundled tweetnacl); no pgm, norm, vmci, GnuTLS/NSS (websockets),
#    libbsd; GSSAPI is an autotools-only feature of libzmq;
#  - no draft API, tests, perf tools, docs, CPack.
# Out of the source: nothing is written into the submodules.
cmake_minimum_required(VERSION 3.15)
project(zmq_vendor C CXX)

# For the machine CMake runs on alone, as tt builds a cmake component: the
# configure of libsodium builds for the host of its compiler, while CMake
# would build libzmq for the target of a toolchain file, a --target of the
# compiler or each of the architectures of a universal macOS build, and
# the slices would not match. A cross or universal build of the two is
# refused here rather than made half for the host.
set(zmq_vendor_cross "")
if(CMAKE_CROSSCOMPILING)
  set(zmq_vendor_cross "a cross build (CMAKE_CROSSCOMPILING, for ${CMAKE_SYSTEM_NAME} ${CMAKE_SYSTEM_PROCESSOR})")
elseif(CMAKE_C_COMPILER_TARGET OR CMAKE_CXX_COMPILER_TARGET)
  set(zmq_vendor_cross "a build for the compiler target ${CMAKE_C_COMPILER_TARGET}${CMAKE_CXX_COMPILER_TARGET}")
elseif(CMAKE_OSX_ARCHITECTURES)
  list(LENGTH CMAKE_OSX_ARCHITECTURES zmq_vendor_archs)
  if(zmq_vendor_archs GREATER 1)
    set(zmq_vendor_cross "a universal build (CMAKE_OSX_ARCHITECTURES ${CMAKE_OSX_ARCHITECTURES})")
  elseif(NOT CMAKE_OSX_ARCHITECTURES STREQUAL CMAKE_HOST_SYSTEM_PROCESSOR)
    set(zmq_vendor_cross "a build for ${CMAKE_OSX_ARCHITECTURES} on ${CMAKE_HOST_SYSTEM_PROCESSOR} (CMAKE_OSX_ARCHITECTURES)")
  endif()
endif()
if(zmq_vendor_cross)
  message(FATAL_ERROR "vendor/CMakeLists.txt builds libzmq and libsodium for "
    "the machine it runs on alone, not ${zmq_vendor_cross}: the configure of "
    "libsodium would build it for the host. Build on the target machine, or "
    "use the product system with a libzmq built for the target.")
endif()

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
# For the static library of libzmq too: its cmake_minimum_required(2.8.12)
# leaves CMP0063 (CMake 3.3) unset, and the OLD behaviour of it ignores the
# visibility presets for static and object libraries. CMake 4 sets the
# policies of 3.5 for libzmq (CMAKE_POLICY_VERSION_MINIMUM below); CMake 3
# does not, and without this compiled libzmq with default visibility.
set(CMAKE_POLICY_DEFAULT_CMP0063 NEW)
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

# libsodium, out of the source, into sodium-<id>/ of the build tree. Its
# configure takes the flags given here alone, not those of the
# environment, and the compiler of CMake, through the launcher CMake has
# (ccache in CI). The sources of the checkout are newer than configure for
# make (git gives them the time of the checkout): AM_MAINTAINER_MODE of
# libsodium keeps the autotools from being run again.
#
# ExternalProject runs configure once and keeps its stamps whatever the
# sources become, and tt keeps the build tree: the tree of a build is named
# after the sources, <id> the commit of the checkout of vendor/libsodium
# (with -dirty for local changes), or, with no git there (the source rock),
# a hash of its configure, which names the version. Another libsodium is
# built in a tree of its own, from configure on. The trees are in
# tarantool-zmq-sodium/ of the build tree, which this file makes and marks
# as its own: the trees of other ids are removed from there, and nothing
# else is (a directory of that name not marked so is an error). make runs at every build (BUILD_ALWAYS), with the dependency
# tracking of libsodium, so a change of a source of the same checkout is
# built too; up to date it changes nothing, its install (install -C) leaves
# the headers, which libzmq compiles with, as they are, and the library is
# copied out only when it changed.
include(ExternalProject)
set(sodium_src "${CMAKE_CURRENT_SOURCE_DIR}/libsodium")
set(sodium_id "")
find_package(Git QUIET)
if(GIT_FOUND AND EXISTS "${sodium_src}/.git")
  execute_process(
    COMMAND "${GIT_EXECUTABLE}" -C "${sodium_src}" describe --always --dirty --abbrev=12 --match=NONE
    OUTPUT_VARIABLE sodium_id OUTPUT_STRIP_TRAILING_WHITESPACE
    RESULT_VARIABLE sodium_git ERROR_QUIET)
  if(NOT sodium_git EQUAL 0)
    set(sodium_id "")
  else()
    # cmake --build configures again when the checkout moves: its HEAD,
    # and its index, which a checkout rewrites.
    execute_process(
      COMMAND "${GIT_EXECUTABLE}" -C "${sodium_src}" rev-parse --absolute-git-dir
      OUTPUT_VARIABLE sodium_gitdir OUTPUT_STRIP_TRAILING_WHITESPACE ERROR_QUIET)
    foreach(file HEAD index)
      if(EXISTS "${sodium_gitdir}/${file}")
        set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${sodium_gitdir}/${file}")
      endif()
    endforeach()
  endif()
endif()
if(sodium_id STREQUAL "")
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${sodium_src}/configure")
  file(SHA256 "${sodium_src}/configure" sodium_id)
  string(SUBSTRING "${sodium_id}" 0 12 sodium_id)
  set(sodium_id "src-${sodium_id}")
endif()
message(STATUS "libsodium of vendor/libsodium: ${sodium_id}")
set(sodium_trees "${CMAKE_BINARY_DIR}/tarantool-zmq-sodium")
set(sodium_mark "${sodium_trees}/.tarantool-zmq-sodium")
if(EXISTS "${sodium_trees}" AND NOT EXISTS "${sodium_mark}")
  message(FATAL_ERROR "${sodium_trees} is there and is not of vendor/CMakeLists.txt "
    "(no ${sodium_mark}): move it, or build in another directory")
endif()
file(MAKE_DIRECTORY "${sodium_trees}")
file(WRITE "${sodium_mark}" "The libsodium trees of vendor/CMakeLists.txt of tarantool-zmq.\n")
set(sodium_prefix "${sodium_trees}/${sodium_id}")
# The trees of other ids, named as this file names them, alone: at least
# 12 hex digits (describe --abbrev=12, or src- and 12 of a SHA-256), and
# -dirty. CMake regexes have no {n} counts: the 12 are spelled out.
string(REPEAT "[0-9a-f]" 12 sodium_hex12)
file(GLOB sodium_old LIST_DIRECTORIES true RELATIVE "${sodium_trees}" "${sodium_trees}/*")
foreach(name ${sodium_old})
  if(NOT name STREQUAL sodium_id
     AND name MATCHES "^(src-)?${sodium_hex12}[0-9a-f]*(-dirty)?$"
     AND IS_DIRECTORY "${sodium_trees}/${name}")
    file(REMOVE_RECURSE "${sodium_trees}/${name}")
  endif()
endforeach()
set(sodium_build "${sodium_prefix}/build")
set(sodium_install "${sodium_prefix}/install")
set(sodium_lib "${sodium_build}/src/libsodium/.libs/libsodium.a")
set(sodium_cc "${CMAKE_C_COMPILER}")
if(CMAKE_C_COMPILER_LAUNCHER)
  string(REPLACE ";" " " sodium_cc "${CMAKE_C_COMPILER_LAUNCHER};${CMAKE_C_COMPILER}")
endif()
set(sodium_cflags "-O2")
if(NOT APPLE)
  string(APPEND sodium_cflags " -ffunction-sections -fdata-sections")
endif()
# On macOS the SDK and the deployment target of libzmq (CMake's); the
# architecture is that of the machine (refused otherwise, above).
if(APPLE AND CMAKE_OSX_SYSROOT)
  string(APPEND sodium_cflags " -isysroot ${CMAKE_OSX_SYSROOT}")
endif()
if(CMAKE_OSX_DEPLOYMENT_TARGET)
  string(APPEND sodium_cflags " -mmacosx-version-min=${CMAKE_OSX_DEPLOYMENT_TARGET}")
endif()
# The build is make's, $(MAKE) of the jobs of the build of tt under a
# Makefile generator; the install, of the headers (those of the sources
# and version.h, which configure writes) into one tree, make install.
find_program(ZMQ_VENDOR_MAKE NAMES gmake make)
if(NOT ZMQ_VENDOR_MAKE)
  message(FATAL_ERROR "no make, which builds libsodium")
endif()
ExternalProject_Add(sodium
  PREFIX "${sodium_prefix}"
  SOURCE_DIR "${sodium_src}"
  BINARY_DIR "${sodium_build}"
  CONFIGURE_COMMAND "<SOURCE_DIR>/configure" "--prefix=${sodium_install}"
    "--libdir=${sodium_install}/lib" --disable-shared --enable-static
    --with-pic --enable-minimal --disable-pie --disable-maintainer-mode
    "CC=${sodium_cc}" "CFLAGS=${sodium_cflags}" "CPPFLAGS=" "LDFLAGS=" "LIBS="
  BUILD_ALWAYS ON
  INSTALL_COMMAND "${ZMQ_VENDOR_MAKE}" install "INSTALL=install -C"
  BUILD_BYPRODUCTS "${sodium_lib}")
# For find_package(sodium) of libzmq (vendor/cmake/Findsodium.cmake).
set(SODIUM_INCLUDE_DIRS "${sodium_install}/include" CACHE PATH "" FORCE)
set(SODIUM_LIBRARIES "${sodium_lib}" CACHE FILEPATH "" FORCE)
list(INSERT CMAKE_MODULE_PATH 0 "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

macro(zmq_off)
  foreach(name ${ARGN})
    set(${name} OFF CACHE BOOL "" FORCE)
  endforeach()
endmacro()
zmq_off(BUILD_SHARED BUILD_TESTS WITH_PERF_TOOL WITH_DOC WITH_DOCS ENABLE_CPACK
  ENABLE_DRAFTS ENABLE_WS ENABLE_RADIX_TREE WITH_TLS WITH_NSS WITH_LIBBSD
  WITH_OPENPGM WITH_NORM WITH_VMCI ENABLE_CLANG
  ENABLE_PRECOMPILED LIBZMQ_WERROR ENABLE_ASAN ENABLE_TSAN ENABLE_UBSAN)
foreach(name BUILD_STATIC ENABLE_CURVE WITH_LIBSODIUM WITH_LIBSODIUM_STATIC)
  set(${name} ON CACHE BOOL "" FORCE)
endforeach()

# libzmq asks for CMake 2.8.12 (3.0.2 on macOS), which CMake 4 refuses
# below 3.5; its project works with the policies of 3.5.
set(CMAKE_POLICY_VERSION_MINIMUM 3.5)
add_subdirectory(libzmq EXCLUDE_FROM_ALL)
# The headers of libsodium are there once it is installed: the sources of
# libzmq compile after it. Off MinGW and Xcode libzmq-static is made of the
# objects of the object library "objects", which compile on their own.
foreach(target objects libzmq-static)
  if(TARGET ${target})
    add_dependencies(${target} sodium)
  endif()
endforeach()

# lib/libzmq.a: the library of libzmq-static, or, with LTO, one object of
# all of it, optimized as a whole. The commands are those of CMake 3.15, the
# minimum (-E remove, not -E rm of 3.17). One partition: the balanced
# partitioning of GCC 11 (Ubuntu 22.04) fails the incremental link of the
# hidden symbols of libzmq with an internal compiler error
# (add_symbol_to_partition_1); libzmq is small enough for one.
set(zmq_archive "${CMAKE_BINARY_DIR}/lib/libzmq.a")
if(ZMQ_VENDOR_LTO)
  set(zmq_object "${CMAKE_BINARY_DIR}/lib/zmq-lto.o")
  add_custom_command(
    OUTPUT "${zmq_archive}"
    COMMAND "${CMAKE_COMMAND}" -E make_directory "${CMAKE_BINARY_DIR}/lib"
    COMMAND "${CMAKE_CXX_COMPILER}" -r -nostdlib -fPIC -O3 -flto=auto
            -flto-partition=one -flinker-output=nolto-rel -o "${zmq_object}"
            -Wl,--whole-archive "$<TARGET_FILE:libzmq-static>" -Wl,--no-whole-archive
    COMMAND "${CMAKE_COMMAND}" -E remove -f "${zmq_archive}"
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
# lib/libsodium.a, beside it, for the module to link after libzmq.
set(sodium_archive "${CMAKE_BINARY_DIR}/lib/libsodium.a")
add_custom_command(
  OUTPUT "${sodium_archive}"
  COMMAND "${CMAKE_COMMAND}" -E copy_if_different "${sodium_lib}" "${sodium_archive}"
  DEPENDS sodium "${sodium_lib}"
  VERBATIM)
add_custom_target(zmq ALL DEPENDS "${zmq_archive}" "${sodium_archive}")

# zmq.h beside the library, for output of the component: the build tree is
# where tt takes the files from.
configure_file(libzmq/include/zmq.h include/zmq.h COPYONLY)
