# find_package(sodium) of libzmq, which vendor/CMakeLists.txt answers with
# the libsodium of the submodule vendor/libsodium, built by it: the
# Findsodium.cmake of libzmq would ask pkg-config, and find the libsodium
# of the system. SODIUM_INCLUDE_DIRS and SODIUM_LIBRARIES are set by
# vendor/CMakeLists.txt, before the library is built.
include(FindPackageHandleStandardArgs)
find_package_handle_standard_args(sodium DEFAULT_MSG SODIUM_LIBRARIES SODIUM_INCLUDE_DIRS)
