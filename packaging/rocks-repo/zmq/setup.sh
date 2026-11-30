#!/usr/bin/env bash
# What a build of zmq needs besides tt and Tarantool: CMake, a C and a C++
# compiler and make, which build the libzmq and the libsodium of its
# submodules vendor/libzmq and vendor/libsodium (libsodium by its generated
# configure: no autotools).
# Run by bash in the root of rocks-repo before the package is checked out,
# ARCH naming the target.
#
# Linux builds run in Ubuntu 22.04 (targets.json), whose glibc, 2.35, is
# then the newest the module may need: the image has none of the tools,
# nor what the build job needs of a container - git, for the checkout with
# the submodules and the tags, Python 3.11 or newer as python3, jq and
# unzip. The macOS runner has CMake and Xcode's compilers.
set -euo pipefail

case $(uname -s) in
Linux)
	if [ "$(id -u)" = 0 ]; then
		sudo=
	else
		sudo=sudo
	fi
	export DEBIAN_FRONTEND=noninteractive
	$sudo apt-get update
	$sudo apt-get install -y --no-install-recommends \
		ca-certificates git jq unzip python3.11 \
		build-essential pkg-config cmake binutils
	# The python3 of Ubuntu 22.04 is 3.10, which has no tomllib.
	if ! python3 -c 'import tomllib' 2>/dev/null; then
		$sudo ln -sf "$(command -v python3.11)" /usr/local/bin/python3
	fi
	python3 --version
	# The checkout belongs to the user of the runner, not to root of the
	# container: git, which tt runs for the version, refuses it otherwise.
	git config --global --add safe.directory '*'
	;;
Darwin)
	command -v cmake > /dev/null || brew install cmake
	;;
esac
cmake --version | head -n 1
c++ --version | head -n 1
echo "set up the build of zmq for $ARCH"
