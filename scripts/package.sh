#!/bin/sh
# Builds ticker-relay-bench.tar.gz: static relay, load and relay-go that run on another machine with nothing installed.
# Run from the repository root:  sh scripts/package.sh   (arguments go to cmake)
set -eu
root=$(pwd)
out=$root/build-package
pkg=$out/ticker-relay-bench
rm -rf "$pkg"
mkdir -p "$pkg/licenses"

cmake -S "$root" -B "$out/cmake" -DOPENSSL_USE_STATIC_LIBS=ON -DCMAKE_EXE_LINKER_FLAGS="-static -s" \
    -DCMAKE_CXX_FLAGS="-ffile-prefix-map=$root=." -DCMAKE_C_FLAGS="-ffile-prefix-map=$root=." "$@"
cmake --build "$out/cmake" -j --target relay load
(cd go && CGO_ENABLED=0 go build -trimpath -ldflags='-s -w' -o "$pkg/relay-go" .)
cp "$out/cmake/relay" "$out/cmake/load" scripts/bench.py "$pkg/"
cp scripts/package-README.txt "$pkg/README.txt"

ieum=$(sed -n 's/^FETCHCONTENT_SOURCE_DIR_IEUM:[^=]*=//p' "$out/cmake/CMakeCache.txt")
modules=$(cd go && go env GOMODCACHE)
cp LICENSE "$pkg/licenses/ticker-relay"
cp "${ieum:-$out/cmake/_deps/ieum-src}/LICENSE" "$pkg/licenses/ieum"
cp "$modules"/github.com/gorilla/websocket@*/LICENSE "$pkg/licenses/gorilla-websocket"
cp "$modules"/golang.org/x/sys@*/LICENSE "$pkg/licenses/golang-x-sys"
cp /usr/share/common-licenses/Apache-2.0 "$pkg/licenses/openssl-Apache-2.0"

tar --owner=0 --group=0 -C "$out" -czf "$root/ticker-relay-bench.tar.gz" ticker-relay-bench
echo "made $root/ticker-relay-bench.tar.gz"
