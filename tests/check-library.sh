#!/bin/sh
# Usage: check-library.sh <test-program> <libzmq.so>
# Succeeds if <test-program> loads its libzmq from <libzmq.so>.
loaded=$(ldd "$1" | awk '$1 ~ /^libzmq\.so/ { print $3 }')
if [ -n "$loaded" ] && [ "$(realpath "$loaded")" = "$(realpath "$2")" ]; then
    echo "$1 loads $loaded"
    exit 0
fi
echo "$1 loads libzmq from '$loaded' instead of '$2'" >&2
exit 1
