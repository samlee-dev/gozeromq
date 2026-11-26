#!/usr/bin/env bash
# Runs go test with the given arguments. On failure, the failing tests and
# their messages are also reported as a GitHub annotation, readable without
# access to the logs.
set -o pipefail
log=$(mktemp)
go test "$@" 2>&1 | tee "$log"
status=$?
if [ $status -ne 0 ]; then
	msg=$(grep -E -A12 '^(--- FAIL|FAIL|panic:|WARNING: DATA RACE|fatal error:)' "$log" |
		head -80 | sed -e 's/%/%25/g' -e 's/\r//g' | awk '{printf "%s%%0A", $0}')
	echo "::error title=go test $*::${msg}"
fi
rm -f "$log"
exit $status
