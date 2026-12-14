#!/usr/bin/env bash
# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0

# The UAT parent invokes this once for each completed recorder process.
set -euo pipefail
set -o noclobber
[[ $# == 5 ]] || exit 2
dir="$1"
status="$2"
shift 2
[[ "$status" =~ ^(0|[1-9][0-9]*)$ ]] || exit 2

passed=true
if [[ "$status" != 0 ]]; then
    passed=false
fi
participants=()
for role in survivor storage-0 storage-1; do
    pid="$1"
    shift
    [[ "$pid" =~ ^[1-9][0-9]*$ ]] || exit 2
    # Require the original harness child, including its parent identity.
    state="$(ps -o ppid=,state= -p "$pid" 2>/dev/null || true)"
    read -r parent state <<< "$state"
    alive=false
    if [[ "$parent" == "$PPID" && "$state" =~ ^[RSD]$ ]]; then
        alive=true
    else
        passed=false
        echo "required participant $role (pid $pid) is unavailable" >&2
    fi
    participants+=("{\"role\":\"$role\",\"pid\":$pid,\"alive\":$alive}")
done

IFS=,
printf '{"format":"s3-frontend-exit-result-v1","recorder_exit_code":%s,"participants":[%s],"passed":%s}\n' \
    "$status" "${participants[*]}" "$passed" > "$dir/result.json"
echo "Frontend exit scenario passed=$passed ($dir/result.json)"
[[ "$passed" == true ]]
