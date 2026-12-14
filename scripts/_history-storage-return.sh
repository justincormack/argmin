#!/usr/bin/env bash
# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
# Sourced by uat-s3-tests. Only the UAT parent signals and reaps its children.
# Variables for the running cluster come from the sourcing harness.
# shellcheck disable=SC2154

storage_barrier() {
    local phase
    if ! read -r -t 150 -u "$reader" phase || [[ "$phase" != "$1" ]]; then
        die "history recorder did not drain at $1"
    fi
}

storage_snapshot() {
    python3 "$ROOT/scripts/_history_storage.py" "$trial_dir" "$1" \
        "$endpoint" "$built_binary" "$control_plane_socket_path" \
        "$frontend_pid" "$history_control_pid" "${storage_node_pids[@]}" "$stop_status"
}

storage_trial() {
    local trial_dir="$1" mode="$2" stop_status=0 recorder_status=0
    local old="${storage_node_pids[2]}" index
    coproc RECORDER { exec "$ROOT/target/debug/history_record" "$trial_dir" \
        --endpoint "$endpoint" --storage-return "$mode"; }
    local client_pid="$RECORDER_PID" reader writer
    exec {reader}<&"${RECORDER[0]}" {writer}>&"${RECORDER[1]}"

    storage_barrier prepared
    storage_snapshot before
    wait_for_process "$old" "${storage_node_logs[2]}" storage-node-2
    kill -TERM "$old"
    wait "$old" || stop_status=$?
    for index in "${!server_pids[@]}"; do
        if [[ "${server_pids[index]}" == "$old" ]]; then
            server_pids[index]=""
        fi
    done
    mv "${storage_node_logs[2]}" "$trial_dir/stopped.log"
    storage_snapshot down
    printf 'prepared\n' >&"$writer"

    storage_barrier outage
    sleep 1
    storage_snapshot outage
    start_storage_node 2
    wait_for_storage_node_socket 2
    storage_snapshot returned
    storage_snapshot quiet_end
    printf 'outage\n' >&"$writer"

    storage_barrier validated
    storage_snapshot after_reads
    printf 'validated\n' >&"$writer"
    storage_barrier written
    storage_snapshot after_writes
    printf 'written\n' >&"$writer"
    exec {writer}>&-
    cat <&"$reader"
    exec {reader}<&-
    wait "$client_pid" || recorder_status=$?
    python3 "$ROOT/scripts/_history_storage.py" "$trial_dir" result "$recorder_status" \
        "$frontend_pid" "$history_control_pid" "${storage_node_pids[@]}"
}

run_storage_return() {
    export S3_HISTORY_SERVER_BUILD
    S3_HISTORY_SERVER_BUILD="$(sha256sum "$built_binary" | cut -d ' ' -f1)"
    local iteration mode
    for ((iteration = 1; iteration <= repeat_count; iteration++)); do
        for mode in quiet traffic; do
            storage_trial "$data_dir/history-$iteration-$mode" "$mode"
        done
    done
}
