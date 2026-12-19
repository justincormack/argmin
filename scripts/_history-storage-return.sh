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
    if [[ "$smoke" == history-spare-cycles ]]; then
        if [[ "$1" == readmission ]]; then
            python3 -B "$ROOT/scripts/_history_spare.py" "$trial_dir" readmission "$endpoint" "$built_binary" \
                "$stop_status" "$recorder_status" "$frontend_pid" "${control_plane_pids[@]}" "${storage_node_pids[@]}"
        else
            python3 -B "$ROOT/scripts/_history_spare_cycles.py" "$trial_dir" "$1" "$endpoint" "$built_binary" \
                "$stop_status" "$recorder_status" "$frontend_pid" "${control_plane_pids[@]}" "${storage_node_pids[@]}"
        fi
        return
    fi
    if [[ "$flag" != --storage-return ]]; then
        python3 -B "$ROOT/scripts/_history_spare.py" "$trial_dir" "$1" "$endpoint" "$built_binary" \
            "$stop_status" "$recorder_status" "$frontend_pid" "${control_plane_pids[@]}" "${storage_node_pids[@]}"
        return
    fi
    python3 "$ROOT/scripts/_history_storage.py" "$trial_dir" "$1" \
        "$endpoint" "$built_binary" "$control_plane_socket_path" \
        "$frontend_pid" "$history_control_pid" "${storage_node_pids[@]}" "$stop_status"
}

storage_trial() {
    local trial_dir="$1" mode="$2" stop_status=0 recorder_status=0
    local flag="$3" victim=2
    if [[ "$flag" != --storage-return ]]; then
        victim=0
    fi
    local old="${storage_node_pids[victim]}" index
    coproc RECORDER { exec "$ROOT/target/debug/history_record" "$trial_dir" \
        --endpoint "$endpoint" "$flag" "$mode"; }
    local client_pid="$RECORDER_PID" reader writer
    exec {reader}<&"${RECORDER[0]}" {writer}>&"${RECORDER[1]}"

    storage_barrier prepared
    storage_snapshot before
    wait_for_process "$old" "${storage_node_logs[victim]}" "storage-node-$victim"
    kill -TERM "$old"
    wait "$old" || stop_status=$?
    for index in "${!server_pids[@]}"; do
        if [[ "${server_pids[index]}" == "$old" ]]; then
            server_pids[index]=""
        fi
    done
    mv "${storage_node_logs[victim]}" "$trial_dir/stopped.log"
    storage_snapshot down
    printf 'prepared\n' >&"$writer"

    storage_barrier outage
    sleep 1
    storage_snapshot outage
    if [[ "$flag" == --storage-return ]]; then
        start_storage_node "$victim"
        wait_for_storage_node_socket "$victim"
        storage_snapshot returned
    fi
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
    if [[ "$flag" != --storage-return ]]; then
        local result_status=0
        storage_snapshot result || result_status=$?
        if [[ "$flag" == --storage-spare ]]; then
            # The replacement verdict is final before the original disk returns.
            # Observe automatic re-admission as a separate, read-only trial.
            start_storage_node "$victim"
            wait_for_storage_node_socket "$victim"
            storage_snapshot readmission
        fi
        return "$result_status"
    fi
    python3 "$ROOT/scripts/_history_storage.py" "$trial_dir" result "$recorder_status" \
        "$frontend_pid" "$history_control_pid" "${storage_node_pids[@]}"
}

run_storage_trials() {
    export S3_HISTORY_SERVER_BUILD
    S3_HISTORY_SERVER_BUILD="$(sha256sum "$built_binary" | cut -d ' ' -f1)"
    if [[ "$smoke" == history-storage-cycles ]]; then
        run_storage_cycles
        return
    fi
    if [[ "$smoke" == history-spare-cycles ]]; then
        run_spare_cycles
        return
    fi
    if [[ "$replicated_history" == 1 ]]; then
        local scenario="${smoke%-*}"
        storage_trial "$data_dir/trial" "${smoke##*-}" "--storage-${scenario#history-}"
        return
    fi
    local iteration mode
    for ((iteration = 1; iteration <= repeat_count; iteration++)); do
        for mode in quiet traffic; do
            storage_trial "$data_dir/history-$iteration-$mode" "$mode" --storage-return
        done
    done
}

run_storage_cycles() {
    local flag=--storage-return victim=2 stop_status=0 recorder_status=0
    local trial_dir cycle old index
    coproc RECORDER { exec "$ROOT/target/debug/history_record" "$data_dir/history-cycles" \
        --endpoint "$endpoint" --storage-cycles "$repeat_count"; }
    local client_pid="$RECORDER_PID" reader writer
    exec {reader}<&"${RECORDER[0]}" {writer}>&"${RECORDER[1]}"

    for ((cycle = 1; cycle <= repeat_count; cycle++)); do
        trial_dir="$data_dir/cycle-$cycle"
        stop_status=0
        storage_barrier "cycle-$cycle-prepared"
        storage_snapshot before
        old="${storage_node_pids[victim]}"
        wait_for_process "$old" "${storage_node_logs[victim]}" "storage-node-$victim"
        kill -TERM "$old"
        wait "$old" || stop_status=$?
        for index in "${!server_pids[@]}"; do
            if [[ "${server_pids[index]}" == "$old" ]]; then
                server_pids[index]=""
            fi
        done
        mv "${storage_node_logs[victim]}" "$trial_dir/stopped.log"
        storage_snapshot down
        printf 'cycle-%s-prepared\n' "$cycle" >&"$writer"

        storage_barrier "cycle-$cycle-outage"
        sleep 1
        storage_snapshot outage
        start_storage_node "$victim"
        wait_for_storage_node_socket "$victim"
        storage_snapshot returned
        storage_snapshot quiet_end
        printf 'cycle-%s-outage\n' "$cycle" >&"$writer"

        storage_barrier "cycle-$cycle-validated"
        storage_snapshot after_reads
        printf 'cycle-%s-validated\n' "$cycle" >&"$writer"
        storage_barrier "cycle-$cycle-written"
        storage_snapshot after_writes
        printf 'cycle-%s-written\n' "$cycle" >&"$writer"
    done
    exec {writer}>&-
    cat <&"$reader"
    exec {reader}<&-
    wait "$client_pid" || recorder_status=$?
    python3 -B "$ROOT/scripts/_history_cycles.py" "$data_dir" "$repeat_count" "$recorder_status" \
        "$frontend_pid" "$history_control_pid" "${storage_node_pids[@]}"
}

run_spare_cycles() {
    local stop_status=0 recorder_status=0
    local trial_dir cycle victim old index
    coproc RECORDER { exec "$ROOT/target/debug/history_record" "$data_dir/history-spare-cycles" \
        --endpoint "$endpoint" --storage-spare-cycles 2; }
    local client_pid="$RECORDER_PID" reader writer
    exec {reader}<&"${RECORDER[0]}" {writer}>&"${RECORDER[1]}"

    for cycle in 1 2; do
        victim=$((cycle - 1))
        trial_dir="$data_dir/cycle-$cycle"
        stop_status=0
        storage_barrier "cycle-$cycle-prepared"
        storage_snapshot before
        old="${storage_node_pids[victim]}"
        wait_for_process "$old" "${storage_node_logs[victim]}" "storage-node-$victim"
        kill -TERM "$old"
        wait "$old" || stop_status=$?
        for index in "${!server_pids[@]}"; do
            if [[ "${server_pids[index]}" == "$old" ]]; then
                server_pids[index]=""
            fi
        done
        mv "${storage_node_logs[victim]}" "$trial_dir/stopped.log"
        storage_snapshot down
        printf 'cycle-%s-prepared\n' "$cycle" >&"$writer"

        storage_barrier "cycle-$cycle-outage"
        storage_snapshot outage
        storage_snapshot quiet_end
        printf 'cycle-%s-outage\n' "$cycle" >&"$writer"

        storage_barrier "cycle-$cycle-validated"
        storage_snapshot after_reads
        printf 'cycle-%s-validated\n' "$cycle" >&"$writer"
        storage_barrier "cycle-$cycle-written"
        storage_snapshot after_writes
        if ((cycle == 1)); then
            start_storage_node 0
            wait_for_storage_node_socket 0
            storage_snapshot readmission
            storage_snapshot readmitted
        fi
        printf 'cycle-%s-written\n' "$cycle" >&"$writer"
    done
    exec {writer}>&-
    cat <&"$reader"
    exec {reader}<&-
    wait "$client_pid" || recorder_status=$?
    python3 -B "$ROOT/scripts/_history_spare_cycles.py" "$data_dir" result "$recorder_status" \
        "$frontend_pid" "${control_plane_pids[@]}" "${storage_node_pids[@]}"
}
