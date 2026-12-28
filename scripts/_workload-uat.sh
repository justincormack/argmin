# Copyright The Argmin Authors.
# SPDX-License-Identifier: Apache-2.0
# Sourced by uat-s3-tests for a single disposable topology experiment.

start_workload() {
    local client="$ROOT/target/debug/s3-workload"
    export ARGMIN_WORKLOAD_ACCESS_KEY="$ARGMIN_ACCESS_KEY_ID"
    export ARGMIN_WORKLOAD_SECRET_KEY="$ARGMIN_SECRET_ACCESS_KEY"
    export ARGMIN_WORKLOAD_CA="$S3_TEST_TLS_CA_CERT_PATH"
    "$client" uat-prepare "$workload_dir/manifest.json"
    workload_event prepared
    "$client" run "$workload_dir/manifest.json" "$ROOT/scripts/fixtures/workload/sustained-read.json" \
        >"$workload_dir/foreground.json" &
    workload_pid=$!
}

finish_workload() {
    local status=0
    wait "$workload_pid" || status=$?
    workload_pid=""
    "$ROOT/target/debug/s3-workload" cleanup "$workload_dir/manifest.json"
    python3 - "$workload_dir" "$smoke" "$status" <<'PY'
import json, pathlib, sys
directory = pathlib.Path(sys.argv[1])
report = json.loads((directory / "foreground.json").read_text())
events = {}
for line in (directory / "events.tsv").read_text().splitlines():
    ts, name = line.split()
    events[name] = int(ts) - report["timeline"]["start_unix_us"]
elapsed = report["elapsed_us"]
drift = report["timeline"]["end_unix_us"] - report["timeline"]["start_unix_us"] - elapsed
overlap = (report["timeline"]["start_uncertainty_us"] <= events["trigger"] <= events["progress"] <= events["verified"]
           and events["progress"] < elapsed and abs(drift) <= 5000)
result = dict(scenario=sys.argv[2], client_exit=int(sys.argv[3]), offsets_us=events,
              overlap=overlap, clock_drift_us=drift)
(directory / "scenario.json").write_text(json.dumps(result) + "\n")
print(result)
if not overlap or result["client_exit"]:
    raise SystemExit("incomplete foreground or unverified overlap, inspect workload directory")
PY
}
