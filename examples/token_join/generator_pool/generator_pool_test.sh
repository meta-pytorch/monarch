#!/bin/bash
# Copyright (c) Meta Platforms, Inc. and affiliates.
# All rights reserved.
#
# This source code is licensed under the BSD-style license found in the
# LICENSE file in the root directory of this source tree.

# Run the generator pool once. With no injection, every prompt of the driver's
# batch must come back once, spread evenly over all three generators, and the
# driver must pass. With `stall`, worker 1 stalls instead of connecting: the
# driver must wait out its deadline, complete the batch on generators 0 and 2,
# spread evenly, name exactly generator 1 as missing and still running, and
# pass. With `interrupt`, worker 1 stalls as well, and once it has logged its
# stall the harness sends the driver alone SIGTERM while it waits for that
# pairing: the driver must stop its workers and exit 130. Every way, the driver
# must stop and reap every worker it started before it exits.
set -euo pipefail

binary="${1:?Usage: generator_pool_test.sh <binary> [stall|interrupt]}"
injection="${2:-}"
case "$injection" in
  '' | stall | interrupt) ;;
  *)
    echo "FAIL: unknown injection '$injection'; use stall or interrupt" >&2
    exit 2
    ;;
esac

# Workers started, and the index of the one that stalls.
workers=3
stall_index=1
# Prompts in the driver's batch, `PROMPTS_PER_WORKER` in the program for each
# worker started.
batch=$((4 * workers))
# Seconds the driver waits for every pairing once every worker has started. A
# stalled worker makes it wait the whole deadline, which `interrupt` cuts
# short.
case "$injection" in
  '') deadline=60 ;;
  stall) deadline=30 ;;
  interrupt) deadline=200 ;;
esac
# Seconds the driver may run, including starting and stopping its workers.
driver_limit=240
# Tenth-second polls `interrupt` waits for the stalled worker's stall.
start_polls=1200
# Half-second polls the platform's detached usage logging gets to exit before
# it is killed.
settle_polls=60
# Tenth-second polls that a killed process gets to vanish.
reap_polls=100

# The driver's workers inherit its environment, so this marker finds every
# process of this run. The harness itself doesn't carry it.
run_marker="GENERATOR_POOL_TEST_RUN_ID=$(</proc/sys/kernel/random/uuid)"

test_dir=''
own_pgid=''
driver_pid=''
driver_start=''
pending_status=''

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

# Print the pid of every live process whose environment carries the marker.
# A zombie's environment reads as empty, so an exited process never matches.
run_pids() {
  local file pid
  printf '%s\0' /proc/[0-9]*/environ |
    xargs -0 grep -lzxF -- "$run_marker" 2>/dev/null |
    while IFS= read -r file; do
      pid=${file#/proc/}
      echo "${pid%/environ}"
    done || true
}

# Print a process's state, start time and process group from its stat line. A
# reused pid has a different start time.
process_stat() {
  local stat fields
  { read -r stat <"/proc/$1/stat"; } 2>/dev/null || return 1
  # The fields after the command name start at field 3, the state. The group
  # is field 5 and the start time field 22.
  read -r -a fields <<<"${stat##*) }"
  echo "${fields[0]} ${fields[19]} ${fields[2]}"
}

# Print the pid of each process whose parent is this pid. The parent is field
# 4 of a stat line, the second after the command name.
children_of() {
  local stat_file stat fields pid
  for stat_file in /proc/[0-9]*/stat; do
    { read -r stat <"$stat_file"; } 2>/dev/null || continue
    read -r -a fields <<<"${stat##*) }"
    if [[ "${fields[1]}" == "$1" ]]; then
      pid=${stat_file#/proc/}
      echo "${pid%/stat}"
    fi
  done
}

# Succeed once the process with this pid and start time no longer runs: it has
# exited, reaped or not, or its pid now names another process. A stopped
# process still runs.
process_gone() {
  local stat state start
  stat=$(process_stat "$1") || return 0
  read -r state start _ <<<"$stat"
  [[ "$state" == Z || "$start" != "$2" ]]
}

# Signal the process with this pid and start time, once, if it still runs: its
# process group, unless that is the harness's own, and otherwise the process
# alone.
signal_process() {
  local stat state start pgid
  stat=$(process_stat "$2") || return 0
  read -r state start pgid <<<"$stat"
  if [[ "$state" == Z || "$start" != "$3" ]]; then
    return 0
  fi
  if [[ "$pgid" -gt 1 && "$pgid" != "$own_pgid" ]]; then
    kill "-$1" -- "-$pgid" 2>/dev/null || true
  else
    kill "-$1" "$2" 2>/dev/null || true
  fi
}

# Give this run's processes up to a number of half-second polls to exit, then
# kill each survivor, checking first that its pid still carries the marker.
# Print the survivors' pids. Fail if any process of this run still runs after
# that.
stop_run_processes() {
  local pids pid stat start poll killed=''
  for ((poll = 0; poll < $1; poll++)); do
    pids=$(run_pids)
    if [[ -z "$pids" ]]; then
      return 0
    fi
    sleep 0.5
  done
  for pid in $(run_pids); do
    stat=$(process_stat "$pid") || continue
    read -r _ start _ <<<"$stat"
    grep -qzxF -- "$run_marker" "/proc/$pid/environ" 2>/dev/null || continue
    # Say what each survivor is, for the failure report.
    echo "survivor $pid: $(ps -o ppid=,pgid=,sid=,args= -p "$pid" 2>/dev/null || true)" >&2
    signal_process KILL "$pid" "$start"
    killed+=" $pid"
  done
  for ((poll = 0; poll < reap_polls; poll++)); do
    pids=$(run_pids)
    if [[ -z "$pids" ]]; then
      break
    fi
    sleep 0.1
  done
  echo "${killed# }"
  if [[ -n "$pids" ]]; then
    echo "still running after SIGKILL: ${pids//$'\n'/ }" >&2
    return 1
  fi
}

# Kill the driver's `timeout` process group if it still runs, then reap
# `timeout` once it has exited. The workers are in that group too.
stop_driver() {
  local poll
  if [[ -z "$driver_pid" ]]; then
    return 0
  fi
  if [[ -n "$driver_start" ]]; then
    signal_process KILL "$driver_pid" "$driver_start"
    for ((poll = 0; poll < reap_polls; poll++)); do
      if process_gone "$driver_pid" "$driver_start"; then
        break
      fi
      sleep 0.1
    done
    if ! process_gone "$driver_pid" "$driver_start"; then
      echo "the driver's timeout process $driver_pid still runs after SIGKILL" >&2
      return 1
    fi
  fi
  wait "$driver_pid" 2>/dev/null || true
  driver_pid=''
}

cleanup() {
  local status="$1"
  local survivors clean=true index log
  # A second signal must not cut cleanup short and leave workers running.
  trap '' HUP INT QUIT PIPE TERM
  set +e
  stop_driver || clean=false
  survivors=$(stop_run_processes 0) || clean=false
  if [[ -n "$survivors" ]]; then
    echo "killed processes left by this run: $survivors" >&2
  fi
  # A failed cleanup fails a run that would otherwise pass. Any other status,
  # including a signal's, is kept.
  if [[ "$clean" == false && "$status" -eq 0 ]]; then
    echo "FAIL: this run's processes could not all be stopped" >&2
    status=1
  fi
  if [[ -n "$test_dir" ]]; then
    if [[ "$status" -ne 0 ]]; then
      for log in "$test_dir"/driver.log "$test_dir"/worker-*.log; do
        if [[ -f "$log" ]]; then
          echo "--- ${log##*/} ---" >&2
          cat "$log" >&2
        fi
      done
    fi
    # Remove only this run's known files, not a directory tree.
    rm -f -- "$test_dir/driver.log"
    for ((index = 0; index < workers; index++)); do
      rm -f -- "$test_dir/worker-$index.log"
    done
    rmdir -- "$test_dir"
  fi
  exit "$status"
}

# Each signal exits with 128+N, and EXIT alone performs cleanup.
exit_on_signals() {
  trap 'exit 129' HUP
  trap 'exit 130' INT
  trap 'exit 131' QUIT
  trap 'exit 141' PIPE
  trap 'exit 143' TERM
}

# While the driver starts, a signal only records its exit status, so cleanup
# always knows the driver's pid.
defer_signals() {
  trap 'pending_status=129' HUP
  trap 'pending_status=130' INT
  trap 'pending_status=131' QUIT
  trap 'pending_status=141' PIPE
  trap 'pending_status=143' TERM
}

# Install the traps before allocating the temporary directory or starting the
# driver.
trap 'cleanup "$?"' EXIT
exit_on_signals

read -r _ _ own_pgid <<<"$(process_stat $$)"
test_dir=$(mktemp -d /tmp/monarch-generator-pool-test.XXXXXX)
driver_log="$test_dir/driver.log"

driver_args=(driver --workers "$workers" --deadline "$deadline" --log-dir "$test_dir")
if [[ -n "$injection" ]]; then
  driver_args+=(--stall "$stall_index")
fi

# `timeout` puts itself and the driver in a new process group and signals that
# group at the limit, with KILL if TERM doesn't end it. Output goes to a file,
# so nothing left behind holds the test runner's pipes.
defer_signals
env "$run_marker" \
  timeout --kill-after=10s "${driver_limit}s" "$binary" "${driver_args[@]}" \
  </dev/null >"$driver_log" 2>&1 &
driver_pid=$!
if driver_stat=$(process_stat "$driver_pid"); then
  read -r _ driver_start _ <<<"$driver_stat"
fi
exit_on_signals
if [[ -n "$pending_status" ]]; then
  exit "$pending_status"
fi
launched_at=$SECONDS

# Once the driver has started every worker and the stalled worker has logged
# its stall, the driver is waiting for that worker's pairing. Then send SIGTERM
# to the driver alone, `timeout`'s child, so the workers stop only if the
# driver stops them.
if [[ "$injection" == interrupt ]]; then
  stall_log="$test_dir/worker-$stall_index.log"
  stall_line="^worker $stall_index: stalling before connecting$"
  last_start="^driver: started worker $((workers - 1)) "
  waiting() {
    grep -Eq -- "$last_start" "$driver_log" &&
      grep -Eq -- "$stall_line" "$stall_log" 2>/dev/null
  }
  for ((poll = 0; poll < start_polls; poll++)); do
    if waiting; then
      break
    fi
    if process_gone "$driver_pid" "$driver_start"; then
      fail "the driver exited before it was waiting for worker $stall_index"
    fi
    sleep 0.1
  done
  waiting ||
    fail "the driver was not waiting for worker $stall_index within $((start_polls / 10))s"
  read -r child_pid _ <<<"$(children_of "$driver_pid")"
  [[ -n "$child_pid" ]] || fail "found no driver under timeout"
  kill -TERM "$child_pid"
fi

driver_status=0
wait "$driver_pid" || driver_status=$?
driver_pid=''

# `timeout` exits 124 at the limit, or 137 if it then needed KILL. Another
# SIGKILL also gives 137, so that counts only once the limit has passed.
timed_out=false
if [[ "$driver_status" -eq 124 ]] ||
  [[ "$driver_status" -eq 137 && $((SECONDS - launched_at)) -ge "$driver_limit" ]]; then
  timed_out=true
fi

# Once the driver has exited, nothing it started, nor anything they started,
# may still run: every such process carries this run's marker. The one
# exception is the platform's detached usage logging, which a binary's
# launcher starts and the driver doesn't own.
leftover=''
for pid in $(run_pids); do
  cmdline=$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null || true)
  if [[ "$cmdline" == *scribe_cat* && "$cmdline" == *cli_tool_usage* ]]; then
    continue
  fi
  leftover+=" $pid"
  echo "left running: $pid: $(ps -o ppid=,pgid=,sid=,args= -p "$pid" 2>/dev/null || true)" >&2
done
# Give the usage logging time to finish, then kill whatever of this run is
# left.
settle=$settle_polls
if [[ "$timed_out" == true ]]; then
  settle=0
fi
if ! survivors=$(stop_run_processes "$settle"); then
  fail "processes of this run are still running after SIGKILL"
fi
if [[ "$timed_out" == true ]]; then
  fail "the driver did not finish within ${driver_limit}s${survivors:+; killed what it left: $survivors}"
fi
if [[ -n "$leftover" ]]; then
  fail "processes outlived the driver:$leftover"
fi
if [[ -n "$survivors" ]]; then
  echo "killed the platform's usage logging left by this run: $survivors" >&2
fi

expect_line() {
  grep -Eq -- "$2" "$1" || fail "missing '$2' in ${1##*/}"
}

# Check the driver's rollout lines: every prompt of the batch answered once,
# only by the generators named, each of which answered, with counts that
# differ by at most one. The driver deals round-robin, so a batch sent mostly
# to one generator fails.
expect_batch() {
  local answers prompts generator count least='' most=''
  answers=$(sed -nE 's/^driver: prompt ([0-9]+) answered by generator ([0-9]+)$/\1 \2/p' "$driver_log")
  prompts=$(cut -d' ' -f1 <<<"$answers" | sort -n | paste -sd' ' -)
  [[ "$prompts" == "$(seq -s ' ' 0 $((batch - 1)))" ]] ||
    fail "the rollouts don't answer prompts 0 to $((batch - 1)) once each: '$prompts'"
  while read -r generator; do
    [[ " $* " == *" $generator "* ]] || fail "generator $generator answered; expected only $*"
  done < <(cut -d' ' -f2 <<<"$answers" | sort -u)
  for generator in "$@"; do
    count=$(awk -v g="$generator" '$2 == g' <<<"$answers" | wc -l)
    [[ "$count" -gt 0 ]] || fail "generator $generator answered no prompt"
    if [[ -z "$least" || "$count" -lt "$least" ]]; then least=$count; fi
    if [[ -z "$most" || "$count" -gt "$most" ]]; then most=$count; fi
  done
  [[ $((most - least)) -le 1 ]] ||
    fail "the generators answered between $least and $most prompts each, not evenly"
}

expect_line "$driver_log" "^driver: stopped and reaped $workers workers$"

case "$injection" in
  '')
    [[ "$driver_status" -eq 0 ]] || fail "driver exited with $driver_status, expected 0"
    # Every offer is posted before the first worker starts.
    offers_at=$(grep -nE -m1 '^driver: [0-9]+ offers posted at ' "$driver_log" | cut -d: -f1) ||
      fail "missing the offers line in driver.log"
    first_start_at=$(grep -n -m1 '^driver: started worker ' "$driver_log" | cut -d: -f1) ||
      fail "missing a worker start in driver.log"
    [[ "$offers_at" -lt "$first_start_at" ]] || fail "a worker started before every offer was posted"
    for ((index = 0; index < workers; index++)); do
      expect_line "$test_dir/worker-$index.log" "^worker $index: connected to driver "
    done
    expect_line "$driver_log" '^driver: reached generators \[0, 1, 2\]$'
    expect_batch 0 1 2
    expect_line "$driver_log" "^driver: all $batch prompts answered$"
    expect_line "$driver_log" '^driver: result: PASS$'
    echo 'PASS: every generator dialed in, and the batch came back spread over all of them'
    ;;
  stall)
    [[ "$driver_status" -eq 0 ]] || fail "driver exited with $driver_status, expected 0"
    expect_line "$test_dir/worker-$stall_index.log" "^worker $stall_index: stalling before connecting$"
    expect_line "$driver_log" '^driver: deadline reached with 2 of 3 offers taken$'
    expect_line "$driver_log" '^driver: reached generators \[0, 2\]$'
    expect_line "$driver_log" "^driver: missing generator $stall_index \(still running when the wait ended\)$"
    expect_batch 0 2
    expect_line "$driver_log" "^driver: all $batch prompts answered$"
    expect_line "$driver_log" '^driver: result: PASS$'
    echo 'PASS: the batch completed on the generators that joined, and the driver named the stalled one'
    ;;
  interrupt)
    [[ "$driver_status" -eq 130 ]] || fail "driver exited with $driver_status, expected 130"
    expect_line "$driver_log" '^driver: interrupted$'
    if grep -Eq '^driver: result: ' "$driver_log"; then
      fail "the interrupted driver reported a result"
    fi
    echo 'PASS: SIGTERM stopped the driver, which stopped and reaped every worker first'
    ;;
esac
