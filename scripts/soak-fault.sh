#!/usr/bin/env bash
# The fault half of the soak (issue #239, part 3). One server under the
# soak's mixed load, killed and restarted on schedule, so a nightly run
# sees what a 72-hour run would: a crash in the middle of real traffic.
#
# The load is soak.sh's, re-implemented here in its shape; the writers
# differ: bench aggregates, and the fault soak needs every acknowledged
# land on record. So each writer commits, lands, and the moment the
# land returns 0 appends `repo,ref,changeset` to its ledger part file.
# After every restart, and at the end, the script checks that every
# ledger entry is in that ref's history (`scn log`): nothing the server
# acknowledged was lost. A land the server accepted but had not applied
# at kill time applies during the restart unacknowledged, so it is not
# in the ledger; an acknowledged land was already durable when its
# client heard 0, so the check never waits for one. The
# server's Land counter is scraped as a resume signal only: Prometheus
# counters start at 0 after a restart, so they say nothing about lost
# writes.
#
# Faults: kill -9 the server under load. Nightly (120 min): every 20
# minutes, five kills; the 10-minute dispatch: at a quarter, a half and
# three quarters of the run, three kills. The third restart takes the
# whole chain down - cache and daemon too - the rest the server alone,
# so most restarts prove the clients resume against a restarted
# upstream through a live tier. Optional: a Postgres restart on the pg
# backend (SCION_FAULT_PG=1 with SCION_FAULT_PG_CMD,
# the command that restarts Postgres).
#
# After every restart: the server lock is free (a flock probe, the
# shell twin of the crash suite's `wait_for_lock_release`), the server
# reaches `serving`, a client read succeeds within 60 s, fsck is clean
# beside the running server (release-smoke.sh runs it the same way),
# and the ledger holds. Ceilings, from soak.yml's names, apply per
# restart segment - each restart resets the server's memory, so the
# whole-run bound of soak.sh would false-fail. The RSS baseline is the
# first sample SOAK_WARM_SECONDS into the segment, the same rule and
# name #365 gives soak.sh. A segment shorter than the window checks no
# RSS bound; it is logged and skipped.
#
# What this proves and what it does not: the ledger check is
# system-level - acknowledged lands are in the ref's history after the
# kill. The in-process ledger (every reply's bytes checked against what
# the client sent) stays with the crash suite (crash.rs); the
# sync-before-reply proof stays with the power-loss suite.
#
# SHORTCUT: the loaders are copied from soak.sh, not factored out,
# because soak.sh must not change while its RSS warm-up fix is in
# flight. The upgrade path is one place: lift the loaders into
# common.sh when soak.sh settles, and have both scripts call them. The
# same for the server-only start: common.sh has no server-only starter,
# so start_scion's server line is copied here.
#
# Set SCION_BIN to a directory with the binaries to skip the build (a
# local debug run); in CI it is unset and the release build runs.
set -euo pipefail
# shellcheck source=common.sh source-path=SCRIPTDIR
. "$(dirname "$0")/common.sh"

RUN_MINUTES=${RUN_MINUTES:-10}
AGENTS=${AGENTS:-2}
# The ceilings, the same names soak.yml passes to soak.sh. Each applies
# per restart segment. The RSS baseline is the first sample taken at
# least SOAK_WARM_SECONDS into the segment, the rule #365 gives soak.sh:
# the server's memory climbs while its caches fill, and a baseline from
# the first minute makes every longer warm-up a false red. A segment
# with no sample after the window checks no RSS bound - it cannot tell
# warm-up from a leak. With the nightly's 20-minute kill cadence the
# segments sit inside the 30-minute window, so the nightly checks the
# fd and p99 bounds and the mechanics of every restart; the RSS bound
# means something at the 72-hour scale (issue #239).
SOAK_RSS_PCT=${SOAK_RSS_PCT:-150}
SOAK_FD_GROWTH=${SOAK_FD_GROWTH:-100}
SOAK_P99_FACTOR=${SOAK_P99_FACTOR:-2}
SOAK_WARM_SECONDS=${SOAK_WARM_SECONDS:-1800}
# The kill schedule, in seconds from the start. Nightly (120 min):
# every 20 minutes up to 2 minutes before the end: five kills, at 20,
# 40, 60, 80 and 100 minutes.
# Shorter runs kill at a quarter, a half and three quarters of the run.
KILL_AT=()
if [ "$RUN_MINUTES" -ge 60 ]; then
  # Long runs kill every KILL_EVERY_MIN minutes (20 at the nightly's
  # 120); a 72-hour run sets its own cadence, so the restarts stay a
  # sample, not the run.
  for m in $(seq "${KILL_EVERY_MIN:-20}" "${KILL_EVERY_MIN:-20}" $((RUN_MINUTES - 2))); do
    KILL_AT+=("$((m * 60))")
  done
else
  q=$((RUN_MINUTES * 60 / 4))
  KILL_AT+=("$q" "$((q * 2))" "$((q * 3))")
fi
# The pg backend and its restart. Off by default; soak.yml's
# soak-fault-postgres job turns it on, nightly and on dispatch
# (#1317). SCION_FAULT_PG_CMD is the restart command itself, for example
# `docker restart soak-pg`.
# The Postgres URL reaches every scion-server this script raises
# (serve, import, gc, fsck) through the env, which decides the backend;
# the argv form is deprecated and serve no longer takes it. The backend
# is not optional anymore: every server here opens the schema PG_URL
# names (pg_url_for), and the restart fault acts on the database that
# schema lives in. The export itself sits with the PG_URL assignment
# below, after make_work, where the URL exists.

# classifies LOG: 0 if every failure LINE in LOG is one this load
# expects. soak.sh's list, plus the transport lines a kill makes: a
# client whose stream the kill tore is reporting the fault, and a
# client that cannot reach a live server is caught by the latency
# probe, which is a hard check, not a classified one. One line is
# gated on the pg arm: the Postgres client's own connect text only
# happens inside a restart window, and only the pg arm restarts.
classifies() {
  local log=$1 line
  while IFS= read -r line; do
    # Lost or damaged data is never an expected failure (#1376): the
    # damage texts are refused before any accepted pattern is tried.
    if is_damage "$line"; then return 1; fi
    case $line in
      # The anyhow report's chain header, and the blank line the report
      # puts before it, name no cause of their own: the cause lines
      # around them classify one by one. An import's captured tail is
      # the last three lines of its output, so a two-cause error puts
      # the header inside the window and a one-cause error puts the
      # blank line there (#1443, run 46253831331).
      "Caused by":)
        ;;
      "")
        ;;
      *"exit 130"* | *"exit 137"* | *"exit 143"*) ;;
      *unavailable* | *busy* | *aborted* | *expired* | *"permission denied"*) ;;
      *"error trying to connect"* | *"transport error"* | *"Connection refused"*) ;;
      # The postgres crate's connect text (its own wording, pinned by
      # pg.rs's test at the Storage::busy mapping): an import whose
      # connect lands inside a pg-arm restart window is refused for the
      # length of the restart (#1374, run 45160834460). With the arm
      # off no restart happens, so a refused Postgres connect is a
      # real failure.
      *"error connecting to server"*)
        [ "${SCION_FAULT_PG:-0}" = "1" ] || return 1 ;;
      *"connection closed"* | *"connection reset"*) ;;
      # The daemon's socket file, gone for the length of the full-chain
      # restart.
      *"cannot use socket"*) ;;
      # scn's hint under a connect error.
      *"check: is a scion server or tier running at that address?"*) ;;
      # The readers' own marker for a checkout the kill tore, and the
      # partial report the checkout printed before it died: the line
      # after them carries the client's error, which the patterns above
      # classify.
      *checkout*\ *failed*) ;;
      *import*\ *failed*) ;;
      *gc*\ *failed*) ;;
      *"checked out"*"from"*) ;;
      *) return 1 ;;
    esac
  done < "$log"
  return 0
}

need
command -v python3 > /dev/null || die "needs python3 (the lock probe)"
# A writer commits with --put, so its file must be on disk.

make_work soak-fault
if [ -n "${SCION_BIN:-}" ]; then
  BIN=$SCION_BIN
else
  build
fi
fetch_dataset
# The fault soak's server keeps its metadata in Postgres: one schema for
# this run's data directory, made if missing. The URL also reaches every
# scion-server this script raises (serve, import, gc, fsck) through the
# env, which decides the backend; the argv form is deprecated and serve
# no longer takes it.
PG_URL=$(pg_url_for "$WORK/server")
export SCION_POSTGRES_URL=$PG_URL
import_dataset
start_scion
# The PID that holds the server's port is the server (soak.sh: the PID
# file names time(1), which may exec or fork). Re-resolved after every
# restart.
server_pid() {
  local pid
  pid=$(lsof -t -iTCP:"$SERVER_PORT" -sTCP:LISTEN 2> /dev/null | head -n 1)
  [ -n "$pid" ] || return 1
  case $(ps -o comm= -p "$pid") in
    */scion-server | scion-server) SERVER_PID=$pid ;;
    *) die "the server port is held by $(ps -o comm= -p "$pid"), not scion-server" ;;
  esac
}
server_pid || die "no process listens on the server port"
CACHE_URL="http://127.0.0.1:$CACHE_PORT"
# The file size the slow client's drains are checked against, taken
# once while the server was fresh (common.sh, issue #399). A size of
# 0 means the file is not in the store: the slow client would read
# nothing and its check would pass vacuously, so the run stops here.
SLOW_EXPECTED=$("$TIMEOUT" 60 "$BIN/scn" --server "$SERVER" cat "$SLOW_FILE" | wc -c | tr -d ' ')
[ -n "$SLOW_EXPECTED" ] && [ "$SLOW_EXPECTED" -gt 0 ] \
  || die "the slow file $SLOW_FILE is missing from the store"

# start_server: the server line of common.sh's start_scion, alone. The
# cache and daemon keep running across a server-only restart, which is
# the point: the clients must resume against a restarted upstream
# through a live tier.
start_server() {
  start server serving "$BIN/scion-server" --data "$WORK/server" \
    serve \
    --listen "127.0.0.1:$SERVER_PORT" \
    --ticket-key "$WORK/ticket.key" \
    --metrics-listen "127.0.0.1:$SERVER_METRICS_PORT"
  server_pid || die "the restarted server does not hold the port"
}

# wait_lock_free: the shell twin of the crash suite's
# `wait_for_lock_release` (tests/common/mod.rs): the lock is taken
# non-blocking, every second, until free. Bounded, so a real leak fails
# instead of hanging. macOS tears a reaped child's inherited flock down
# one tick after the reap, and Linux shows no delay; a second of
# probing absorbs both.
wait_lock_free() {
  local n=0
  until python3 -c "
import fcntl, sys
f = open(sys.argv[1], 'a+')
fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
" "$WORK/server/server.lock" 2> /dev/null; do
    n=$((n + 1))
    [ "$n" -lt 10 ] || die "the server lock was never released within 10 s"
    sleep 1
  done
}

# A client read, timed in ms, through the cache, as a checkout's is.
# 0 means the probe failed; the run's end classifies the log.
latency() {
  local t0 t1
  t0=$(date +%s%N)
  if "$TIMEOUT" 60 "$BIN/scn" --server "$SERVER" --objects "$CACHE_URL" \
    cat main:tokio/Cargo.toml > /dev/null 2>> "$WORK/latency-fail.log"; then
    t1=$(date +%s%N)
    echo $(( (t1 - t0) / 1000000 ))
  else
    echo fail >> "$WORK/latency-fail.log"
    echo 0
  fi
}

# One writer agent: commit, land, and the moment the land returns 0,
# record `repo,ref,changeset` in the agent's ledger part. The id
# recorded is the one the server's reply named (`landed <id>`), because
# that is what was acknowledged. A land that lost its ref race exits
# non-zero and is not recorded - it was never acknowledged.
writer() {
  local w=$1 n=0 cs out
  local file="$WORK/seed/w$w.bin"
  head -c 4096 /dev/zero > "$file"
  while [ "$(date +%s)" -lt "$END" ]; do
    n=$((n + 1))
    if cs=$("$TIMEOUT" 60 "$BIN/scn" --server "$SERVER" commit \
      -m "fault w$w r$n" --put "fault/w$w.bin=$file" 2>> "$WORK/writer-$w.log"); then
      if out=$("$TIMEOUT" 60 "$BIN/scn" --server "$SERVER" land "$cs" --onto main \
        2>> "$WORK/writer-$w.log"); then
        case $out in
          landed\ *) printf 'main,main,%s\n' "${out#landed }" >> "$WORK/ledger/$w.csv" ;;
          # A landed state with no result id is a replay of a land the
          # server already applied; nothing new was acknowledged.
          *) echo "land without an id: $out" >> "$WORK/writer-$w.log" ;;
        esac
      fi
    fi
    sleep 1
  done
}
readers() {
  local n=0
  while [ "$(date +%s)" -lt "$END" ]; do
    n=$((n + 1))
    if ! "$TIMEOUT" 120 "$BIN/scn" --server "$SERVER" --objects "$DAEMON" checkout main \
      --sparse "$SPARSE_DIR" --into "$WORK/read/$n" \
      >> "$WORK/readers.log" 2>&1; then
      echo "checkout $n failed" >> "$WORK/read-fail.log"
      tail -n 3 "$WORK/readers.log" >> "$WORK/read-fail.log"
    fi
    rm -rf "$WORK/read/$n"
  done
}
# The import takes no server lock, so it runs beside the live server
# (docs/operations.md, "An import does not take that lock").
importer() {
  local n=0
  while [ "$(date +%s)" -lt "$END" ]; do
    n=$((n + 1))
    "$TIMEOUT" 300 "$BIN/scion-server" --data "$WORK/server" \
      import \
      --rev main "$WORK/src.git" \
      >> "$WORK/import-soak.log" 2>&1 || {
      echo "import $n failed" >> "$WORK/import-fail.log"
      tail -n 3 "$WORK/import-soak.log" >> "$WORK/import-fail.log"
    }
    sleep 60
  done
}
# gc is safe beside a live server and safe to repeat (docs/operations.md:
# rows go before files, so a crash leaves orphan files only).
gcer() {
  local n=0
  while [ "$(date +%s)" -lt "$END" ]; do
    n=$((n + 1))
    "$TIMEOUT" 120 "$BIN/scion-server" --data "$WORK/server" \
      gc --dry-run >> "$WORK/gc.log" 2>&1 \
      || { echo "gc-dry $n failed" >> "$WORK/gc-fail.log"; tail -n 3 "$WORK/gc.log" >> "$WORK/gc-fail.log"; }
    "$TIMEOUT" 120 "$BIN/scion-server" --data "$WORK/server" \
      gc >> "$WORK/gc.log" 2>&1 \
      || { echo "gc $n failed" >> "$WORK/gc-fail.log"; tail -n 3 "$WORK/gc.log" >> "$WORK/gc-fail.log"; }
    sleep 120
  done
}
# The cancel loop: a call every ~3 s, killed while it runs.
canceller() {
  local n=0 pid
  while [ "$(date +%s)" -lt "$END" ]; do
    n=$((n + 1))
    "$BIN/scn" --server "$SERVER" log -n 50 > "$WORK/cancel/$n.out" 2>&1 &
    pid=$!
    sleep "0.$((RANDOM % 3))"
    kill -9 "$pid" 2> /dev/null && echo "exit 137" >> "$WORK/cancel.log" || true
    wait "$pid" 2> /dev/null || true
    sleep 3
  done
}
# check_ledger [FROM]: every acknowledged land from line FROM+1 is in
# main's history. After a restart, FROM is the count already checked,
# and the new entries sit at the top of the history; at the end, FROM
# is 0 and the whole walk runs once the server serves (the resume probe
# waited up to 60 s for that). A land the server accepted but had not
# applied at kill time applies during the restart unacknowledged, so it
# is not in this ledger: every entry here heard 0, and the server sends
# 0 only once the land is durable (protocol-v1.md:246), so a missing
# entry after a walk that answers fails at once. What retries is a
# failed walk - the server not serving yet - twice more, 20 s apart.
# (The crash suite's `retry_lands` re-drives the unacknowledged lands
# once, in process.) The ids come from `scn log --json`, whose entries
# carry the full ID.
check_ledger() {
  local from=${1:-0} tries=0 count
  cat "$WORK"/ledger/*.csv 2> /dev/null | tail -n +"$((from + 1))" \
    > "$WORK/ledger-new.csv" || true
  [ -s "$WORK/ledger-new.csv" ] || return 0
  count=$(wc -l < "$WORK/ledger-new.csv" | tr -d ' ')
  note "ledger check: $count entries against main's history"
  while :; do
    if "$TIMEOUT" 120 "$BIN/scn" --server "$SERVER" log --json -n $((count + 50)) main \
      > "$WORK/history.json" 2>> "$WORK/ledger-check.log"; then
      break
    fi
    tries=$((tries + 1))
    [ "$tries" -lt 3 ] || {
      echo "FAIL: the history walk failed" >&2
      return 1
    }
    sleep 20
  done
  grep -o '"id":"[0-9a-f]*"' "$WORK/history.json" | cut -d'"' -f4 | sort -u \
    > "$WORK/history-ids.txt"
  comm -23 <(cut -d, -f3 "$WORK/ledger-new.csv" | sort -u) "$WORK/history-ids.txt" \
    > "$WORK/missing.csv"
  if [ -s "$WORK/missing.csv" ]; then
    echo "FAIL: lands the server acknowledged are missing from main's history:" >&2
    head -n 5 "$WORK/missing.csv" >&2
    return 1
  fi
}

# fsck_ok: the store and database hold. Safe beside the running server
# (release-smoke.sh runs it the same way).
fsck_ok() {
  "$TIMEOUT" 300 "$BIN/scion-server" --data "$WORK/server" \
    fsck >> "$WORK/fsck.log" 2>&1
}

# pg_restart: the optional Postgres fault. SCION_FAULT_PG_CMD runs the
# restart; the server must come back with it.
pg_restart() {
  if [ -z "${SCION_FAULT_PG_CMD:-}" ]; then
    die "SCION_FAULT_PG=1 needs SCION_FAULT_PG_CMD"
  fi
  PG_RESTARTS=$((PG_RESTARTS + 1))
  sh -c "$SCION_FAULT_PG_CMD" >> "$WORK/pg.log" 2>&1
  local n=0
  until pg_isready -q 2> /dev/null; do
    n=$((n + 1))
    [ "$n" -lt 60 ] || die "Postgres never came back"
    sleep 1
  done
}

note "fault-soaking for $RUN_MINUTES minutes, ${#KILL_AT[@]} kills"
# Every check below, from the du samples in the fault loop to the
# bounds, ORs into this one flag; it starts at 0 once, before the loop
# (a du failure inside the loop must survive to the end: #561 review
# F1 caught fail=0 reseting it after the loop).
fail=0
PG_RESTARTS=0
mkdir -p "$WORK/read" "$WORK/cancel" "$WORK/ledger" "$WORK/seed"
END=$(($(date +%s) + RUN_MINUTES * 60))
T0=$(date +%s)

writers() {
  local w
  for w in $(seq 1 "$AGENTS"); do
    writer "$w" &
  done
  wait
}
loop_bg soak-writers writers
loop_bg soak-readers readers
loop_bg soak-importer importer
loop_bg soak-gcer gcer
loop_bg soak-canceller canceller
loop_bg soak-slow slow_reader

# The fault loop. SEG is the restart segment's number; the metrics CSV
# carries it, and the ceilings are checked per segment. The third
# restart takes the whole chain, the rest the server alone.
SEG=1
: > "$WORK/metrics.csv"
: > "$WORK/restarts.csv"

resume_and_check() {
  # C4, clients resume: a read through the cache within 60 s. A probe
  # that never succeeds fails the run.
  local t0
  t0=$(date +%s)
  until [ "$(latency)" -gt 0 ]; do
    [ "$(($(date +%s) - t0))" -lt 60 ] || {
      echo "FAIL: clients did not resume within 60 s of the restart" >&2
      exit 1
    }
    sleep 5
  done
  if [ "${SCION_FAULT_PG:-0}" = "1" ]; then
    pg_restart
    t0=$(date +%s)
    until [ "$(latency)" -gt 0 ]; do
      [ "$(($(date +%s) - t0))" -lt 60 ] || {
        echo "FAIL: clients did not resume within 60 s of the Postgres restart" >&2
        exit 1
      }
      sleep 5
    done
  fi
  # C2, nothing acknowledged was lost, and C3, the store holds.
  if ! check_ledger; then
    exit 1
  fi
  if ! fsck_ok; then
    echo "FAIL: fsck is not clean after the restart" >&2
    exit 1
  fi
}

kill_once() {
  SEG=$((SEG + 1))
  echo "$SEG kill $(date +%s)" >> "$WORK/restarts.csv"
  kill -9 "$SERVER_PID" 2> /dev/null || true
  # Wait for the port and the lock, then start again. The port frees in
  # a moment; the lock probe bounds a stale holder. Both are bounded, so
  # a stuck port or a leaked lock fails the run instead of hanging it.
  local n=0
  while lsof -t -iTCP:"$SERVER_PORT" -sTCP:LISTEN 2> /dev/null | grep -q .; do
    n=$((n + 1))
    [ "$n" -lt 60 ] || die "the server port never freed within 60 s"
    sleep 1
  done
  wait_lock_free
  if [ "$SEG" -eq 3 ]; then
    stop_scion
    start_scion
    # start_scion does not name the server's PID; re-resolve it, or the
    # next kill would kill a dead PID and the run would hang on the
    # port of the server it meant to kill.
    server_pid || die "no process listens on the server port after the restart"
  else
    start_server
  fi
  resume_and_check
}

KI=0
while [ "$(date +%s)" -lt "$END" ]; do
  if [ "$KI" -lt "${#KILL_AT[@]}" ]; then
    due=$((T0 + ${KILL_AT[$KI]}))
    if [ "$(date +%s)" -ge "$due" ]; then
      KI=$((KI + 1))
      kill_once
    fi
  fi
  now=$(date +%s)
  rss=$(ps -o rss= -p "$SERVER_PID" | tr -d ' ')
  echo "$now,$SEG,$rss,\
$(count_fds "$SERVER_PID"),$(latency)" \
    >> "$WORK/metrics.csv"
  # The store's size on disk, next to the RSS it may share a cause with
  # (soak.sh, #365): what a 72-hour run-length decision needs (issue
  # #239). du_sample keeps the size through the server's temp-file
  # churn (its vanished-file errors) and fails on anything else.
  du_sample "$WORK/metrics-store.csv" "$WORK/server" "$now" || fail=1
  sleep 10
done

# The artifacts go where the workflow finds them, right after the run
# and before any check: a failed run needs them more than a passed one.
# The EXIT trap of common.sh's make_work removes $WORK after this. Its
# own directory, so a manual run beside soak.sh does not overwrite
# soak's CSVs.
mkdir -p "${RUNNER_TEMP:-/tmp}/soak-fault-artifacts"
cp "$WORK/metrics.csv" "$WORK/restarts.csv" "$WORK/metrics-store.csv" \
  "$WORK/slow-held.csv" "${RUNNER_TEMP:-/tmp}/soak-fault-artifacts/" 2> /dev/null || true
cp "$WORK"/ledger/*.csv "${RUNNER_TEMP:-/tmp}/soak-fault-artifacts/" 2> /dev/null || true
cp "$WORK"/*.log "${RUNNER_TEMP:-/tmp}/soak-fault-artifacts/" 2> /dev/null || true

# A run shorter than the warm-up floor checks no per-segment RSS bound;
# there a no-sample segment says so in the summary instead of failing,
# because the floors the bounds need (warm baselines) cannot exist.
if [ "$((RUN_MINUTES * 60))" -lt "$SOAK_WARM_SECONDS" ]; then
  short_run=1
else
  short_run=0
fi

# C2, the whole ledger, against one full walk of main's history.
if ! check_ledger 0; then
  fail=1
fi

# The kills happened: one line per kill in restarts.csv, so a fault
# loop that skipped one (a bug in the schedule or a swallowed signal)
# is not a soak of fewer faults than the plan says (the harness
# vacuity audit of 2026-10-23).
planned_kills=${#KILL_AT[@]}
done_kills=$(wc -l < "$WORK/restarts.csv" | tr -d ' ')
if [ "$done_kills" -ne "$planned_kills" ]; then
  echo "FAIL: $done_kills of $planned_kills planned kills happened" >&2
  fail=1
fi
# A Postgres run that planned restarts but made none did not soak the
# fault it was armed for: the summary row alone would show it, and
# nothing would fail (a review finding of #585).
if [ "${SCION_FAULT_PG:-0}" = "1" ] && [ "$PG_RESTARTS" -ne "$done_kills" ]; then
  echo "FAIL: $PG_RESTARTS of $done_kills kills restarted Postgres" >&2
  fail=1
fi

# C3, fsck over the final state.
if ! fsck_ok; then
  echo "FAIL: fsck is not clean at the end" >&2
  fail=1
fi

# C3, the last checkout reads back whole: one file's bytes through the
# daemon match what the server serves. The checkout is sparse over
# tokio/src, so the file comes from there.
final="$WORK/final-read"
if ! "$TIMEOUT" 120 "$BIN/scn" --server "$SERVER" --objects "$DAEMON" checkout main \
  --sparse "$SPARSE_DIR" --into "$final" >> "$WORK/read-fail.log" 2>&1; then
  echo "FAIL: the final checkout failed" >&2
  fail=1
elif ! "$BIN/scn" --server "$SERVER" cat main:tokio/src/lib.rs 2>> "$WORK/read-fail.log" |
  cmp -s - "$final/tokio/src/lib.rs"; then
  echo "FAIL: the final checkout's bytes do not match the server's" >&2
  fail=1
fi

# Every failure a client saw, one line at a time.
for f in read-fail latency-fail import-fail gc-fail; do
  if [ -s "$WORK/$f.log" ] && ! classifies "$WORK/$f.log"; then
    echo "FAIL: unexpected failures in $f.log:" >&2
    head -n 5 "$WORK/$f.log" >&2
    fail=1
  fi
done

# The logs no classifier reads (#1376 F3): a writer, import or gc that
# died on damaged data leaves its evidence here, while the classified
# file holds only the accepted marker line - or nothing, as a writer
# whose land was lost does.
for f in "$WORK"/writer-*.log "$WORK/import-soak.log" "$WORK/gc.log"; do
  if [ -n "$(damage_in "$f")" ]; then
    echo "FAIL: damage in ${f#"$WORK"/}:" >&2
    damage_in "$f" >&2
    fail=1
  fi
done

# The slow client must have held its stream; a drain that ended early
# outside a kill window fails the run (common.sh, issue #399).
if ! check_slow_stream "$SLOW_EXPECTED"; then
  fail=1
fi

# The ceilings, per restart segment, from each segment's post-warm-up
# baseline. A segment with no sample after its warm-up window proves
# the mechanics only; say so and move on.
warm=$((SOAK_WARM_SECONDS))
seg_fail=0
for s in $(seq 1 "$SEG"); do
  awk -F, -v s="$s" -v w="$warm" '$2 == s { print }' "$WORK/metrics.csv" > "$WORK/seg-$s.csv"
  if [ ! -s "$WORK/seg-$s.csv" ]; then
    if [ "$short_run" -eq 1 ]; then
      echo "segment $s: no samples (the run is shorter than the warm-up floor)" >&2
    else
      echo "FAIL: segment $s has no samples" >&2
      seg_fail=1
    fi
    continue
  fi
  seg_start=$(head -n 1 "$WORK/seg-$s.csv" | cut -d, -f1)
  # The baseline is the first sample at least SOAK_WARM_SECONDS into
  # the segment (#365's rule, per segment). None: the segment never
  # got warm; the RSS bound says nothing there.
  base_row=$(awk -F, -v s0="$seg_start" -v w="$warm" '($1 - s0) >= w' "$WORK/seg-$s.csv" | head -n 1)
  if [ -z "$base_row" ]; then
    echo "segment $s: shorter than the ${SOAK_WARM_SECONDS}s warm-up; checks no RSS bound"
  else
    base_rss=$(echo "$base_row" | cut -d, -f3)
    end_rss=$(tail -n 1 "$WORK/seg-$s.csv" | cut -d, -f3)
    if [ -n "$base_rss" ] && [ -n "$end_rss" ] && \
      [ "$end_rss" -gt $((base_rss * SOAK_RSS_PCT / 100)) ]; then
      echo "FAIL: segment $s RSS grew past ${SOAK_RSS_PCT}% of its warm RSS (the sample after ${SOAK_WARM_SECONDS}s): $base_rss KB -> $end_rss KB" >&2
      seg_fail=1
    fi
  fi
  base_fds=$(head -n 1 "$WORK/seg-$s.csv" | cut -d, -f4)
  # A live server has open files: a segment whose every sample counted
  # 0 never measured them (macOS's /proc, issue #399).
  if [ "$(cut -d, -f4 "$WORK/seg-$s.csv" | sort -u | grep -cv '^0$')" -eq 0 ]; then
    echo "FAIL: segment $s open-file count never read anything" >&2
    seg_fail=1
  fi
  if ! awk -F, -v s0="$base_fds" -v g="$SOAK_FD_GROWTH" \
    '$4 > s0 + g { c++; if (c >= 3) exit 1 }' "$WORK/seg-$s.csv"; then
    echo "FAIL: segment $s open files grew for 3 samples in a row" >&2
    seg_fail=1
  fi
done
[ "$seg_fail" -eq 0 ] || fail=1

# The p99 bound, over the whole run, as soak.sh takes it: thirds.
rows=$(wc -l < "$WORK/metrics.csv" | tr -d ' ')
third=$((rows / 3))
p99() {
  sed -n "$1,$2p" "$WORK/metrics.csv" | cut -d, -f5 | sort -n |
    awk '{ a[NR] = $1 } END { print a[int(NR * 0.99 + 0.5)] }'
}
early=""
late=""
if [ "$rows" -ge 30 ]; then
  early=$(p99 1 "$third")
  late=$(p99 "$((rows - third + 1))" "$rows")
  if [ -n "$early" ] && [ -n "$late" ] && [ "$late" -gt $((early * SOAK_P99_FACTOR)) ]; then
    echo "FAIL: p99 grew: $early ms early, $late ms late" >&2
    fail=1
  fi
fi

# The writers are stopped at the end, so the counter says what the
# server served - a resume signal, not the ledger proof.
landed=$(curl -fsS "http://127.0.0.1:$SERVER_METRICS_PORT/metrics" 2> /dev/null |
  awk '/^scion_requests_total\{.*rpc="Scion\/Land"/ { s += $NF } END { print s + 0 }')
acked=$(cat "$WORK"/ledger/*.csv 2> /dev/null | wc -l | tr -d ' ')
if [ "${acked:-0}" -eq 0 ]; then
  echo "FAIL: the writers acknowledged nothing" >&2
  tail -n 10 "$WORK/writer-1.log" 2> /dev/null >&2 || true
  fail=1
fi

row() { printf '%-40s %s\n' "$1" "$2"; }
echo "soak-fault: $RUN_MINUTES minutes, $AGENTS writers, $((SEG - 1)) kills"
echo
row "step" "result"
row "lands acknowledged" "$acked"
row "restarts" "$((SEG - 1))"
row "land requests served (counter)" "$landed"
row "samples" "$rows"
[ -n "$early" ] && row "p99 early -> late" "$early ms -> $late ms"
# New rows go at the end of the summary (the owner's report template
# reads the lines above; the harness vacuity audit of 2026-10-23).
row "kills planned -> done" "$planned_kills -> $done_kills"
# The backend the run really served, from the data dir: the fault soak
# runs the Postgres store, and served_backend refuses anything else. A
# run whose data dir says another backend fails, and the summary names
# what ran either way.
served=$(served_backend "$WORK/server")
row "backend (data dir)" "$served"
# The Postgres restarts this run made (the soak-fault-postgres job's
# summary shows the fault really ran).
[ "${SCION_FAULT_PG:-0}" = "1" ] && row "postgres restarts" "$PG_RESTARTS"
# A run shorter than the warm-up floor checks no per-segment RSS bound
# and says so here: the floors the bounds need cannot exist, and the
# no-sample exception above covers the same runs.
[ "$short_run" -eq 0 ] || row "per-segment RSS bound" "not checked: the run is shorter than the ${SOAK_WARM_SECONDS}s warm-up"
[ "${fail:-0}" -eq 0 ] || die "the fault soak failed its checks"
stop_scion
