#!/usr/bin/env bash
# Start a run on a cluster, one node per machine (-m remote). The multi-host
# counterpart of alt_run_project.sh; run it from the repo on the control machine.
#
#   scripts/cluster/start.sh <hosts.json> <config.json>
#
# 0. refuses to start (exit 3) unless go is found here and every host is on the
#    performance governor (ALLOW_NO_GOVERNOR=1: warn instead, for hosts without cpufreq
#    control)
# 1. stops leftovers and recreates $HOME/<run_dir> on every host
# 2. builds pbft_main and generates the keys once, here (keys are random, so every
#    host must get the same copy)
# 3. pushes the bundle: pbft_main, keys/, the config at the same relative path, the
#    hosts file, the agent, and the scripts the nodes and stop.sh run
#    With a wan block in the hosts file (emulated WAN), then applies every host's base egress
#    delays and checks them with pings, failing before any process starts.
# 4. starts each node host's learning agent, waits for it, starts the node, and waits
#    until every node port accepts a connection (instead of alt_run_project.sh's sleep 5),
#    then until every node has logged PEERS READY (streams open to all its peers)
# 5. starts the client(s); with netem_delay, delays every node's egress 1 s later
#
# Stop with scripts/cluster/stop.sh, which collects the logs. NODE_GOMAXPROCS and
# CLIENT_GOMAXPROCS are passed through as in alt_run_project.sh.
#
# Exit status for run_experiments.sh: 0 started; 3 preflight failed, nothing touched,
# and every later config would fail the same way; 4 failed before any process was
# started on any host, so there is nothing for stop.sh to export or collect; anything
# else failed with processes possibly running.
set -euo pipefail

PROCS_STARTED=0
trap 'rc=$?; if (( rc != 0 && rc != 3 && PROCS_STARTED == 0 )); then exit 4; fi' EXIT

if (( $# != 2 )); then
    echo "Usage: $0 <hosts.json> <config.json>" >&2
    exit 2
fi
HOSTS_FILE="$(realpath "$1")"
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
cd "$REPO_DIR"

# The config must sit in the repo: hosts get it at the same relative path, so the
# agent's default-path logic and the analysis scripts see the same name.
CONFIG_PATH="$(realpath --relative-to="$REPO_DIR" "$2")"
if [[ ! -f "$CONFIG_PATH" || "$CONFIG_PATH" == ../* ]]; then
    echo "Error: config '$2' must be a file inside $REPO_DIR." >&2
    exit 1
fi

# go builds the binary and keys here. /usr/local/go first: setup.sh installs Go there
# (ensure_go.sh) when none new enough is found, and an older distro go may still be on PATH.
# A detached batch inherits the launching shell's PATH, and ~/.profile, where the install
# adds it, is never read by a non-login shell (a VS Code terminal).
if [[ -x /usr/local/go/bin/go ]]; then
    PATH="/usr/local/go/bin:$PATH"
fi
if ! command -v go >/dev/null; then
    echo "Error: go is not on PATH or in /usr/local/go/bin; run scripts/cluster/setup.sh (or scripts/cluster/ensure_go.sh). Nothing was started." >&2
    exit 3
fi

NODE_ENV_PREFIX=""
CLIENT_ENV_PREFIX=""
[[ -n "${NODE_GOMAXPROCS:-}" ]] && NODE_ENV_PREFIX="GOMAXPROCS=$NODE_GOMAXPROCS "
[[ -n "${CLIENT_GOMAXPROCS:-}" ]] && CLIENT_ENV_PREFIX="GOMAXPROCS=$CLIENT_GOMAXPROCS "

NODE_COUNT="$(cfg_get "$CONFIG_PATH" 'c["node_num"]')"
CLIENT_COUNT="$(cfg_get "$CONFIG_PATH" 'c.get("client_num", 1) or 1')"
NETEM_DELAY="$(cfg_get "$CONFIG_PATH" '1 if c.get("netem_delay", False) is True else 0')"
SCENARIO_MODE="$(cfg_get "$CONFIG_PATH" '1 if c.get("scenario_mode", False) is True else 0')"
FAR_NODE_NETEM="$(cfg_get "$CONFIG_PATH" '1 if c.get("far_node_netem", False) is True else 0')"
# Same value as start_netem_schedule in alt_run_project.sh.
NETEM_DELAY_MS=170

if [[ "${NODE_IDS[*]}" != "$(seq -s ' ' 1 "$NODE_COUNT")" ]]; then
    echo "Error: $HOSTS_FILE lists nodes ${NODE_IDS[*]}; node_num in $CONFIG_PATH is $NODE_COUNT." >&2
    exit 1
fi
for id in $(seq 1 "$CLIENT_COUNT"); do
    if [[ -z "${CLIENT_SSH[$id]:-}" ]]; then
        echo "Error: client_num is $CLIENT_COUNT but $HOSTS_FILE has no client $id." >&2
        exit 1
    fi
done
if [[ "$NETEM_DELAY" == 1 && "$SCENARIO_MODE" == 1 ]]; then
    echo "Error: netem_delay and scenario_mode cannot both be true in $CONFIG_PATH." >&2
    exit 1
fi
if [[ "$FAR_NODE_NETEM" == 1 ]]; then
    echo "Error: far_node_netem is lo-only (alt_run_project.sh); not supported on a cluster yet." >&2
    exit 1
fi

# Clients that run in this config; hosts listed beyond client_num are left idle.
RUN_CLIENT_IDS=($(seq 1 "$CLIENT_COUNT"))

host_active() { # kind id
    [[ "$1" == node ]] || (( $2 <= CLIENT_COUNT ))
}

stop_leftovers() { # label host kind id
    local cleanup=""
    if [[ "$3" == node ]]; then
        cleanup="pkill -f 'learningagent[.](launcher|server)' || true"
    fi
    # Every host, clients too: with an emulated WAN a client host has its own egress delays.
    cleanup+="
if [[ -x scripts/netem_egress.sh ]]; then sudo -n ./scripts/netem_egress.sh clear $(other_ips "$3" "$4") || true; fi"
    # The control machine may be a client host, so kill by exact process name only,
    # and never wipe a directory that is a git checkout (run_dir pointing at the repo).
    rsh "$2" "if [[ -e \"\$HOME/$RUN_DIR/.git\" ]]; then echo \"refusing to wipe \$HOME/$RUN_DIR: it is a git checkout\" >&2; exit 1; fi
tmux kill-session -t $SESSION 2>/dev/null || true
pkill -x pbft_main || true
$cleanup
cd \"\$HOME\"
rm -rf \"\$HOME/$RUN_DIR\"
mkdir -p \"\$HOME/$RUN_DIR/logs\""
}

push_bundle() { # label host kind id
    host_active "$3" "$4" || return 0
    rsync_ssh -aR --exclude __pycache__ \
        pbft_main keys "$CONFIG_PATH" learningagent requirements.txt \
        scripts/netem_egress.sh print_all_latency_summaries.sh export_client_report.sh \
        "$2:$RUN_DIR/"
    rsync_ssh -a "$HOSTS_FILE" "$2:$RUN_DIR/$REMOTE_HOSTS_FILE"
}

# Emulated WAN (the hosts file's wan block): every host delays its own egress to each other host
# by the delay between their sites. Only once every host has done so does each ping every other
# one: a ping sent while its peer is still applying comes back without the peer's half of the
# delay. A far pair must show at least 2d - 2 ms of RTT and a near pair at most 5 ms, or the host
# fails and prints the failing pairs.
wan_pairs() { # kind id: this host's "ip=ms" pairs, without the clients this run does not use
    local base="" pair ip id idle
    for pair in $(wan_base "$1" "$2"); do
        ip="${pair%%=*}" idle=0
        for id in "${CLIENT_IDS[@]}"; do
            if (( id > CLIENT_COUNT )) && [[ "${CLIENT_IP[$id]}" == "$ip" ]]; then idle=1; fi
        done
        if (( ! idle )); then base+=" $pair"; fi
    done
    echo "$base"
}

apply_wan_base() { # label host kind id
    host_active "$3" "$4" || return 0
    rsh "$2" "sudo -n ./scripts/netem_egress.sh base $(wan_pairs "$3" "$4")"
}

check_wan_base() { # label host kind id
    host_active "$3" "$4" || return 0
    rsh "$2" "fail=0
for pair in $(wan_pairs "$3" "$4"); do
    ip=\"\${pair%%=*}\" ms=\"\${pair#*=}\"
    rtt=\"\$(ping -c 5 -i 0.2 -q \"\$ip\" | awk -F/ '/^(rtt|round-trip)/ {print \$5}')\" || true
    verdict=ok
    if [[ -z \"\$rtt\" ]]; then verdict=FAIL_no_reply
    elif (( ms > 0 )) && awk -v r=\"\$rtt\" -v m=\"\$ms\" 'BEGIN {exit !(r < 2 * m - 2)}'; then verdict=FAIL_rtt_too_low
    elif (( ms == 0 )) && awk -v r=\"\$rtt\" 'BEGIN {exit !(r > 5)}'; then verdict=FAIL_rtt_too_high
    fi
    [[ \"\$verdict\" == ok ]] || fail=1
    [[ \"\$verdict\" == ok ]] || echo \"\$ip base=\${ms}ms rtt_avg=\${rtt:-none}ms expect~\$((2 * ms))ms \$verdict\" >&2
done
exit \$fail"
}

clear_netem() { # label host kind id
    host_active "$3" "$4" || return 0
    rsh "$2" "sudo -n ./scripts/netem_egress.sh clear $(other_ips "$3" "$4") || true"
}

# Runs only happen under the performance governor (set by setup.sh, lost on reboot).
# Checked before anything is touched; exit 3 tells run_experiments.sh to abort the batch.
# ALLOW_NO_GOVERNOR=1 (hosts without cpufreq control, e.g. cloud VMs) turns the failure into a
# warning.
check_governor() { # label host kind id
    host_active "$3" "$4" || return 0
    # || true: on a host without cpufreq the cat fails, which pipefail would turn into a silent exit.
    rsh "$2" "g=\$(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor 2>/dev/null | sort -u | paste -sd,) || true
if [[ \"\$g\" != performance ]]; then
    if [[ '${ALLOW_NO_GOVERNOR:-0}' == 1 ]]; then
        echo \"WARNING: governor is '\${g:-none}', not performance; running anyway (ALLOW_NO_GOVERNOR=1)\" >&2
    else
        echo \"FAIL: governor is '\${g:-none}', not performance; rerun scripts/cluster/setup.sh\" >&2
        exit 1
    fi
fi"
}

echo "== Checking the CPU governor on every host"
if ! each_host check_governor; then
    echo "Error: not every host is on the performance governor; nothing was started." >&2
    echo "       Rerun scripts/cluster/setup.sh, or set ALLOW_NO_GOVERNOR=1 on hosts without cpufreq control." >&2
    exit 3
fi

echo "== Stopping leftovers and recreating ~/$RUN_DIR on every host"
each_host stop_leftovers

echo "== Building keys and pbft_main"
rm -f keys/*.pem
go build -o crypto_main setup_crypto/crypto_main.go
./crypto_main --config "$CONFIG_PATH"
rm -f pbft_main
go build -o pbft_main main.go

echo "== Pushing the bundle"
each_host push_bundle

if [[ "$WAN" == 1 ]]; then
    echo "== Emulated WAN ($WAN_DESC): applying the base delays and checking them"
    if ! each_host apply_wan_base || ! each_host check_wan_base; then
        echo "Error: the emulated WAN is not in place on every host (the failing pairs are above); removing it." >&2
        each_host clear_netem || true
        exit 4
    fi
fi

echo "== Starting learning agents"
PROCS_STARTED=1
for id in "${NODE_IDS[@]}"; do
    tmux_start "${NODE_SSH[$id]}" learning-agents \
        "python3 -m learningagent.launcher --node-count $NODE_COUNT --node-ids $id --mode remote --hosts $REMOTE_HOSTS_FILE --log-dir logs --config $CONFIG_PATH" &
done
wait
for id in "${NODE_IDS[@]}"; do
    wait_port "${NODE_IP[$id]}" "$AGENT_PORT" 60 "learning agent $id"
done

echo "== Starting nodes"
for id in "${NODE_IDS[@]}"; do
    tmux_start "${NODE_SSH[$id]}" "node$id" \
        "${NODE_ENV_PREFIX}./pbft_main --config $CONFIG_PATH -r node -m remote --hosts $REMOTE_HOSTS_FILE -n $id" &
done
wait
for id in "${NODE_IDS[@]}"; do
    wait_port "${NODE_IP[$id]}" "$(node_port "$id")" 60 "node $id"
done
echo "All $NODE_COUNT nodes are listening."

# Every node dials all its peers at startup (node/peerdial.go) and logs PEERS READY
# once each stream is open. Wait for that on every node, so the client's first
# requests don't race connection setup (slow under a 170 ms delay scenario).
echo "== Waiting for every node to connect to its $((NODE_COUNT - 1)) peers"
deadline=$((SECONDS + 60))
pending=("${NODE_IDS[@]}")
while (( ${#pending[@]} > 0 )); do
    still=()
    for id in "${pending[@]}"; do
        rsh "${NODE_SSH[$id]}" "grep -q 'PEERS READY' logs/node_$id.log" 2>/dev/null || still+=("$id")
    done
    pending=("${still[@]+"${still[@]}"}")
    (( ${#pending[@]} == 0 )) && break
    if (( SECONDS >= deadline )); then
        for id in "${pending[@]}"; do
            n="$(rsh "${NODE_SSH[$id]}" "grep -c 'PEER READY' logs/node_$id.log || true" 2>/dev/null)"
            echo "Error: node $id connected to ${n:-0} of $((NODE_COUNT - 1)) peers after 60s; see 'PEER READY' in its logs/node_$id.log." >&2
        done
        exit 1
    fi
    sleep 0.5
done
echo "Every node is connected to every peer."

echo "== Starting $CLIENT_COUNT client(s)"
for id in "${RUN_CLIENT_IDS[@]}"; do
    if (( CLIENT_COUNT == 1 )); then
        tmux_start "${CLIENT_SSH[$id]}" client \
            "${CLIENT_ENV_PREFIX}./pbft_main --config $CONFIG_PATH -r client -m remote --hosts $REMOTE_HOSTS_FILE"
    else
        tmux_start "${CLIENT_SSH[$id]}" "client$id" \
            "${CLIENT_ENV_PREFIX}./pbft_main --config $CONFIG_PATH -r client -m remote --hosts $REMOTE_HOSTS_FILE -n $id"
    fi
done

if [[ "$NETEM_DELAY" == 1 ]]; then
    sleep 1
    echo "== Delaying every node's egress to its peers by ${NETEM_DELAY_MS}ms"
    for id in "${NODE_IDS[@]}"; do
        rsh "${NODE_SSH[$id]}" "sudo -n ./scripts/netem_egress.sh up $NETEM_DELAY_MS $(peer_ips "$id")" &
    done
    wait
fi


mkdir -p "$STATE_DIR"
{
    echo "CONFIG_PATH=$CONFIG_PATH"
    echo "HOSTS_FILE=$HOSTS_FILE"
    echo "CLIENT_COUNT=$CLIENT_COUNT"
    echo "STARTED=$(date --iso-8601=seconds)"
} > "$STATE_DIR/running"
echo "Run started: $CONFIG_PATH on $NODE_COUNT nodes. Stop with: scripts/cluster/stop.sh $1"
