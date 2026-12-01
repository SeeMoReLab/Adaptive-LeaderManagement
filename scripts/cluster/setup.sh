#!/usr/bin/env bash
# One-time setup of a fresh cluster for scripts/cluster/start.sh. Run it from the repo on
# the control machine after the experiment is up (cloudlab/profile.py), and again only
# after the machines are reimaged or rebooted (the governor does not survive a reboot).
#
#   scripts/cluster/setup.sh <hosts.json>
#
# On this machine first: Go, installed into /usr/local/go if none new enough for go.mod is
# found (scripts/cluster/ensure_go.sh); start.sh builds pbft_main here, so no host needs it.
#
# On every host, in parallel:
#   - ssh works, sudo -n works, the hosts-file IP is on this machine, NTP is synced
#   - tmux, rsync, pip, tc and ping are installed (apt-get if missing; without apt-get it
#     lists what is missing and fails)
#   - every host: the netem/prio/flower kernel modules netem_egress.sh needs (nodes for
#     NetworkDelay, every host for an emulated WAN)
#   - every host: the agent's Python packages (requirements.txt);
#     node hosts: RTT to every peer (ping); client hosts: RTT to every node
#   - the performance governor on every CPU, required (cpu_check.sh --fix; the previous one is saved
#     to /tmp/prev_governor), then the CPU baseline (scripts/cpu_check.sh, see the
#     cpu-baseline skill). ALLOW_NO_GOVERNOR=1 (hosts without cpufreq control, e.g. cloud
#     VMs) turns both into warnings; start.sh takes the same variable.
#
# Files it writes:
#   here (the control machine): .cluster/setup/<label>.txt, every host's output; and, only if
#     no Go new enough was found, /usr/local/go and a PATH line in ~/.profile
#   on each host: ~/pbft-setup/ (requirements.txt and cpu_check.sh, copied there; outside
#     run_dir, which start.sh wipes), /tmp/prev_governor (the governor before --fix), and the
#     agent's Python packages under ~/.local (pip --user)
#   it also changes system state that a reboot undoes: the governor; and installs packages and
#   kernel modules, which persist.
#
# Record the CPU results in notes/cpu_note.txt.
set -euo pipefail

if (( $# != 1 )); then
    if [[ "${2:-}" == --tune-tcp* ]]; then
        echo "$2 is gone: setup.sh now always applies the LAN TCP tuning; drop the flag." >&2
    fi
    echo "Usage: $0 <hosts.json>" >&2
    exit 2
fi
HOSTS_FILE="$(realpath "$1")"

LO_ADVMSS=65483
LO_INITCWND=10
SINGLE_HOST_SYSCTLS="net.ipv4.tcp_congestion_control=cubic net.ipv4.tcp_slow_start_after_idle=1 \
net.core.rmem_max=212992 net.core.wmem_max=212992 \
net.ipv4.tcp_rmem='4096 131072 6291456' net.ipv4.tcp_wmem='4096 16384 4194304' \
net.core.default_qdisc=fq_codel"
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
cd "$REPO_DIR"
mkdir -p "$STATE_DIR/setup"

# Go is needed here only: start.sh builds pbft_main on this machine and pushes the binary.
echo "== Go on this machine (the control machine)"
scripts/cluster/ensure_go.sh

setup_host() { # label host kind id
    local label="$1" host="$2" kind="$3" id="$4" ip probe peers=""
    if [[ "$kind" == node ]]; then
        ip="${NODE_IP[$id]}"
        peers="$(peer_ips "$id")"
        probe="${peers%% *}"
    else
        ip="${CLIENT_IP[$id]}"
        probe="${NODE_IP[1]}"
    fi
    # Setup files go in ~/pbft-setup, outside run_dir, which start.sh wipes.
    rsync_ssh -a requirements.txt scripts/cpu_check.sh "$host:pbft-setup/"

    rsh "$host" "
cd \"\$HOME/pbft-setup\"
echo \"== $label \$(hostname) kernel \$(uname -r)\"
sudo -n true || { echo 'FAIL: sudo -n needs a password; netem, the governor and the TCP tuning need passwordless sudo'; exit 1; }
if ! ip -o -4 addr show | awk '{print \$4}' | cut -d/ -f1 | grep -qx '$ip'; then
    echo 'FAIL: $ip from the hosts file is not an address of this machine'; exit 1
fi
echo \"ip $ip is local; NTPSynchronized=\$(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo unknown)\"
missing=''
for c in tmux rsync pip3 tc ping; do command -v \$c >/dev/null || missing=\"\$missing \$c\"; done
if [[ -n \"\$missing\" ]]; then
    if ! command -v apt-get >/dev/null; then
        echo \"FAIL: missing:\$missing. No apt-get here: install them with this system's package manager (tc is in iproute2, pip3 in python3-pip), then rerun\"
        exit 1
    fi
    echo \"installing:\$missing\"
    sudo -n apt-get update -qq
    sudo -n DEBIAN_FRONTEND=noninteractive apt-get install -y -qq tmux rsync python3-pip iproute2 iputils-ping >/dev/null
fi
# netem_egress.sh runs on every host: nodes for NetworkDelay, every host for an emulated WAN.
load_modules() { sudo -n modprobe sch_prio && sudo -n modprobe sch_netem && sudo -n modprobe cls_flower; }
if ! load_modules 2>/dev/null; then
    if ! command -v apt-get >/dev/null; then
        echo 'FAIL: the kernel modules sch_prio, sch_netem and cls_flower do not load, and there is no apt-get to install them. Install the package that ships them for this kernel (e.g. kernel-modules-extra on Fedora/RHEL), then rerun'
        exit 1
    fi
    echo 'netem modules missing; installing linux-modules-extra'
    sudo -n DEBIAN_FRONTEND=noninteractive apt-get install -y -qq \"linux-modules-extra-\$(uname -r)\" >/dev/null
    load_modules
fi
echo 'netem, prio and flower modules load'
"

    # The agent's Python packages on every host, clients too: experiment_configs/run.sh can give a
    # machine the cluster file lists as a client a node's role in a run.
    rsh "$host" "
cd \"\$HOME/pbft-setup\"
if python3 -c 'import grpc, google.protobuf, numpy, sklearn' 2>/dev/null; then
    echo 'agent Python packages present'
else
    echo 'installing the agent Python packages'
    python3 -m pip install --user -q -r requirements.txt
    python3 -c 'import grpc, google.protobuf, numpy, sklearn'
fi
"

    if [[ "$kind" == node ]]; then
        rsh "$host" "
for p in $peers; do
    echo \"rtt to \$p: \$(ping -c 20 -i 0.2 -q \$p | tail -1)\"
done
"
    else
        # Client to every node: the client's request latency includes this round trip.
        local nodes="" n
        for n in "${NODE_IDS[@]}"; do nodes="$nodes ${NODE_IP[$n]}"; done
        rsh "$host" "
for p in $nodes; do
    echo \"rtt to \$p: \$(ping -c 20 -i 0.2 -q \$p | tail -1)\"
done
"
    fi

    # Performance governor first, so the check below measures the clock the run gets.
    # Required: start.sh refuses to run on a host without it, unless ALLOW_NO_GOVERNOR=1
    # (hosts without cpufreq control, e.g. cloud VMs), where both steps only warn.
    if [[ "${ALLOW_NO_GOVERNOR:-0}" == 1 ]]; then
        rsh "$host" "bash \"\$HOME/pbft-setup/cpu_check.sh\" --fix || echo 'WARNING: could not set the performance governor; continuing (ALLOW_NO_GOVERNOR=1)'"
        rsh "$host" "bash \"\$HOME/pbft-setup/cpu_check.sh\" || echo 'WARNING: no CPU baseline (no cpufreq on this host?); continuing (ALLOW_NO_GOVERNOR=1)'"
    else
        rsh "$host" "bash \"\$HOME/pbft-setup/cpu_check.sh\" --fix || { echo 'FAIL: could not set the performance governor; runs need it on every host (ALLOW_NO_GOVERNOR=1 to run without it)'; exit 1; }"
        rsh "$host" "bash \"\$HOME/pbft-setup/cpu_check.sh\""
    fi

    rsh "$host" "
[[ -f \"\$HOME/sysctl_backup.txt\" ]] || sysctl net.core.rmem_max net.core.wmem_max net.ipv4.tcp_rmem net.ipv4.tcp_wmem \
    net.ipv4.tcp_congestion_control net.ipv4.tcp_slow_start_after_idle net.core.default_qdisc > \"\$HOME/sysctl_backup.txt\"
dev=\$(ip -o route get $probe | awk '{for (i = 1; i < NF; i++) if (\$i == \"dev\" && d == \"\") d = \$(i + 1)} END {print d}')
route=\$(ip route show dev \"\$dev\" scope link | sed -n 1p | sed -e 's/ initcwnd [0-9]*//; s/ initrwnd [0-9]*//; s/ proto [a-z0-9]*//')
[[ -n \"\$route\" ]] || { echo \"FAIL: no link route on \$dev to tune\"; exit 1; }
mtu=\$(cat /sys/class/net/\"\$dev\"/mtu)
mss=\$((mtu - 52))
segs=\$(( ($LO_INITCWND * $LO_ADVMSS + mss - 1) / mss ))
echo \"MTU \$mtu, MSS \$mss: initcwnd/initrwnd \$segs = \$((segs * mss)) B, lo's first flight is $((LO_INITCWND * LO_ADVMSS)) B\"
sudo -n ip route change \$route dev \"\$dev\" proto kernel initcwnd \$segs initrwnd \$segs
sudo -n sysctl -q -w $SINGLE_HOST_SYSCTLS
if tc qdisc show dev \"\$dev\" | awk 'NR == 1 && \$2 == \"fq\" { f = 1 } END { exit !f }'; then sudo -n tc qdisc del dev \"\$dev\" root; fi
echo \"tcp tuned on \$dev: \$(ip route show dev \"\$dev\" scope link | sed -n 1p)\"
sysctl net.ipv4.tcp_congestion_control net.ipv4.tcp_slow_start_after_idle net.ipv4.tcp_rmem net.ipv4.tcp_wmem net.core.rmem_max
tc qdisc show dev \"\$dev\" | sed -n 1p"
}

save_setup() { # label host kind id
    setup_host "$@" > >(tee "$STATE_DIR/setup/$1.txt") 2>&1
}

if each_host save_setup; then
    echo "Setup OK on every host. Outputs: $STATE_DIR/setup/. Record the CPU results in notes/cpu_note.txt."
else
    echo "Setup failed on some host; see the FAIL lines above and $STATE_DIR/setup/." >&2
    exit 1
fi
