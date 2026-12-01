#!/usr/bin/env python3
"""On CloudLab, with or without cloudlab/profile.py and from whichever machine you log in to:
write the cluster file (every machine of the experiment) and give this machine passwordless ssh to
every host. Run it from the repo on the machine you will run experiments from:

    scripts/cluster/cloudlab_bootstrap.py -o hosts.cluster.json

1. The cluster file. `geni-get manifest` lists every machine with its experiment-LAN address.
   - client 1 is this machine: experiment_configs/run.sh (and start.sh) run here;
   - every other machine is a node, in IP order (10.10.1.1, .2, ...), whatever its name.
   That is the only mapping. experiment_configs/run.sh cuts each run's nodes and clients from it
   (nodes 1..n from the front, client 2 from the next machine, the WAN layout where needed) and
   refuses a batch the cluster is too small for: 8 machines run the LAN experiments and mini, 9 the
   WAN ones, 14 scalability. The file is written by make_hosts.py, with the IPs as ssh names.
   Every machine needs an address on one experiment LAN. Machines of different hardware types are
   allowed, with a warning. xl170 is the type the paper's runs used; any single type works, with
   different absolute numbers.
2. ssh. CloudLab installs one key per experiment for root on every machine (`geni-get key`,
   root's ~/.ssh/id_rsa). Through it, this machine's own key (~/.ssh/id_ed25519, created if
   missing) goes into your ~/.ssh/authorized_keys2 on every host, itself included. That file,
   not authorized_keys, which CloudLab regenerates. Then every host is checked with the
   options start.sh uses (no agent). No laptop key forwarding is needed.

--no-ssh skips step 2; --manifest FILE reads a saved manifest instead of geni-get.
"""

import argparse
import getpass
import ipaddress
import os
import re
import shlex
import subprocess
import sys
import xml.etree.ElementTree as ET

NS = "{http://www.geni.net/resources/rspec/3}"
HERE = os.path.dirname(os.path.abspath(__file__))
# The options start.sh and stop.sh use (common.sh SSH_OPTS).
USER_SSH = ["ssh", "-o", "BatchMode=yes", "-o", "StrictHostKeyChecking=accept-new",
            "-o", "ConnectTimeout=10", "-o", "IdentityAgent=none"]
ROOT_KEY = "/root/.ssh/id_rsa"


def fail(msg):
    print(f"Error: {msg}", file=sys.stderr)
    sys.exit(1)


def natural(name):
    return [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", name)]


def read_manifest(path):
    if path:
        with open(path) as f:
            return f.read()
    try:
        return subprocess.run(["geni-get", "manifest"], check=True, capture_output=True, text=True).stdout
    except (OSError, subprocess.CalledProcessError) as e:
        fail(f"geni-get manifest failed ({e}); is this a CloudLab machine?")


def machines(xml_text):
    """{client_id: (hardware type, {interface client_id: ip})} and the links' interface sets."""
    root = ET.fromstring(xml_text)
    hosts = {}
    for node in root.iter(NS + "node"):
        name = node.get("client_id")
        hw = node.find(NS + "hardware_type")
        ifaces = {}
        for iface in node.iter(NS + "interface"):
            ip = iface.find(NS + "ip")
            if ip is not None and ip.get("address"):
                ifaces[iface.get("client_id")] = ip.get("address")
        hosts[name] = (hw.get("name") if hw is not None else "?", ifaces)
    links = [{r.get("client_id") for r in link.iter(NS + "interface_ref")} for link in root.iter(NS + "link")]
    return hosts, links


def lan_ips(hosts, links):
    """One IP per machine, on the one link that reaches every machine."""
    for members in links:
        ips = {}
        for name, (_, ifaces) in hosts.items():
            mine = [ip for iface, ip in ifaces.items() if iface in members]
            if len(mine) != 1:
                break
            ips[name] = mine[0]
        else:
            return ips
    fail("no single experiment LAN with an address on every machine; put all machines on one LAN")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("-o", "--output", required=True, help="cluster file to write (replaced if it exists)")
    p.add_argument("--no-ssh", action="store_true", help="only write the hosts file")
    p.add_argument("--manifest", help="read this manifest file instead of running geni-get manifest")
    p.add_argument("--self", dest="self_name", help="this machine's name (default: geni-get client_id)")
    a = p.parse_args()

    hosts, links = machines(read_manifest(a.manifest))
    if not hosts:
        fail("the manifest lists no machines")
    types = {hw for hw, _ in hosts.values()}
    if len(types) != 1:
        print("Warning: mixed hardware types (" + ", ".join(f"{n}={hosts[n][0]}" for n in sorted(hosts, key=natural))
              + "). Results may not match the paper's.", file=sys.stderr)
    ips = lan_ips(hosts, links)

    me = a.self_name
    if not me:
        try:
            me = subprocess.run(["geni-get", "client_id"], check=True, capture_output=True, text=True).stdout.strip()
        except (OSError, subprocess.CalledProcessError) as e:
            fail(f"geni-get client_id failed ({e}); pass --self <this machine's name>")
    if me not in hosts:
        fail(f"this machine ({me}) is not in the manifest")

    # The one mapping: client 1 is this machine, every other machine a node, in IP order.
    nodes = sorted((n for n in hosts if n != me), key=lambda n: ipaddress.ip_address(ips[n]))
    clients = [me]
    if len(nodes) < 4:
        fail(f"{len(hosts)} machines: PBFT needs at least 4 nodes besides this machine")

    hw = types.pop() if len(types) == 1 else "mixed types"
    print(f"{len(hosts)} machines, {'all ' + hw if hw != 'mixed types' else hw}: client 1 is this machine, every other machine a node "
          f"in IP order")
    for i, n in enumerate(nodes, 1):
        print(f"  node {i:<2}  {n:<12} {ips[n]}")
    print(f"  client 1  {me:<12} {ips[me]}  (this machine)")
    fits = [(8, "the LAN experiments and mini"), (9, "the WAN experiments"), (14, "scalability")]
    ok = [what for need, what in fits if len(hosts) >= need]
    short = [f"{what} ({need})" for need, what in fits if len(hosts) < need]
    enough = ", ".join(ok) or "none of the paper's batches (they need 8 or more)"
    print(f"  enough for: {enough}" + (f"; too few for: {', '.join(short)}" if short else ""))

    cmd = [sys.executable, os.path.join(HERE, "make_hosts.py"), "-o", a.output,
           "--nodes", ",".join(ips[n] for n in nodes), "--clients", ",".join(ips[n] for n in clients)]
    cmd.append("--force")  # the cluster file is rewritten each time: run it again any time
    sys.stdout.flush()
    if subprocess.run(cmd).returncode != 0:
        sys.exit(1)
    if a.no_ssh:
        return

    user = getpass.getuser()
    key = os.path.expanduser("~/.ssh/id_ed25519")
    if not os.path.exists(key):
        os.makedirs(os.path.dirname(key), mode=0o700, exist_ok=True)
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key], check=True)
        print(f"created {key}")
    with open(key + ".pub") as f:
        pub = f.read().strip()

    # As root on each host, with the experiment key: add pub to the user's authorized_keys2.
    remote = f"""set -eu
u={shlex.quote(user)}; pub={shlex.quote(pub)}
h=$(getent passwd "$u" | cut -d: -f6); [ -n "$h" ] || {{ echo "no user $u"; exit 1; }}
install -d -m 700 -o "$u" -g "$(id -gn "$u")" "$h/.ssh"
f="$h/.ssh/authorized_keys2"
grep -qxF "$pub" "$f" 2>/dev/null || echo "$pub" >> "$f"
chown "$u:$(id -gn "$u")" "$f"; chmod 600 "$f"
"""
    targets = [(n, ips[n]) for n in nodes + clients]
    bad = []
    for n, ip in targets:
        r = subprocess.run(["sudo", "-n", "ssh", "-i", ROOT_KEY, "-o", "BatchMode=yes",
                            "-o", "StrictHostKeyChecking=accept-new", "-o", "ConnectTimeout=10",
                            f"root@{ip}", "sh", "-c", shlex.quote(remote)],
                           capture_output=True, text=True)
        if r.returncode != 0:
            bad.append(f"{n} ({ip}): key install as root failed: {(r.stderr or r.stdout).strip()}")
    for n, ip in targets:
        r = subprocess.run(USER_SSH + [ip, "hostname"], capture_output=True, text=True)
        if r.returncode != 0:
            bad.append(f"{n} ({ip}): ssh as {user} failed: {r.stderr.strip()}")
    if bad:
        fail("ssh setup failed on some hosts:\n  " + "\n  ".join(bad))
    print(f"ssh as {user} with {key} works to all {len(targets)} hosts (no agent). Next: "
          f"scripts/cluster/setup.sh {a.output}")


if __name__ == "__main__":
    main()
