#!/usr/bin/env python3
"""Write a hosts file for scripts/cluster/*.sh and pbft_main -m remote --hosts.

CloudLab (cloudlab/profile.py: node i is 10.10.1.i named nodeI, client k is 10.10.1.(n+k)
named client, client2, ...):

    scripts/cluster/make_hosts.py --cloudlab 7 1 -o hosts.lan.json
    scripts/cluster/make_hosts.py --cloudlab 7 2 --wan far12 -o hosts.wan.json

Any other cluster: the experiment-network IP of every node and client, in id order, and
optionally the name each is reached by over ssh (default: the IP):

    scripts/cluster/make_hosts.py --nodes 192.168.5.11,192.168.5.12,... \\
        --clients 192.168.5.20,192.168.5.21 --wan far12 -o hosts.wan.json
    scripts/cluster/make_hosts.py --nodes ... --node-ssh n1,n2,... --clients ... --client-ssh c1

--wan adds the emulated-WAN block. far12 is the paper's
5+2 WAN: nodes 1 and 2 far, the rest near, 24 ms one way; with two clients client 1 is near
and client 2 far. far67 puts nodes 6 and 7 far instead. --wan-delay-ms changes the delay.
"""

import argparse
import ipaddress
import json
import os
import sys

WAN_FAR_NODES = {"far12": [1, 2], "far67": [6, 7]}


def split(s):
    return [x.strip() for x in s.split(",") if x.strip()] if s else []


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--cloudlab", nargs=2, type=int, metavar=("NODES", "CLIENTS"),
                   help="cloudlab/profile.py's addresses and names for this many nodes and clients")
    p.add_argument("--nodes", help="node IPs, comma-separated, node 1 first")
    p.add_argument("--clients", help="client IPs, comma-separated, client 1 first")
    p.add_argument("--node-ssh", help="ssh names of the nodes, same order (default: the IPs)")
    p.add_argument("--client-ssh", help="ssh names of the clients, same order (default: the IPs)")
    p.add_argument("--wan", choices=sorted(WAN_FAR_NODES), help="add an emulated-WAN block")
    p.add_argument("--wan-delay-ms", type=int, default=24, help="one-way near-far delay (default 24)")
    p.add_argument("--run-dir", default="pbft-run", help="run directory below $HOME on every host")
    p.add_argument("-o", "--output", required=True, help="hosts file to write")
    p.add_argument("--force", action="store_true", help="overwrite an existing output file")
    a = p.parse_args()

    def fail(msg):
        print(f"Error: {msg}", file=sys.stderr)
        sys.exit(2)

    if a.cloudlab:
        if a.nodes or a.clients or a.node_ssh or a.client_ssh:
            fail("--cloudlab sets every address and name; don't combine it with --nodes/--clients/--*-ssh")
        n, c = a.cloudlab
        if n < 1 or c < 1 or n + c > 254:
            fail("--cloudlab wants at least 1 node and 1 client, at most 254 hosts")
        node_ips = [f"10.10.1.{i}" for i in range(1, n + 1)]
        client_ips = [f"10.10.1.{n + k}" for k in range(1, c + 1)]
        node_ssh = [f"node{i}" for i in range(1, n + 1)]
        client_ssh = ["client" if k == 1 else f"client{k}" for k in range(1, c + 1)]
    else:
        node_ips, client_ips = split(a.nodes), split(a.clients)
        if not node_ips or not client_ips:
            fail("give --cloudlab NODES CLIENTS, or both --nodes and --clients")
        node_ssh = split(a.node_ssh) or node_ips
        client_ssh = split(a.client_ssh) or client_ips
        if len(node_ssh) != len(node_ips):
            fail(f"--node-ssh has {len(node_ssh)} names for {len(node_ips)} nodes")
        if len(client_ssh) != len(client_ips):
            fail(f"--client-ssh has {len(client_ssh)} names for {len(client_ips)} clients")

    if len(node_ips) < 4:
        fail(f"{len(node_ips)} nodes; PBFT needs at least 4 (n = 3f + 1)")
    for ip in node_ips + client_ips:
        try:
            ipaddress.IPv4Address(ip)
        except ValueError:
            fail(f"{ip!r} is not an IPv4 address")
    seen = set()
    for ip in node_ips + client_ips:
        if ip in seen:
            # One host per process: the netem filters and per-host egress delays are per IP.
            fail(f"{ip} appears twice; every node and client needs its own machine and IP")
        seen.add(ip)

    hosts = {
        "run_dir": a.run_dir,
        "nodes": {str(i): {"ip": ip, "ssh": s} for i, (ip, s) in enumerate(zip(node_ips, node_ssh), 1)},
        "clients": {str(k): {"ip": ip, "ssh": s} for k, (ip, s) in enumerate(zip(client_ips, client_ssh), 1)},
    }
    if a.wan:
        far = WAN_FAR_NODES[a.wan]
        if max(far) > len(node_ips):
            fail(f"--wan {a.wan} puts nodes {far} far, but there are only {len(node_ips)} nodes")
        if len(client_ips) > 2:
            fail("--wan presets place one or two clients (client 1 near, client 2 far)")
        if a.wan_delay_ms < 0:
            fail("--wan-delay-ms must be >= 0")
        near = [i for i in range(1, len(node_ips) + 1) if i not in far]
        sites = {"near": {"nodes": near, "clients": [1]}, "far": {"nodes": far}}
        if len(client_ips) == 2:
            sites["far"]["clients"] = [2]
        hosts["wan"] = {"sites": sites, "one_way_ms": {"near-far": a.wan_delay_ms}}

    if os.path.exists(a.output) and not a.force:
        fail(f"{a.output} exists; pass --force to overwrite it")
    with open(a.output, "w") as f:
        json.dump(hosts, f, indent=2)
        f.write("\n")
    wan = f", emulated WAN {a.wan} ({a.wan_delay_ms} ms one way)" if a.wan else ""
    print(f"wrote {a.output}: {len(node_ips)} nodes, {len(client_ips)} clients{wan}")


if __name__ == "__main__":
    main()
