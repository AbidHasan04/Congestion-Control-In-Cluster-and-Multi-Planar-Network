from pathlib import Path
import argparse


def generate_topology(
    output,
    servers,
    leaves,
    spines,
    server_speed,
    uplink_speed,
    delay
):
    if servers <= 0 or leaves <= 0 or spines <= 0:
        raise ValueError("Node counts must be positive")

    if servers % leaves != 0:
        raise ValueError(
            "Servers must be divisible by leaves"
        )

    links = []

    # Server-to-leaf connections
    for server in range(servers):
        leaf = servers + (server // (servers // leaves))

        links.append(
            (server, leaf, server_speed, delay, 0)
        )

    # Leaf-to-spine connections
    for leaf_index in range(leaves):
        leaf = servers + leaf_index

        for spine_index in range(spines):
            spine = servers + leaves + spine_index

            links.append(
                (leaf, spine, uplink_speed, delay, 0)
            )

    total_nodes = servers + leaves + spines
    switch_ids = list(range(servers, total_nodes))

    with open(output, "w") as f:

        f.write(
            f"{total_nodes} {len(switch_ids)} "
            f"{len(links)}\n"
        )

        f.write(
            " ".join(map(str, switch_ids)) + "\n"
        )

        for src, dst, speed, latency, error in links:
            f.write(
                f"{src} {dst} {speed}Gbps "
                f"{latency}us {error}\n"
            )

    print(f"Created: {output}")
    print(f"Servers: {servers}")
    print(f"Switches: {leaves + spines}")
    print(f"Links: {len(links)}")


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument("--output", required=True)
    parser.add_argument("--servers", type=int, required=True)
    parser.add_argument("--leaves", type=int, required=True)
    parser.add_argument("--spines", type=int, required=True)

    parser.add_argument("--server-speed", type=int, default=10)
    parser.add_argument("--uplink-speed", type=int, default=40)
    parser.add_argument("--delay", type=int, default=1)

    args = parser.parse_args()

    generate_topology(
        args.output,
        args.servers,
        args.leaves,
        args.spines,
        args.server_speed,
        args.uplink_speed,
        args.delay
    )
