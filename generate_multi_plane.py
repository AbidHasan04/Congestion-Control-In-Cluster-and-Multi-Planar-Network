import argparse


def generate_multi_plane(
    output,
    pods,
    leaves_per_pod,
    servers_per_leaf,
    planes,
    spines_per_plane,
    server_speed,
    fabric_speed,
    delay,
):
    if min(pods, leaves_per_pod, servers_per_leaf, planes, spines_per_plane) <= 0:
        raise ValueError("All counts must be positive")

    num_servers = pods * leaves_per_pod * servers_per_leaf
    num_leaves = pods * leaves_per_pod
    num_aggs = pods * planes
    num_spines = planes * spines_per_plane

    leaf_offset = num_servers
    agg_offset = leaf_offset + num_leaves
    spine_offset = agg_offset + num_aggs

    total_nodes = spine_offset + num_spines
    switch_ids = list(range(leaf_offset, total_nodes))

    links = []

    # 1. Server <-> Leaf
    for pod in range(pods):
        for leaf_in_pod in range(leaves_per_pod):
            global_leaf = pod * leaves_per_pod + leaf_in_pod
            leaf_id = leaf_offset + global_leaf
            for s in range(servers_per_leaf):
                server_id = global_leaf * servers_per_leaf + s
                links.append((server_id, leaf_id, server_speed, delay, 0))

    # 2. Leaf <-> Agg (within each Pod, across all Planes)
    for pod in range(pods):
        for leaf_in_pod in range(leaves_per_pod):
            leaf_id = leaf_offset + pod * leaves_per_pod + leaf_in_pod
            for plane in range(planes):
                agg_id = agg_offset + pod * planes + plane
                links.append((leaf_id, agg_id, fabric_speed, delay, 0))

    # 3. Agg(pod, plane) <-> Spine(plane, spine_idx)
    for pod in range(pods):
        for plane in range(planes):
            agg_id = agg_offset + pod * planes + plane
            for sp in range(spines_per_plane):
                spine_id = spine_offset + plane * spines_per_plane + sp
                links.append((agg_id, spine_id, fabric_speed, delay, 0))

    with open(output, "w") as f:
        f.write(f"{total_nodes} {len(switch_ids)} {len(links)}\n")
        f.write(" ".join(map(str, switch_ids)) + "\n")
        for src, dst, speed, latency, error in links:
            f.write(f"{src} {dst} {speed}Gbps {latency}us {error}\n")

    print(f"Created: {output}")
    print(f"Servers: {num_servers} ({pods} pods x {leaves_per_pod} leaves x {servers_per_leaf} servers)")
    print(f"Switches: {len(switch_ids)} ({num_leaves} leaves, {num_aggs} aggs, {num_spines} spines)")
    print(f"Planes: {planes} ({spines_per_plane} spines/plane)")
    print(f"Links: {len(links)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--pods", type=int, default=4)
    parser.add_argument("--leaves-per-pod", type=int, default=4)
    parser.add_argument("--servers-per-leaf", type=int, default=8)
    parser.add_argument("--planes", type=int, default=4)
    parser.add_argument("--spines-per-plane", type=int, default=4)
    parser.add_argument("--server-speed", type=int, default=100)
    parser.add_argument("--fabric-speed", type=int, default=100)
    parser.add_argument("--delay", type=int, default=1)
    args = parser.parse_args()

    generate_multi_plane(
        args.output,
        args.pods,
        args.leaves_per_pod,
        args.servers_per_leaf,
        args.planes,
        args.spines_per_plane,
        args.server_speed,
        args.fabric_speed,
        args.delay,
    )
