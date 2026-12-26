#!/usr/bin/env python3
"""
Automated experiment runner for ns-3 HPCC inside Docker.
Runs:
  1. Baseline comparison:
       {uni_cluster, multi_plane} x {dcqcn, timely, hpcc} x
       {allreduce, many_to_one, background, background_incast}
  2. Tuning sweeps (on uni_cluster and multi_plane):
       - DCQCN: ECN thresholds (tight / default / loose) & rate recovery (slow / default / fast)
       - TIMELY: EWMA gain & AI recovery speed (conservative / default / aggressive)
       - HPCC: U_TARGET (0.90 / 0.95 / 0.98) & FAST_REACT (0 / 1)
"""

import argparse
import concurrent.futures
import json
import os
import subprocess
import time

PROJ_DIR = "/root/congestion-project"
SIM_DIR = "/ns-3-dev/High-Precision-Congestion-Control/simulation"


CONFIG_TEMPLATE = """ENABLE_QCN 1
USE_DYNAMIC_PFC_THRESHOLD 1

PACKET_PAYLOAD_SIZE 1000

TOPOLOGY_FILE {topo_file}
FLOW_FILE {flow_file}
TRACE_FILE {trace_file}
TRACE_OUTPUT_FILE {trace_out}
FCT_OUTPUT_FILE {fct_out}
PFC_OUTPUT_FILE {pfc_out}

SIMULATOR_STOP_TIME {stop_time}

CC_MODE {cc_mode}
ALPHA_RESUME_INTERVAL {t_alpha}
RATE_DECREASE_INTERVAL {t_dec}
CLAMP_TARGET_RATE 0
RP_TIMER {t_inc}
EWMA_GAIN {ewma_gain}
FAST_RECOVERY_TIMES {fast_rec}
RATE_AI {ai}Mb/s
RATE_HAI {hai}Mb/s
MIN_RATE 100Mb/s
DCTCP_RATE_AI 1000Mb/s

ERROR_RATE_PER_LINK 0.0000
L2_CHUNK_SIZE 4000
L2_ACK_INTERVAL 1
L2_BACK_TO_ZERO 0

HAS_WIN {has_win}
GLOBAL_T 1
VAR_WIN {var_win}
FAST_REACT {fast_react}
U_TARGET {u_target}
MI_THRESH {mi_thresh}
INT_MULTI {int_multi}
MULTI_RATE 0
SAMPLE_FEEDBACK 0
PINT_LOG_BASE 1.05
PINT_PROB 1.0

RATE_BOUND 1
ACK_HIGH_PRIO {ack_prio}
LINK_DOWN 0 0 0
ENABLE_TRACE 0

KMAX_MAP {kmax_map}
KMIN_MAP {kmin_map}
PMAX_MAP {pmax_map}
BUFFER_SIZE {buffer_size}
QLEN_MON_FILE {qlen_out}
QLEN_MON_START 2000000000
QLEN_MON_END 2100000000
"""


def find_ns3_binary():
    """Find compiled scratch/third binary under SIM_DIR/build to allow parallel runs."""
    build_root = os.path.join(SIM_DIR, "build")
    for root, _dirs, files in os.walk(build_root):
        if "third" in files:
            candidate = os.path.join(root, "third")
            if os.access(candidate, os.X_OK):
                return candidate, build_root
    raise FileNotFoundError(
        f"Compiled 'third' binary not found under {build_root}. Run './waf build' first."
    )


def ensure_workloads():
    """Generate all required workloads for uni_cluster and multi_plane."""
    gen_script = os.path.join(PROJ_DIR, "generate_workloads.py")
    wl_dir = os.path.join(PROJ_DIR, "workloads")
    os.makedirs(wl_dir, exist_ok=True)

    specs = [
        # --- University Cluster (32 servers, 10G access / 25G uplink) ---
        ("uni_cluster", "allreduce", [
            "--topo", os.path.join(PROJ_DIR, "topologies/uni_cluster.txt"),
            "--pattern", "allreduce",
            "--ar-rounds", "6", "--ar-chunk-bytes", "1000000", "--ar-gap", "0.005",
            "--output", os.path.join(wl_dir, "uni_allreduce.txt"),
        ]),
        ("uni_cluster", "many_to_one", [
            "--topo", os.path.join(PROJ_DIR, "topologies/uni_cluster.txt"),
            "--pattern", "many_to_one",
            "--incast-fanin", "16", "--incast-bytes", "512000",
            "--incast-bursts", "5", "--incast-gap", "0.015",
            "--output", os.path.join(wl_dir, "uni_many_to_one.txt"),
        ]),
        ("uni_cluster", "background", [
            "--topo", os.path.join(PROJ_DIR, "topologies/uni_cluster.txt"),
            "--pattern", "background",
            "--duration", "0.05", "--load", "0.5",
            "--output", os.path.join(wl_dir, "uni_background.txt"),
        ]),
        ("uni_cluster", "background_incast", [
            "--topo", os.path.join(PROJ_DIR, "topologies/uni_cluster.txt"),
            "--pattern", "background_incast",
            "--duration", "0.05", "--load", "0.4",
            "--incast-fanin", "16", "--incast-bytes", "256000",
            "--incast-bursts", "4", "--incast-gap", "0.012",
            "--output", os.path.join(wl_dir, "uni_background_incast.txt"),
        ]),

        # --- Multi-Plane Network (128 servers, 100G throughout) ---
        ("multi_plane", "allreduce", [
            "--topo", os.path.join(PROJ_DIR, "topologies/multi_plane.txt"),
            "--pattern", "allreduce",
            "--ar-rounds", "6", "--ar-chunk-bytes", "1000000", "--ar-gap", "0.005",
            "--output", os.path.join(wl_dir, "mp_allreduce.txt"),
        ]),
        ("multi_plane", "many_to_one", [
            "--topo", os.path.join(PROJ_DIR, "topologies/multi_plane.txt"),
            "--pattern", "many_to_one",
            "--incast-fanin", "32", "--incast-bytes", "512000",
            "--incast-bursts", "5", "--incast-gap", "0.015",
            "--output", os.path.join(wl_dir, "mp_many_to_one.txt"),
        ]),
        ("multi_plane", "background", [
            "--topo", os.path.join(PROJ_DIR, "topologies/multi_plane.txt"),
            "--pattern", "background",
            "--duration", "0.015", "--load", "0.5",
            "--output", os.path.join(wl_dir, "mp_background.txt"),
        ]),
        ("multi_plane", "background_incast", [
            "--topo", os.path.join(PROJ_DIR, "topologies/multi_plane.txt"),
            "--pattern", "background_incast",
            "--duration", "0.015", "--load", "0.4",
            "--incast-fanin", "32", "--incast-bytes", "512000",
            "--incast-bursts", "2", "--incast-gap", "0.006",
            "--output", os.path.join(wl_dir, "mp_background_incast.txt"),
        ]),
    ]

    workload_map = {}
    for topo_name, pattern, cli_args in specs:
        out_path = cli_args[-1]
        if not os.path.exists(out_path):
            subprocess.run(["python3", gen_script] + cli_args, check=True)
        workload_map[(topo_name, pattern)] = out_path
    return workload_map


def ecn_maps(scale=1.0):
    """ECN Kmin/Kmax/Pmax maps covering 10G, 25G, 40G, 50G, 100G."""
    rates = [
        (10000000000, 40, 160),
        (25000000000, 100, 400),
        (40000000000, 160, 640),
        (50000000000, 200, 800),
        (100000000000, 400, 1600),
    ]
    kmin = "5 " + " ".join(f"{r} {max(5, int(k0 * scale))}" for r, k0, _ in rates)
    kmax = "5 " + " ".join(f"{r} {max(10, int(k1 * scale))}" for r, _, k1 in rates)
    pmax = "5 " + " ".join(f"{r} 0.2" for r, _, _ in rates)
    return kmin, kmax, pmax


def cc_defaults(cc_name, bw_gbps, overrides=None):
    """Return algorithm parameters aligned with simulation/run.py."""
    kmin, kmax, pmax = ecn_maps(1.0)
    params = {
        "t_alpha": 1,
        "t_dec": 4,
        "t_inc": 300,
        "ewma_gain": 0.00390625,
        "fast_rec": 1,
        "u_target": 0.95,
        "mi_thresh": 0,
        "kmin_map": kmin,
        "kmax_map": kmax,
        "pmax_map": pmax,
    }
    if cc_name == "dcqcn":
        params.update({
            "cc_mode": 1,
            "ai": max(2, int(5 * bw_gbps / 25)),
            "hai": max(10, int(50 * bw_gbps / 25)),
            "has_win": 0,
            "var_win": 0,
            "fast_react": 0,
            "int_multi": 1,
            "ack_prio": 1,
        })
    elif cc_name == "timely":
        params.update({
            "cc_mode": 7,
            "ai": max(5, int(10 * bw_gbps / 10)),
            "hai": max(25, int(50 * bw_gbps / 10)),
            "has_win": 0,
            "var_win": 0,
            "fast_react": 0,
            "int_multi": 1,
            "ack_prio": 1,
        })
    elif cc_name == "hpcc":
        params.update({
            "cc_mode": 3,
            "ai": max(4, int(10 * bw_gbps / 25)),
            "hai": max(4, int(10 * bw_gbps / 25)),
            "has_win": 1,
            "var_win": 1,
            "fast_react": 1,
            "int_multi": max(1, int(bw_gbps // 25)),
            "ack_prio": 0,
        })
    else:
        raise ValueError(f"Unknown CC: {cc_name}")

    if overrides:
        params.update(overrides)
    return params


def build_experiment_list(suite):
    """Build list of experiment dicts."""
    topo_cfg = {
        "uni_cluster": {
            "path": os.path.join(PROJ_DIR, "topologies/uni_cluster.txt"),
            "bw": 10,
            "buffer_size": 6,     # 6 MB ToR shared buffer (exposes PFC under incast)
            "stop_time": "2.40",
        },
        "multi_plane": {
            "path": os.path.join(PROJ_DIR, "topologies/multi_plane.txt"),
            "bw": 100,
            "buffer_size": 16,    # 16 MB ToR shared buffer
            "stop_time": "2.30",
        },
    }

    exps = []

    # 1. Baseline suite: 2 topologies x 3 CC methods x 4 workloads = 24 runs
    if suite in ("baseline", "all"):
        for topo_name in ("uni_cluster", "multi_plane"):
            for pattern in ("allreduce", "many_to_one", "background", "background_incast"):
                for cc in ("dcqcn", "timely", "hpcc"):
                    exps.append({
                        "run_id": f"base__{topo_name}__{pattern}__{cc}",
                        "group": "baseline",
                        "topo": topo_name,
                        "pattern": pattern,
                        "cc": cc,
                        "label": "default",
                        "topo_info": topo_cfg[topo_name],
                        "overrides": {},
                    })

    # 2. Tuning sweeps (focused on many_to_one & background_incast where queues/FCT/PFC diverge most)
    if suite in ("tuning", "all"):
        for topo_name in ("uni_cluster", "multi_plane"):
            bw = topo_cfg[topo_name]["bw"]

            # DCQCN ECN threshold sweep
            for ecn_label, scale in [("ecn_tight", 0.5), ("ecn_loose", 2.0)]:
                kmin, kmax, pmax = ecn_maps(scale)
                for pat in ("many_to_one", "background_incast"):
                    exps.append({
                        "run_id": f"tune__{topo_name}__{pat}__dcqcn__{ecn_label}",
                        "group": "tune_dcqcn_ecn",
                        "topo": topo_name,
                        "pattern": pat,
                        "cc": "dcqcn",
                        "label": ecn_label,
                        "topo_info": topo_cfg[topo_name],
                        "overrides": {"kmin_map": kmin, "kmax_map": kmax, "pmax_map": pmax},
                    })

            # DCQCN rate recovery speed sweep
            dcqcn_recovery = [
                ("rec_paper_slow", {"t_alpha": 50, "t_dec": 50, "t_inc": 55}),
                ("rec_fast", {
                    "t_inc": 55,
                    "ai": max(10, int(25 * bw / 25)),
                    "hai": max(40, int(100 * bw / 25)),
                }),
            ]
            for rec_label, ov in dcqcn_recovery:
                for pat in ("many_to_one", "background_incast"):
                    exps.append({
                        "run_id": f"tune__{topo_name}__{pat}__dcqcn__{rec_label}",
                        "group": "tune_dcqcn_recovery",
                        "topo": topo_name,
                        "pattern": pat,
                        "cc": "dcqcn",
                        "label": rec_label,
                        "topo_info": topo_cfg[topo_name],
                        "overrides": ov,
                    })

            # TIMELY EWMA / AI sweep
            timely_sweeps = [
                ("conservative", {"ewma_gain": 0.00390625, "ai": max(2, int(5 * bw / 10))}),
                ("aggressive", {"ewma_gain": 0.015625, "ai": max(20, int(40 * bw / 10))}),
            ]
            for t_label, ov in timely_sweeps:
                for pat in ("many_to_one", "background_incast"):
                    exps.append({
                        "run_id": f"tune__{topo_name}__{pat}__timely__{t_label}",
                        "group": "tune_timely",
                        "topo": topo_name,
                        "pattern": pat,
                        "cc": "timely",
                        "label": t_label,
                        "topo_info": topo_cfg[topo_name],
                        "overrides": ov,
                    })

            # HPCC U_TARGET & FAST_REACT sweep
            hpcc_sweeps = [
                ("u90", {"u_target": 0.90, "fast_react": 1}),
                ("u98", {"u_target": 0.98, "fast_react": 1}),
                ("no_fast_react", {"u_target": 0.95, "fast_react": 0}),
            ]
            for h_label, ov in hpcc_sweeps:
                for pat in ("many_to_one", "background_incast"):
                    exps.append({
                        "run_id": f"tune__{topo_name}__{pat}__hpcc__{h_label}",
                        "group": "tune_hpcc",
                        "topo": topo_name,
                        "pattern": pat,
                        "cc": "hpcc",
                        "label": h_label,
                        "topo_info": topo_cfg[topo_name],
                        "overrides": ov,
                    })

    return exps


def run_one(exp, workload_map, binary_path, build_root, skip_existing=True):
    run_id = exp["run_id"]
    out_dir = os.path.join(PROJ_DIR, "results", run_id)
    os.makedirs(out_dir, exist_ok=True)
    fct_out = os.path.join(out_dir, "fct.txt")
    pfc_out = os.path.join(out_dir, "pfc.txt")
    qlen_out = os.path.join(out_dir, "qlen.txt")
    trace_out = os.path.join(out_dir, "mix.tr")
    log_path = os.path.join(out_dir, "sim.log")

    if skip_existing and os.path.exists(fct_out) and os.path.getsize(fct_out) > 0:
        return run_id, 0, 0.0, True

    trace_dummy = os.path.join(PROJ_DIR, "configs", "empty_trace.txt")
    os.makedirs(os.path.dirname(trace_dummy), exist_ok=True)
    if not os.path.exists(trace_dummy):
        with open(trace_dummy, "w") as f:
            f.write("0\n")

    info = exp["topo_info"]
    params = cc_defaults(exp["cc"], info["bw"], exp["overrides"])
    cfg_text = CONFIG_TEMPLATE.format(
        topo_file=info["path"],
        flow_file=workload_map[(exp["topo"], exp["pattern"])],
        trace_file=trace_dummy,
        trace_out=trace_out,
        fct_out=fct_out,
        pfc_out=pfc_out,
        qlen_out=qlen_out,
        stop_time=info["stop_time"],
        buffer_size=info["buffer_size"],
        **params,
    )

    cfg_path = os.path.join(PROJ_DIR, "configs", f"{run_id}.txt")
    with open(cfg_path, "w") as f:
        f.write(cfg_text)

    env = os.environ.copy()
    ld_paths = [build_root, os.path.join(build_root, "lib")]
    if env.get("LD_LIBRARY_PATH"):
        ld_paths.append(env["LD_LIBRARY_PATH"])
    env["LD_LIBRARY_PATH"] = ":".join(ld_paths)

    t0 = time.time()
    proc = subprocess.run(
        [binary_path, cfg_path],
        cwd=SIM_DIR,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    elapsed = time.time() - t0
    with open(log_path, "w") as f:
        f.write(proc.stdout)

    return run_id, proc.returncode, elapsed, False


def main():
    parser = argparse.ArgumentParser(description="Run HPCC ns-3 experiment suite.")
    parser.add_argument(
        "--suite",
        choices=["baseline", "tuning", "all"],
        default="all",
        help="Which experiment set to run (default: all)",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=max(1, min(4, os.cpu_count() or 2)),
        help="Parallel worker processes",
    )
    parser.add_argument(
        "--force", action="store_true", help="Rerun even if fct.txt already exists"
    )
    args = parser.parse_args()

    binary_path, build_root = find_ns3_binary()
    print(f"Using ns-3 binary: {binary_path}")

    workload_map = ensure_workloads()
    exps = build_experiment_list(args.suite)
    print(f"Prepared {len(exps)} experiments (jobs={args.jobs}).")

    manifest_path = os.path.join(PROJ_DIR, "results", "manifest.json")
    os.makedirs(os.path.dirname(manifest_path), exist_ok=True)
    with open(manifest_path, "w") as f:
        json.dump(exps, f, indent=2)

    completed = 0
    failed = 0
    with concurrent.futures.ProcessPoolExecutor(max_workers=args.jobs) as pool:
        futs = [
            pool.submit(
                run_one, exp, workload_map, binary_path, build_root, not args.force
            )
            for exp in exps
        ]
        for fut in concurrent.futures.as_completed(futs):
            run_id, rc, elapsed, skipped = fut.result()
            completed += 1
            tag = "SKIP" if skipped else ("OK" if rc == 0 else f"ERR({rc})")
            if rc != 0:
                failed += 1
            print(f"[{completed:2d}/{len(exps)}] {tag:6s} {elapsed:6.1f}s  {run_id}")

    print(f"Done. Total={len(exps)}, Failed={failed}. Manifest={manifest_path}")


if __name__ == "__main__":
    main()
