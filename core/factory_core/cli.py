"""Command line shared by the factory repo and every stamped adapter repo.

    simulate  run a scenario and print the event log and storage stats
    metrics   run a scenario and print the final /metrics exposition
    query     run one PromQL-subset expression and print a summary
    alerts    list which alerts fire in each scenario (fault-injection check)
    build     simulate the default scenario, measure, write the static site
    serve     build in memory and serve the dashboard + query API
    bench     print ingestion and query-latency measurements as JSON

Each command imports what it needs when it runs, so the CLI works with any
subset of the core modules present.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from .loader import load_adapter

COMMANDS = ("simulate", "metrics", "query", "alerts", "build", "serve", "bench")


def _summ(values):
    vals = [v for v in values if v is not None]
    if not vals:
        return "no data"
    return f"min={min(vals):.4g} mean={sum(vals) / len(vals):.4g} max={max(vals):.4g}"


def _clock(t):
    return f"{t // 3600:02d}:{t % 3600 // 60:02d}"


def _run(adapter, args, topology=False):
    from . import sim
    hours = getattr(args, "hours", None)
    return sim.run(adapter, args.scenario, seed=args.seed, topology=topology,
                   duration_s=int(hours * 3600) if hours else None)


def cmd_simulate(adapter, args):
    run = _run(adapter, args)
    for e in run.events:
        print(f"{_clock(e['t'])}  {e['kind']:<12} {e['text']}")
    print(json.dumps({"run": run.timing(), "tsdb": run.tsdb.stats(),
                      "dropped_by_cap": run.ingestor.dropped}, indent=2))


def cmd_metrics(adapter, args):
    run = _run(adapter, args)
    print(run.model.registry.exposition(), end="")


def cmd_query(adapter, args):
    from .promql import query_range
    run = _run(adapter, args)
    res = query_range(run.tsdb, args.expr, 0, run.end, args.step)
    print(f"tier={res['tier']} steps={len(res['timestamps'])}")
    for s in res["series"]:
        print(f"  {s['labels']}  {_summ(s['values'])}")


def cmd_alerts(adapter, args):
    from . import alerts
    names = [args.scenario] if args.scenario else list(adapter.scenarios())
    for name in names:
        args.scenario = name
        run = _run(adapter, args)
        fired = alerts.evaluate_all(adapter.alert_rules(), run.tsdb, 0, run.end)
        print(f"== {name}: {len(fired)} firing interval(s)")
        for a in fired:
            lbl = ",".join(f"{k}={v}" for k, v in a["labels"].items())
            print(f"   {a['alert']:24s} {a['start'] / 3600:6.2f}h-{a['end'] / 3600:6.2f}h  {lbl}")


def _measure(run, args):
    if getattr(args, "no_bench", False):
        return None
    from . import bench
    return bench.run_all(run)


def cmd_build(adapter, args):
    from . import export
    run = _run(adapter, args, topology=True)
    measured = _measure(run, args)
    out, data = export.build_site(run, args.out, measured)
    size = (Path(out) / "data.json").stat().st_size
    print(f"built {out}/ (data.json {size / 1e6:.2f} MB, {len(data['alerts'])} alert intervals, "
          f"scenario={run.scenario.name}, seed={run.seed})")
    if measured:
        print(json.dumps(measured, indent=2))
    return run, out


def cmd_serve(adapter, args):
    from .server import serve
    run, out = cmd_build(adapter, args)
    serve(run, out, args.port)


def cmd_bench(adapter, args):
    from . import bench
    run = _run(adapter, args)
    print(json.dumps({"run": run.timing(), "tsdb": run.tsdb.stats(), **bench.run_all(run)}, indent=2))


def main(adapter_dir, argv=None, default_out=None):
    ap = argparse.ArgumentParser(prog="run.py")
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in COMMANDS:
        p = sub.add_parser(name)
        p.add_argument("--scenario", default=None)
        p.add_argument("--seed", type=int, default=42)
        if name in ("simulate", "metrics", "query", "bench"):
            p.add_argument("--hours", type=float, default=None, help="override scenario length")
        if name in ("build", "serve"):
            p.add_argument("--out", default=default_out or "site")
            p.add_argument("--no-bench", action="store_true")
        if name == "serve":
            p.add_argument("--port", type=int, default=8000)
        if name == "query":
            p.add_argument("expr")
            p.add_argument("--step", type=int, default=600)
    args = ap.parse_args(argv)
    adapter = load_adapter(adapter_dir)
    globals()[f"cmd_{args.cmd}"](adapter, args)
    return 0
