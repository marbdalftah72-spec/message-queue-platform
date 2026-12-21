"""Human- and machine-readable broker reports (text / Markdown / JSON)."""
import json

from .dead_letter import DeadLetterManager
from .utils import human_bytes


def build_report(engine, at=None):
    stats = engine.stats(at=at)
    return {"totals": stats["totals"], "queues": stats["queues"],
            "exchanges": stats["exchanges"], "bindings": stats["bindings"],
            "metrics": stats["metrics"],
            "dead_letters": DeadLetterManager(engine).summary()}


def report_json(engine, at=None, indent=2):
    return json.dumps(build_report(engine, at=at), indent=indent,
                      ensure_ascii=False, sort_keys=True)


def report_text(engine, at=None):
    r = build_report(engine, at=at)
    t, m = r["totals"], r["metrics"]
    lines = [
        "Message Queue Platform - broker report",
        "=" * 44,
        f"queues={t['queues']} exchanges={t['exchanges']} "
        f"bindings={t['bindings']}",
        f"depth={t['depth']} ready={t['ready']} in_flight={t['in_flight']} "
        f"dead={t['dead']} bytes={human_bytes(t['bytes'])}",
        "",
        "Queues:",
    ]
    for q in r["queues"]:
        lines.append(
            f"  {q['name']:<28} ready={q['ready']:<5} "
            f"scheduled={q['scheduled']:<5} in_flight={q['in_flight']:<5} "
            f"dead={q['dead']:<4} {human_bytes(q['bytes'])}")
    if not r["queues"]:
        lines.append("  (none)")
    lines += ["", "Counters:"]
    for name, value in sorted(m["counters"].items()):
        lines.append(f"  {name:<16} {value}")
    lat = m["latency_seconds"]
    lines += ["",
              f"Latency p50={lat['p50']}s p95={lat['p95']}s p99={lat['p99']}s "
              f"({lat['samples']} samples)",
              f"Dead letters: {r['dead_letters']['total']} "
              f"{r['dead_letters']['by_reason']}"]
    return "\n".join(lines)


def report_markdown(engine, at=None):
    r = build_report(engine, at=at)
    t = r["totals"]
    lines = ["# Broker report", "",
             f"- Queues: **{t['queues']}**  Exchanges: **{t['exchanges']}**  "
             f"Bindings: **{t['bindings']}**",
             f"- Depth: **{t['depth']}** (ready {t['ready']}, "
             f"in-flight {t['in_flight']}, dead {t['dead']})",
             f"- Stored: **{human_bytes(t['bytes'])}**", "",
             "| Queue | Ready | Scheduled | In-flight | Dead | Bytes |",
             "|---|---:|---:|---:|---:|---:|"]
    for q in r["queues"]:
        lines.append(f"| {q['name']} | {q['ready']} | {q['scheduled']} | "
                     f"{q['in_flight']} | {q['dead']} | {q['bytes']} |")
    lines += ["", "## Counters", "", "| Counter | Value |", "|---|---:|"]
    for name, value in sorted(r["metrics"]["counters"].items()):
        lines.append(f"| {name} | {value} |")
    return "\n".join(lines) + "\n"


def health(engine):
    stats = engine.stats()
    problems = []
    for q in stats["queues"]:
        cfg = q["config"]
        if cfg["max_length"] and q["depth"] >= cfg["max_length"]:
            problems.append(f"queue {q['name']} is full")
        if q["dead"]:
            problems.append(f"queue {q['name']} holds {q['dead']} dead messages")
    return {"status": "degraded" if problems else "ok",
            "problems": problems, "totals": stats["totals"]}
