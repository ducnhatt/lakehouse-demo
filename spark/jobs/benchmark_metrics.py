"""Read-only Spark event-log analysis. Never exports Spark environment/secrets."""
import argparse
import collections
import hashlib
import json
import re
import sys
from pathlib import Path

ROOT = Path("/tmp/spark-events")


def event_paths(app_id):
    if not re.fullmatch(r"app-[A-Za-z0-9_-]+", app_id):
        raise ValueError("Expected Spark standalone application ID: app-...")
    direct = [ROOT / app_id, ROOT / (app_id + ".inprogress")]
    found = [p for p in direct if p.is_file()]
    if found:
        return found[:1]
    folders = list(ROOT.glob("eventlog_v2_" + app_id))
    if folders:
        paths = sorted(folders[0].glob("events_*"), key=lambda p: int(p.name.split("_")[1]))
        if any(p.suffix in (".lz4", ".zstd", ".snappy") for p in paths):
            raise ValueError("Compressed logs are not supported; use History Server export or decompression first.")
        return paths
    raise FileNotFoundError(f"No event log for {app_id}")


def events(paths, warnings):
    for path in paths:
        with path.open(encoding="utf-8") as stream:
            for number, line in enumerate(stream, 1):
                try:
                    yield json.loads(line)
                except json.JSONDecodeError:
                    warnings.append(f"Unparseable event: {path.name}:{number}; log may be incomplete.")


def classify_sql(item):
    plan = item.get("plan", "")
    desc = item.get("description", "")
    tables = ["." + t.lstrip(".") for t in re.findall(r"IcebergWrite\(table=([^, )]+)", plan)]
    if any(".observability." in t for t in tables):
        return "metrics_write"
    if any(".quarantine." in t for t in tables):
        return "quarantine_write"
    if any(".bronze." in t or ".bronze_benchmark_" in t for t in tables):
        return "bronze_write"
    if "source_bounds" in plan:
        return "jdbc_bounds"
    if "bronze.py" in desc and ("InMemoryRelation" in plan or "JDBCRelation" in plan):
        return "read_cache_aggregate"
    if desc.startswith("count at"):
        return "postwrite_count"
    if ".snapshots" in plan:
        return "snapshot_lookup"
    if "observability.py" in desc:
        return "postwrite_metrics_query"
    return "other"


def flatten_task(event):
    info = event["Task Info"]
    metrics = event.get("Task Metrics", {})
    read = metrics.get("Shuffle Read Metrics", {})
    write = metrics.get("Shuffle Write Metrics", {})
    output = metrics.get("Output Metrics", {})
    reason = event.get("Task End Reason", {}).get("Reason", "unknown")
    return {
        "stage_id": event["Stage ID"],
        "stage_attempt": event.get("Stage Attempt ID", 0),
        "task_id": info["Task ID"],
        "partition_index": info["Index"],
        "task_attempt": info.get("Attempt", 0),
        "executor": info.get("Executor ID"),
        "host": info.get("Host"),
        "success": reason == "Success",
        "reason": reason,
        "speculative": info.get("Speculative", False),
        "start_ms": info.get("Launch Time"),
        "end_ms": info.get("Finish Time"),
        "duration_ms": info.get("Finish Time", 0) - info.get("Launch Time", 0),
        "executor_run_ms": metrics.get("Executor Run Time", 0),
        "executor_cpu_ms": metrics.get("Executor CPU Time", 0) / 1e6,
        "gc_ms": metrics.get("JVM GC Time", 0),
        "peak_execution_memory_bytes": metrics.get("Peak Execution Memory", 0),
        "memory_spill_bytes": metrics.get("Memory Bytes Spilled", 0),
        "disk_spill_bytes": metrics.get("Disk Bytes Spilled", 0),
        "shuffle_read_bytes": read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0),
        "shuffle_read_records": read.get("Total Records Read", 0),
        "shuffle_fetch_wait_ms": read.get("Fetch Wait Time", 0),
        "shuffle_write_bytes": write.get("Shuffle Bytes Written", 0),
        "shuffle_write_records": write.get("Shuffle Records Written", 0),
        "shuffle_write_ms": write.get("Shuffle Write Time", 0) / 1e6,
        "input_records": metrics.get("Input Metrics", {}).get("Records Read", 0),
        "input_bytes": metrics.get("Input Metrics", {}).get("Bytes Read", 0),
        "output_records": output.get("Records Written", 0),
        "output_bytes": output.get("Bytes Written", 0),
        "output_metrics_present": "Records Written" in output,
    }


def analyse(paths):
    warnings = []
    app, sql, stages, stage_sql, jobs = {}, {}, {}, {}, {}
    tasks = []
    executor_removed = []
    for e in events(paths, warnings):
        kind = e.get("Event", "")
        if kind == "SparkListenerApplicationStart":
            app.update(id=e.get("App ID"), name=e.get("App Name"), start_ms=e.get("Timestamp"))
        elif kind == "SparkListenerApplicationEnd":
            app["end_ms"] = e.get("Timestamp")
        elif kind.endswith("SparkListenerSQLExecutionStart"):
            sid = str(e["executionId"])
            sql.setdefault(sid, {}).update(
                execution_id=sid, description=e.get("description", ""),
                start_ms=e.get("time"), plan=e.get("physicalPlanDescription", ""),
            )
        elif kind.endswith("SparkListenerSQLAdaptiveExecutionUpdate"):
            sql.setdefault(str(e["executionId"]), {})["plan"] = e.get("physicalPlanDescription", "")
        elif kind.endswith("SparkListenerSQLExecutionEnd"):
            sql.setdefault(str(e["executionId"]), {})["end_ms"] = e.get("time")
        elif kind == "SparkListenerJobStart":
            props = e.get("Properties") or {}
            execution = str(props.get("spark.sql.execution.id", ""))
            jobs[e["Job ID"]] = {"sql_id": execution, "result": "incomplete"}
            for s in e.get("Stage Infos", []):
                key = (s["Stage ID"], s.get("Stage Attempt ID", 0))
                if not stages.get(key, {}).get("end_ms"):
                    stage_sql[key] = execution
        elif kind == "SparkListenerJobEnd":
            jobs.setdefault(e["Job ID"], {})["result"] = e.get("Job Result", {}).get("Result", "unknown")
        elif kind in ("SparkListenerStageSubmitted", "SparkListenerStageCompleted"):
            s = e["Stage Info"]
            key = (s["Stage ID"], s.get("Stage Attempt ID", 0))
            row = stages.setdefault(key, {})
            row.update(stage_id=key[0], stage_attempt=key[1], name=s.get("Stage Name"),
                       planned_tasks=s.get("Number of Tasks"), start_ms=s.get("Submission Time"),
                       end_ms=s.get("Completion Time"), failure=s.get("Failure Reason"))
            if kind == "SparkListenerStageSubmitted":
                row["sql_id"] = stage_sql.get(key, "")
        elif kind == "SparkListenerTaskEnd":
            tasks.append(flatten_task(e))
        elif kind == "SparkListenerExecutorRemoved":
            executor_removed.append({"executor": e.get("Executor ID"), "time_ms": e.get("Timestamp"), "reason": e.get("Removed Reason")})
    for item in sql.values():
        item["phase"] = classify_sql(item)
        item["duration_ms"] = (
            item["end_ms"] - item["start_ms"]
            if item.get("end_ms") is not None and item.get("start_ms") is not None else None
        )
    by_stage = collections.defaultdict(list)
    for t in tasks:
        by_stage[(t["stage_id"], t["stage_attempt"])].append(t)
    sums = ("executor_run_ms", "executor_cpu_ms", "gc_ms", "memory_spill_bytes",
            "disk_spill_bytes", "shuffle_read_bytes", "shuffle_write_bytes")
    for key, row in stages.items():
        group = by_stage[key]
        # De-duplicate successful speculative/retried tasks for logical record counts.
        winners = {}
        for t in sorted(group, key=lambda t: t["end_ms"]):
            if t["success"]:
                winners.setdefault(t["partition_index"], t)
        writes = [t for t in winners.values() if t["output_records"] > 0]
        row.update(
            phase=sql.get(row.get("sql_id", ""), {}).get("phase", "unknown"),
            duration_ms=(row["end_ms"] - row["start_ms"]) if row.get("end_ms") is not None and row.get("start_ms") is not None else None,
            task_attempts=len(group), successful_partitions=len(winners),
            failed_task_attempts=sum(not t["success"] for t in group),
            tasks_with_output=len(writes),
            output_records=sum(t["output_records"] for t in writes),
            output_bytes=sum(t["output_bytes"] for t in writes),
            writer_executors=sorted({t["executor"] for t in writes}),
            task_duration_max_ms=max((t["duration_ms"] for t in group), default=None),
            peak_execution_memory_max_bytes=max((t["peak_execution_memory_bytes"] for t in group), default=None),
        )
        for field in sums:
            row[field + "_all_attempts"] = sum(t[field] for t in group)
        row["max_task_output_share"] = (
            max(t["output_records"] for t in writes) / row["output_records"] if writes else None
        )
        for t in group:
            t["phase"] = row["phase"]
            t["sql_id"] = row.get("sql_id")
    # Only the latest completed successful attempt for each stage contributes to write count.
    committed_stages = {}
    for row in stages.values():
        if row.get("end_ms") is not None and not row.get("failure"):
            if row["stage_attempt"] >= committed_stages.get(row["stage_id"], {}).get("stage_attempt", -1):
                committed_stages[row["stage_id"]] = row
    write_stages = [s for s in committed_stages.values() if s["phase"] == "bronze_write" and s["tasks_with_output"]]
    writer_tasks = [
        t for t in tasks if t["success"] and t.get("phase") == "bronze_write" and t["output_records"] > 0
        and (t["stage_id"], t["stage_attempt"]) in {(s["stage_id"], s["stage_attempt"]) for s in write_stages}
    ]
    unique = {}
    for t in sorted(writer_tasks, key=lambda t: t["end_ms"]):
        unique.setdefault((t["stage_id"], t["stage_attempt"], t["partition_index"]), t)
    writer_tasks = list(unique.values())
    total_records = sum(t["output_records"] for t in writer_tasks)
    write_summary = {
        "tasks_with_output": len(writer_tasks) if writer_tasks else None,
        "records_written": total_records if writer_tasks else None,
        "executors": sorted({t["executor"] for t in writer_tasks}),
        "max_task_record_share": max((t["output_records"] for t in writer_tasks), default=0) / total_records if total_records else None,
        "stage_ids": [s["stage_id"] for s in write_stages],
        "evidence": "successful task Output Metrics in SQL classified bronze_write",
        "commit_verified": False,
    }
    if not writer_tasks:
        warnings.append("No non-empty Bronze write task identified; do not interpret as zero writers. Inspect SQL plan, task metrics, and task failure.")
    if "end_ms" not in app:
        warnings.append("No ApplicationEnd: application may still run, have crashed, or event log is incomplete.")
    app["duration_ms"] = app.get("end_ms", 0) - app["start_ms"] if app.get("end_ms") and app.get("start_ms") else None
    app["failed_jobs"] = sum(j.get("result") == "JobFailed" for j in jobs.values())
    app["event_log_complete"] = "end_ms" in app and not any("Unparseable" in w for w in warnings)
    return {
        "application": app, "bronze_write": write_summary, "sql": list(sql.values()),
        "stages": sorted(stages.values(), key=lambda s: (s["stage_id"], s["stage_attempt"])),
        "tasks": tasks, "executor_removed": executor_removed, "warnings": warnings,
    }


def size_bytes(value):
    match = re.fullmatch(r"\s*([0-9.]+)\s*([A-Za-z]+)\s*", value)
    if not match:
        return None
    units = {"B":1, "kB":1000, "KB":1000, "MB":1e6, "GB":1e9, "TB":1e12,
             "KiB":1024, "MiB":1024**2, "GiB":1024**3, "TiB":1024**4}
    multiplier = units.get(match[2])
    return float(match[1]) * multiplier if multiplier is not None else None


def summarize_samples(samples, app):
    start, end = app.get("start_ms"), app.get("end_ms")
    docker = collections.defaultdict(list)
    totals, cache, times, state_events = [], [], [], []
    states_seen = set()
    for sample in samples:
        stamp = sample.get("capture_started_ms", 0)
        if not start or stamp < start or (end and stamp > end):
            continue
        times.append(stamp)
        total = 0
        complete = (bool(sample.get("docker_stats")) and not sample.get("docker_error")
                    and len(sample["docker_stats"]) == sample.get("expected_running_containers", len(sample["docker_stats"])))
        for row in sample.get("docker_stats") or []:
            memory = size_bytes(row["MemUsage"].split("/")[0])
            try:
                cpu = float(row["CPUPerc"].rstrip("%"))
            except (KeyError, ValueError):
                cpu = None
            docker[row["Name"]].append((stamp, memory, cpu))
            if memory is None:
                complete = False
            else:
                total += memory
        if complete:
            totals.append((stamp, total))
        spark = sample.get("spark") or {}
        if spark.get("app_id") == app.get("id") and spark.get("storage_ok"):
            cache.append({
                "time_ms": stamp,
                "memory_bytes": sum(r.get("memoryUsed", 0) for r in spark.get("rdds", [])),
                "disk_bytes": sum(r.get("diskUsed", 0) for r in spark.get("rdds", [])),
                "cached_partitions": sum(r.get("numCachedPartitions", 0) for r in spark.get("rdds", [])),
            })
        for state in sample.get("container_states") or []:
            key = (state["name"], state.get("oom_killed"), state.get("restart_count"), state.get("status"), state.get("exit_code"))
            if key not in states_seen:
                states_seen.add(key)
                state_events.append({"time_ms":stamp, **state})
    container_peaks = []
    for name, values in sorted(docker.items()):
        memories = [v[1] for v in values if v[1] is not None]
        cpus = [v[2] for v in values if v[2] is not None]
        container_peaks.append({
            "container": name, "samples": len(values),
            "ram_peak_mib": max(memories)/1024**2 if memories else None,
            "cpu_peak_percent": max(cpus) if cpus else None,
        })
    peak = max(totals, key=lambda x:x[1]) if totals else None
    return {
        "container_peaks": container_peaks, "container_state_changes":state_events,
        "system_ram_peak_mib":peak[1]/1024**2 if peak else None,
        "system_ram_peak_time_ms":peak[0] if peak else None,
        "sum_individual_ram_peaks_mib":sum(r["ram_peak_mib"] or 0 for r in container_peaks) if container_peaks else None,
        "sample_count":len(times),
        "max_observed_interval_seconds":max((b-a for a,b in zip(times,times[1:])),default=0)/1000 if times else None,
        "cache_samples":cache,
        "cache_ram_peak_mib":max((c["memory_bytes"] for c in cache),default=0)/1024**2 if cache else None,
        "cache_disk_peak_mib":max((c["disk_bytes"] for c in cache),default=0)/1024**2 if cache else None,
        "cache_observed":bool(cache),
        "notes":[
            "Samples selected by capture start within Spark application lifetime; not exact simultaneous measurements.",
            "Docker CPU 100% represents approximately one CPU core. RAM is docker stats working-set style usage, not JVM heap.",
            "Missing samples/cache observations are unknown, not zero; short peaks may be missed.",
            "Compare OOMKilled/restart_count with capture_metadata.initial_states; polling can miss transient OOM/restarts.",
            "Cache disk bytes differ from execution/shuffle spill bytes.",
            "Application duration excludes spark-submit/JVM startup before Spark ApplicationStart and Airflow overhead.",
            "Task CPU/GC sums include attempts; GC may overlap across tasks. Stage/SQL durations may overlap; do not sum as wall time.",
            "Write records prove task output, not successful Iceberg commit. Verify Airflow outcome and table snapshot.",
        ],
    }


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("action",choices=["list","report"])
    parser.add_argument("--app-id")
    args=parser.parse_args()
    if args.action=="list":
        result=[]
        for p in sorted(ROOT.iterdir(),key=lambda p:p.stat().st_mtime,reverse=True):
            if p.is_file() and re.fullmatch(r"app-[A-Za-z0-9_-]+(?:\.inprogress)?",p.name):
                for e in events([p],[]):
                    if e.get("Event")=="SparkListenerApplicationStart":
                        result.append({"id":e.get("App ID"),"name":e.get("App Name"),"start_ms":e.get("Timestamp")})
                        break
        print(json.dumps(result))
        return
    if not args.app_id:
        parser.error("--app-id required for report")
    report=analyse(event_paths(args.app_id))
    app_name = report["application"].get("name") or ""
    key = hashlib.sha256(app_name.encode()).hexdigest()[:16]
    manifest = ROOT / ("benchmark-trial-" + key + ".json")
    report["trial_metadata"] = json.loads(manifest.read_text(encoding="utf-8")) if manifest.is_file() else None
    payload=json.load(sys.stdin)
    report["capture_metadata"]=payload.get("metadata")
    report["observations"]=summarize_samples(payload.get("samples",[]),report["application"])
    report["warnings"].extend(payload.get("warnings",[]))
    if not report["observations"]["sample_count"]:
        report["warnings"].append("No Docker samples inside application lifetime.")
    if not report["observations"]["cache_observed"]:
        report["warnings"].append("Live cache was not observed. Completed logs do not establish a cache peak.")
    print(json.dumps(report,ensure_ascii=False))


if __name__=="__main__":
    main()
