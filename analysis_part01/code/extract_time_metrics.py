#!/usr/bin/env python3
"""Zeitmetriken je Micro-Batch aus Run-Metrik (CSV) und Spark Event Log.

Umsetzung des Katalogs (katalog-zeitmetriken.md), Ebenen T, B, A und
Stage-Summen der Ebene W. Task-Ereignisse werden nicht gelesen.
Gleiche Regel fuer Delta und Iceberg. Liest nur, aendert keine Quelldaten.

Aufruf:
  extract_time_metrics.py --format iceberg|delta --eventlog X.gz --metrics-csv Y.csv
                          [--run-id RUN_ID] --out OUT.csv
"""
import argparse, collections, csv, datetime, json, re, subprocess, sys

METHOD_VERSION = "zeitmetriken_v1"

def ts_ms(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S.%fZ").replace(
        tzinfo=datetime.timezone.utc).timestamp() * 1000.0

def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--format", required=True, choices=["iceberg", "delta"])
    ap.add_argument("--eventlog", required=True)
    ap.add_argument("--metrics-csv", required=True)
    ap.add_argument("--run-id")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    fmt = a.format
    wall_col = f"{fmt}_append_wall_time_ms"

    # --- Run-Metrik
    rows = {}
    with open(a.metrics_csv, newline="") as f:
        for r in csv.DictReader(f):
            if a.run_id and r.get("run_id") != a.run_id:
                continue
            rows[int(r["micro_batch_id"])] = r
    run_ids = {r["run_id"] for r in rows.values()}
    if len(run_ids) != 1:
        sys.exit(f"erwarte genau eine run_id in der Run-Metrik, gefunden: {len(run_ids)}")
    run_id = run_ids.pop()
    m = re.search(r"_r(\d+)_.*?_sf(\d+)_mopt(\d+)", run_id)
    rep, sf, mopt = (m.group(1), m.group(2), m.group(3)) if m else ("", "", "")

    # --- Event Log (ohne Task-Ereignisse)
    jobs, jobend, jobfail, stages, prog = {}, {}, set(), {}, {}
    stage_failed = set()
    p = subprocess.Popen(["zcat", a.eventlog], stdout=subprocess.PIPE, bufsize=1 << 20)
    for line in p.stdout:
        if line.startswith(b'{"Event":"SparkListenerTask'):
            continue
        if not (line.startswith(b'{"Event":"SparkListenerJob')
                or line.startswith(b'{"Event":"SparkListenerStageCompleted')
                or b'QueryProgressEvent' in line[:120]):
            continue
        e = json.loads(line)
        t = e["Event"]
        if t == "SparkListenerJobStart":
            pr = e.get("Properties") or {}
            jobs[e["Job ID"]] = (e["Submission Time"], pr.get("spark.jobGroup.id"),
                                 pr.get("streaming.sql.batchId"), e["Stage IDs"])
        elif t == "SparkListenerJobEnd":
            jobend[e["Job ID"]] = e["Completion Time"]
            if (e.get("Job Result") or {}).get("Result") != "JobSucceeded":
                jobfail.add(e["Job ID"])
        elif t == "SparkListenerStageCompleted":
            s = e["Stage Info"]
            if s.get("Failure Reason"):
                stage_failed.add(s["Stage ID"])
                continue
            acc = {x["Name"]: x.get("Value") for x in s.get("Accumulables", [])}
            g = lambda k: int(acc.get(k, 0) or 0)
            stages[s["Stage ID"]] = dict(
                sub=s.get("Submission Time"), comp=s.get("Completion Time"),
                nt=s["Number of Tasks"],
                ob=g("internal.metrics.output.bytesWritten"),
                orec=g("internal.metrics.output.recordsWritten"),
                run=g("internal.metrics.executorRunTime"),
                cpu=g("internal.metrics.executorCpuTime") / 1e6,
                gc=g("internal.metrics.jvmGCTime"))
        else:
            pg = e["progress"]
            prog[pg["batchId"]] = pg
    p.wait()
    if p.returncode != 0:
        sys.exit(f"zcat Fehler {p.returncode}")

    bybatch = collections.defaultdict(list)
    for jid, j in jobs.items():
        if j[2] is not None:
            bybatch[int(j[2])].append(jid)

    cols = ["method_version", "table_format", "run_id", "scale_factor", "mopt", "rep",
            "micro_batch_id", "record_count", "num_input_rows", "status",
            "P0_ms", "S0_est_ms", "J_first_ms", "A0_ms", "A1_ms", "A2_ms", "A3_ms",
            "J_last_ms", "S1_est_ms",
            "T_trigger", "T_latestOffset", "T_walCommit", "T_getBatch", "T_queryPlanning",
            "T_addBatch", "T_commitOffsets", "T_triggerCycle",
            "B1_preAppend", "B2_append", "B3_postAppend", "B4_startGap",
            "B5_preAppendJobs", "B6_postAppendJobs", "B7_tail",
            "A1_preWrite", "A2_physicalWrite", "A3_postWrite", "A4_boundaryShift",
            "append_consistency_delta",
            "n_jobs", "n_append_jobs", "n_append_stages", "n_write_stages",
            "W1_write_tasks", "W3_write_executor_run_ms", "W3_write_cpu_ms", "W3_write_gc_ms",
            "W4_effective_parallelism", "W5_output_bytes", "W5_output_records"]
    n_ok = 0
    status_count = collections.Counter()
    with open(a.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for b in sorted(set(prog) | set(rows) | set(bybatch)):
            o = dict.fromkeys(cols, "")
            o.update(method_version=METHOD_VERSION, table_format=fmt, run_id=run_id,
                     scale_factor=sf, mopt=mopt, rep=rep, micro_batch_id=b)
            pg, r, jl = prog.get(b), rows.get(b), bybatch.get(b, [])
            flags = []
            if pg is None: flags.append("no_progress_event")
            if r is None: flags.append("no_metrics_row")
            if not jl: flags.append("no_jobs")
            S0 = S1 = None
            if pg is not None:
                d = pg["durationMs"]
                P0 = ts_ms(pg["timestamp"])
                S0 = P0 + sum(d.get(k, 0) for k in ("latestOffset", "walCommit", "getBatch", "queryPlanning"))
                S1 = S0 + d.get("addBatch", 0)
                o.update(P0_ms=int(P0), S0_est_ms=int(S0), S1_est_ms=int(S1),
                         T_trigger=d.get("triggerExecution", ""), T_latestOffset=d.get("latestOffset", ""),
                         T_walCommit=d.get("walCommit", ""), T_getBatch=d.get("getBatch", ""),
                         T_queryPlanning=d.get("queryPlanning", ""), T_addBatch=d.get("addBatch", ""),
                         T_commitOffsets=d.get("commitOffsets", ""))
                src = pg.get("sources") or [{}]
                o["num_input_rows"] = src[0].get("numInputRows", "")
                nxt = prog.get(b + 1)
                if nxt is not None:
                    o["T_triggerCycle"] = int(ts_ms(nxt["timestamp"]) - P0)
            if r is not None:
                o["record_count"] = r.get("record_count", "")
            A0 = A3 = None
            if jl:
                jf = min(jobs[j][0] for j in jl)
                ends = [jobend[j] for j in jl if j in jobend]
                jlast = max(ends) if ends else None
                o.update(J_first_ms=jf, J_last_ms=jlast if jlast else "", n_jobs=len(jl))
                if any(j in jobfail for j in jl): flags.append("failed_job")
                aj = [j for j in jl if (jobs[j][1] or "").startswith(fmt + "_batch_")]
                ast_all = [s for j in aj for s in jobs[j][3]]
                if any(s in stage_failed for s in ast_all): flags.append("stage_retry")
                ast = [s for s in ast_all if s in stages]
                ws = [s for s in ast if stages[s]["ob"] > 0 and stages[s]["orec"] > 0
                      and stages[s]["sub"] is not None]
                o.update(n_append_jobs=len(aj), n_append_stages=len(ast), n_write_stages=len(ws))
                if not aj: flags.append("no_append_jobs")
                elif not ws: flags.append("no_write_stage")
                if ws and r is not None:
                    dw, dc = fnum(r.get("data_write_duration_ms")), fnum(r.get("metadata_commit_duration_ms"))
                    if dw is None or dc is None:
                        flags.append("no_legacy_durations")
                    else:
                        L = max(stages[s]["comp"] for s in ast)
                        A1 = min(stages[s]["sub"] for s in ws)
                        A2 = max(stages[s]["comp"] for s in ws)
                        A0, A3 = L - dw, L + dc
                        phys = A2 - A1
                        run = sum(stages[s]["run"] for s in ws)
                        aw = fnum(r.get(wall_col))
                        o.update(A0_ms=int(A0), A1_ms=A1, A2_ms=A2, A3_ms=int(A3),
                                 B2_append=int(A3 - A0),
                                 A1_preWrite=int(A1 - A0), A2_physicalWrite=phys,
                                 A3_postWrite=int(A3 - A2), A4_boundaryShift=L - A2,
                                 append_consistency_delta=(int(A3 - A0 - aw) if aw is not None else ""),
                                 W1_write_tasks=sum(stages[s]["nt"] for s in ws),
                                 W3_write_executor_run_ms=run,
                                 W3_write_cpu_ms=int(sum(stages[s]["cpu"] for s in ws)),
                                 W3_write_gc_ms=sum(stages[s]["gc"] for s in ws),
                                 W4_effective_parallelism=(round(run / phys, 3) if phys > 0 else ""),
                                 W5_output_bytes=sum(stages[s]["ob"] for s in ws),
                                 W5_output_records=sum(stages[s]["orec"] for s in ws))
                        o["B5_preAppendJobs"] = sum(jobend[j] - jobs[j][0] for j in jl
                                                    if jobs[j][0] < A0 and j in jobend)
                        if jlast: o["B6_postAppendJobs"] = int(jlast - A3)
                        if S0 is not None:
                            o.update(B1_preAppend=int(A0 - S0), B3_postAppend=int(S1 - A3))
                if S0 is not None:
                    o["B4_startGap"] = int(jf - S0)
                    if jlast: o["B7_tail"] = int(S1 - jlast)
            o["status"] = "ok" if not flags else ";".join(flags)
            status_count[o["status"]] += 1
            n_ok += o["status"] == "ok"
            w.writerow(o)
    print(json.dumps(dict(run_id=run_id, table_format=fmt, batches_progress=len(prog),
                          batches_metrics=len(rows), jobs=len(jobs),
                          jobs_without_batch_id=sum(1 for j in jobs.values() if j[2] is None),
                          rows_ok=n_ok, status=dict(status_count))))

if __name__ == "__main__":
    main()
