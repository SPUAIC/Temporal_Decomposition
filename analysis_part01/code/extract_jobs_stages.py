#!/usr/bin/env python3
"""Liest ein Spark Event Log (gz) und schreibt zwei Dateien:
  <out>_jobs.csv.gz   je Job: Batch, Gruppe, Beschreibung, Zeiten, Stages (Name, Taskzahl)
  <out>_stages.csv.gz je Stage: Aggregate aus den TaskEnd-Ereignissen
Aufruf: extract_jobs_stages.py EVENTLOG.gz OUT_PREFIX
Methode zeitmetriken_jobs_v1. Keine Aenderung an den Quelldaten."""
import sys, re, gzip, subprocess, statistics, os
src, out = sys.argv[1], sys.argv[2]
JH = re.compile(rb'"Job ID":(\d+),"Submission Time":(\d+)')
JS = re.compile(rb'"Stage ID":(\d+),"Stage Attempt ID":\d+,"Stage Name":"([^"]*)","Number of Tasks":(\d+)')
JG = re.compile(rb'"spark\.jobGroup\.id":"([^"]*)"')
JB = re.compile(rb'"streaming\.sql\.batchId":"(\d+)"')
JD = re.compile(rb'"spark\.job\.description":"((?:[^"\\]|\\.)*)"')
JX = re.compile(rb'"spark\.sql\.execution\.id":"(\d+)"')
JE = re.compile(rb'"Job ID":(\d+),"Completion Time":(\d+),"Job Result":\{"Result":"(\w+)"')
TH = re.compile(rb'"Stage ID":(\d+),"Stage Attempt ID":(\d+),"Task Type":"(\w)\w*","Task End Reason":\{"Reason":"(\w+)".*?"Launch Time":(\d+),"Executor ID":"([^"]+)".*?"Finish Time":(\d+)')
TM = re.compile(rb'"Executor Deserialize Time":(\d+),.*?"Executor Run Time":(\d+),"Executor CPU Time":(\d+),.*?"JVM GC Time":(\d+),"Result Serialization Time":(\d+).*?"Fetch Wait Time":(\d+).*?"Shuffle Bytes Written":(\d+).*?"Records Read":(\d+)\},"Output Metrics":\{"Bytes Written":(\d+),"Records Written":(\d+)')
jobs = {}; st = {}
p = subprocess.Popen(['zcat', src], stdout=subprocess.PIPE, bufsize=1 << 22)
kT = b'{"Event":"SparkListenerTaskEnd"'; kJ = b'{"Event":"SparkListenerJobStart"'; kE = b'{"Event":"SparkListenerJobEnd"'
for line in p.stdout:
    if line.startswith(kT):
        h = TH.search(line, 0, 800)
        if not h: continue
        i = line.rfind(b'"Task Metrics"')
        m = TM.search(line, i) if i > 0 else None
        sid = int(h.group(1)); l = int(h.group(5)); f = int(h.group(7)); w = f - l
        a = st.get(sid)
        if a is None:
            a = st[sid] = [0, l, f, [], 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, set(), 0, h.group(3)]
        a[0] += 1
        if l < a[1]: a[1] = l
        if f > a[2]: a[2] = f
        a[3].append(w)
        if h.group(4) != b'Success' or int(h.group(2)) > 0: a[15] += 1
        a[14].add(h.group(6))
        if m:
            g = m.groups()
            a[4] += int(g[1]); a[5] += int(g[2]); a[6] += int(g[3]); a[7] += int(g[0]); a[8] += int(g[4])
            a[9] += int(g[5]); a[10] += int(g[6]); a[11] += int(g[7]); a[12] += int(g[8]); a[13] += int(g[9])
    elif line.startswith(kJ):
        h = JH.search(line, 0, 200)
        if not h: continue
        g = JG.search(line); b = JB.search(line); d = JD.search(line); x = JX.search(line)
        ss = JS.findall(line)
        jobs[int(h.group(1))] = [int(h.group(2)), -1, b'', g.group(1) if g else b'', b.group(1) if b else b'', (d.group(1)[:80].replace(b',', b';').replace(b'\\n', b' ') if d else b''), x.group(1) if x else b'', ss]
    elif line.startswith(kE):
        h = JE.search(line)
        if h and int(h.group(1)) in jobs:
            j = jobs[int(h.group(1))]; j[1] = int(h.group(2)); j[2] = h.group(3)
with gzip.open(out + '_jobs.csv.gz', 'wb', compresslevel=4) as fo:
    fo.write(b'job,submit,end,result,group,batch,desc,sqlexec,stages\n')
    for j, v in sorted(jobs.items()):
        ss = b'|'.join(s[0] + b':' + s[2] + b':' + s[1][:24].replace(b',', b';').replace(b'|', b'/') for s in v[7])
        fo.write(b','.join([str(j).encode(), str(v[0]).encode(), str(v[1]).encode(), v[2], v[3], v[4], v[5], v[6], ss]) + b'\n')
with gzip.open(out + '_stages.csv.gz.tmp', 'wb', compresslevel=4) as fo:
    fo.write(b'stage,type,ntasks,first_launch,last_finish,sum_wall,max_wall,med_wall,sum_run,sum_cpu_ns,sum_gc,sum_deser,sum_resser,sum_fetchwait,sum_shwrite_bytes,sum_inrecs,sum_outbytes,sum_outrecs,nexec,nfail\n')
    for s, a in sorted(st.items()):
        w = a[3]
        fo.write((','.join(map(str, [s, a[16].decode(), a[0], a[1], a[2], sum(w), max(w), int(statistics.median(w)), a[4], a[5], a[6], a[7], a[8], a[9], a[10], a[11], a[12], a[13], len(a[14]), a[15]])) + '\n').encode())
os.replace(out + '_stages.csv.gz.tmp', out + '_stages.csv.gz')
print(len(jobs), len(st), sum(a[0] for a in st.values()))
