#!/usr/bin/env python3
"""Run without the two options of the idempotent write (run of 13 December 2026).
Runs the unchanged scripts of the evaluation for this one run and keeps its results separate from the 96 runs of the
article under results/run_without_idempotence/ (same structure as results/: batches_without, jobs, job_classes, driverlog/delta, log).
The run folder 'delta/repeat sf500 mopt 160 01 no metrics notxn' does not match the pattern of run_list.py; it therefore does not count
among the 96 runs, and no evaluation of the article reads it.
Steps: 1 extract_reference_run.py   2 extract_jobs_stages.py   3 compute_job_classes.py   4 extract_driverlog_delta.py   5 analyse_driverlog_delta.py
Steps 3 to 5 run with a run list that contains only this run, and with their own result folder; the rules are those of the
reference runs. The run identifier is read from the driver log (Run ID and Spark application ID). Resumable: existing outputs stay.
Usage: compute_run_without_idempotence.py"""
import os, sys, re, io, gzip, time, runpy, subprocess, contextlib
import run_list as L
FOLDER = 'delta/repeat sf500 mopt 160 01 no metrics notxn'
F = os.path.join(L.METRICS, *FOLDER.split('/')); EV = os.path.join(F, 'spark_eventlog.gz'); DL = os.path.join(F, 'driver.log.gz')
assert os.path.exists(EV) and os.path.exists(DL), F
assert not L.PATTERN.match(os.path.basename(F))   # run_list.runs() only takes folders that match PATTERN: this run is not one of the 96 runs
header = b''
with gzip.open(DL, 'rb') as g:
    for z in g:
        header += z
        if b'Processing Batch ID' in z or len(header) > 4_000_000: break
run_id = re.search(rb'Run ID:\s+(\S+)', header).group(1).decode(); app = re.search(rb'Spark application ID:\s+(\S+)', header).group(1).decode()
sf = int(re.search(rb'Dataset/SF:\s+\w+ / sf(\d+)', header).group(1)); mopt = int(re.search(rb'maxOffsetsPerTrigger:\s+(\d+)', header).group(1))
variant = re.search(rb'Variant:\s+(\S+)', header).group(1).decode(); K = run_id + '__' + app
E2 = os.path.join(L.RESULTS, 'run_without_idempotence')
for d in ('batches_without', 'jobs', 'job_classes', os.path.join('driverlog', 'delta'), 'logdir'): os.makedirs(os.path.join(E2, d), exist_ok=True)
RUN = dict(format='delta', run_type='reference', sf=sf, mopt=mopt, rep=int(re.search(r'_r(\d+)_', run_id).group(1)), run_key=K, run_folder=FOLDER, eventlog='spark_eventlog.gz', eventlog_bytes=os.path.getsize(EV), metrics_file='')
print('run:', K, '| variant', variant, '| SF', sf, '| MOPT', mopt, '| Event Log %.0f MB' % (RUN['eventlog_bytes'] / 1e6))
def logf(name): return os.path.join(E2, 'logdir', name)

# 1 time metrics per micro-batch from the event log (as compute_runs.py for runs without in-process instrumentation)
out = os.path.join(E2, 'batches_without', K + '.csv')
if not os.path.exists(out):
    s = time.time(); p = subprocess.run([sys.executable, os.path.join(L.HERE, 'extract_reference_run.py'), EV, out + '.tmp'], capture_output=True, text=True)
    if p.returncode or not os.path.exists(out + '.tmp'): raise SystemExit('ERROR step 1: ' + p.stderr[-400:])
    os.replace(out + '.tmp', out); open(logf(K + '.txt'), 'w', encoding='utf-8').write('duration_s=%.0f\n' % (time.time() - s) + p.stdout); print('1 computed: batches_without (%.0f s)' % (time.time() - s))
else: print('1 present: batches_without')

# 2 jobs and stage aggregates (as compute_jobs.py)
if not os.path.exists(os.path.join(E2, 'jobs', K + '_stages.csv.gz')):
    s = time.time(); p = subprocess.run([sys.executable, os.path.join(L.HERE, 'extract_jobs_stages.py'), EV, os.path.join(E2, 'jobs', K)], capture_output=True, text=True)
    if p.returncode: raise SystemExit('ERROR step 2: ' + p.stderr[-400:])
    print('2 computed: jobs (%.0f s) %s' % (time.time() - s, p.stdout.strip()))
else: print('2 present: jobs')

# 3 to 5: the unchanged scripts with a run list of this one run and their own result folder
L.RESULTS = E2; L.runs = lambda: [dict(RUN)]
def run(script, logdir):
    b = io.StringIO(); old = sys.argv; sys.argv = [script]
    try:
        with contextlib.redirect_stdout(b): runpy.run_path(os.path.join(L.HERE, script), run_name='__main__')
    finally:
        sys.argv = old; open(logf(logdir), 'w', encoding='utf-8').write(b.getvalue())
    return b.getvalue()
print('3 job_classes:', run('compute_job_classes.py', 'compute_job_classes_output.txt').strip().splitlines()[-1])
print('4 driverlog:', run('extract_driverlog_delta.py', 'extract_driverlog_delta_output.txt').strip().splitlines()[-1])
try:
    t = run('analyse_driverlog_delta.py', 'analyse_driverlog_delta_output.txt'); print('5 analyse_driverlog_delta:'); print(t)
except KeyError as e:
    # This run contains no snapshot computation before the write, hence no size of the checkpoint file read in it: the unchanged script
    # writes driverlog_delta_runs.csv and then stops at the text output because the columns cp_* are missing. The key figures are in the CSV file;
    # the comparison with the reference runs is in analyse_run_without_idempotence.py.
    print('5 analyse_driverlog_delta.py: driverlog_delta_runs.csv written; text output not possible (no snapshot computation before the write):', str(e)[:120])
