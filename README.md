# Data and code: How Table History Slows Streaming Appends

This repository accompanies the article *How Table History Slows Streaming Appends: A Temporal Decomposition of Micro-Batch Ingestion into Apache Iceberg and Delta Lake*. It contains the code and configuration of the ingestion pipeline, the scripts of the analysis, the data per micro-batch derived from the Spark event logs of all 96 runs, and the result files on which the tables, figures and numbers of the article are based.

## Contents

```
pipeline/
  delta_with_instrumentation/        consumer, configuration and launch command (Delta Lake 3.2.0)
  delta_without_instrumentation/     consumer that performs the append only
  iceberg_with_instrumentation/      consumer, configuration and launch command (Apache Iceberg 1.4.2)
  iceberg_without_instrumentation/   consumer that performs the append only
analysis/
  code/                              scripts of the analysis (Python); they run on the content of this repository
  extraction/                        scripts that derived the data in results from the raw files of the runs
  printed_output/                    printed output of the scripts in code that write no output file of their own
  results/
    runs.csv                         list of the 96 runs
    job_classes/                     one file per run, one row per micro-batch
    batches_with_eventlog_anchors/   one file per instrumented run, one row per micro-batch
    batches_without/                 one file per reference run, one row per micro-batch
    batches_with/                    one file per instrumented run, append delimited by the in-process time readings
    stage_metrics/                   one file per run, stage and task metrics per job
    write_tasks/                     the tasks of the write stage, one row per task
    driverlog/                       extracts of the driver logs
    run_without_idempotence/         the further reference run without the two options of the idempotent write
    figures/                         the figures of the article
    *.csv, *_output.txt              result files and printed output of the scripts
```

All runs use Spark 3.5.0 (Structured Streaming), Kafka as source and HDFS as storage. The settings are in `pipeline/*/config` and in Table A1 of the article.

## Runs

`results/runs.csv` lists the 96 runs: 72 instrumented runs (2 formats, 4 scale factors, 3 micro-batch sizes, 3 repetitions) and 24 reference runs without in-process instrumentation.

| Column | Meaning |
|---|---|
| `format` | `delta` or `iceberg` |
| `run_type` | `instrumented` = with in-process instrumentation, `reference` = without |
| `sf` | TPC-DS scale factor (50, 100, 200, 500) |
| `mopt` | `maxOffsetsPerTrigger`, records per micro-batch |
| `rep` | repetition (1 to 3) |
| `run_key` | run identifier; the files per run carry this name |
| `run_folder`, `eventlog`, `eventlog_bytes`, `metrics_file` | location and size of the raw files of the run |

`results/run_without_idempotence/` holds the data of the further reference run described in Section 3.2 of the article (Delta Lake, SF 500, 160,000 records per micro-batch, append without the options `txnAppId` and `txnVersion`). It is not one of the 96 runs. Its consumer is `pipeline/delta_without_instrumentation/run_spark_consumer_delta_no_metrics.py` without the two lines that set these options.

## Data per micro-batch

All times are in milliseconds. Unless stated otherwise they are taken from the Spark event log of the run.

- `batches_with_eventlog_anchors/<run_key>.csv` (instrumented runs) and `batches_without/<run_key>.csv` (reference runs) have the same columns. `b` is the number of the micro-batch and `rows` the number of records. `x_start` and `x_end` are the start and the end of the SQL execution of the append (anchors A0 and A3 of the article), `s_sub` and `s_end` the start and the end of the write stage (A1 and A2). `append`, `preWrite`, `physWrite`, `postWrite` and `preAppend` are the intervals of the article. `maxw` and `medw` are the duration of the slowest and of the median write task. `trig` and `addBatch` are the durations reported by the engine.
- `job_classes/<run_key>.csv.gz` (all runs) holds one row per micro-batch (`batch`) with the number of records (`rc`), the intervals, and the jobs of the micro-batch grouped by class with their number and duration. In the files of the instrumented runs `A0` and `A3` are the two in-process time readings around the append call; the scripts replace them by the anchors from the event log (`code/data_ev.py`) and keep the in-process readings for verification.
- `stage_metrics/<run_key>.csv.gz` holds stage and task metrics per job (records read and written, executor run time, CPU time).
- `write_tasks/<run_key>.csv.gz` holds one row per task of the write stage (launch and finish time, run time, CPU time, records, executor). The files exist for the 72 instrumented runs and the 18 reference runs at SF 50.
- `driverlog/commitreports/<application>.csv.gz` holds the commit reports that the Iceberg library writes to the driver log, one row per commit, for the 38 Iceberg runs with a complete driver log. `driverlog/delta/` and the files `driverlog/*_sf500_160_r*.csv` hold extracts of the driver logs of Delta Lake runs and of the reference runs at SF 500.
- `batches_with/<run_key>.csv` (instrumented runs) holds the anchors and intervals per micro-batch with the append delimited by the two in-process time readings (`A0_ms`, `A3_ms`). `analyse_anchor_all.py` compares them with the anchors from the event log.

The scripts use micro-batches with `batch > 0` and more than 60 % of `mopt` records.

## Tables and figures

| Article | Result file in `results` | Script in `code` |
|---|---|---|
| Figure 1 | `figures/measurement_model_ev.png` | `figure_measurement_model_ev.py` |
| Table 3 | `rq_runs.csv`, `rq_runs_without_instr.csv` | `analyse_rq.py` |
| Table 4, Figure 2 | `rq1_table_composition_ev.csv`, `figures/rq1_composition_append_ev.png` | `analyse_rq1_ev.py` |
| Table 5, Figure 3 | `rq1_table_dependence_ev.csv`, `figures/rq1_physwrite_records_ev.png` | `analyse_rq1_ev.py` |
| Table 6, Figure 4 | `rq2_state_fit_ev.csv`, `figures/rq2_state_commits_ev.png` | `analyse_rq2_ev.py` |
| Table 7 | `rq2_period_cells_runs_ev.csv` | `analyse_period_cells_runs_ev.py` |
| Figure 5 | `rq2_period_position_runs_ev.csv`, `figures/rq2_period_postwrite_runs_ev.png` | `figure5_runs_ev.py` |
| Table 8 | `model3_parameter.csv` | `analyse_model3.py` |
| Figure 6, Table A5 | `figures/rq3_sf500_with_without.png`, `rq3_sf500_window.csv`, `rq3_sf500_period.csv` | `analyse_rq3_sf500.py` |
| Table A2 | `rq3_period.csv` | `analyse_rq3.py` |
| Table A3 | `rq2_coverage_sf_ev.csv` | `analyse_rq2_ev.py` |
| Table A4 | `rq3_append.csv` | `analyse_rq3.py` |
| Table A6 | `rq3_levels.csv` | `analyse_rq3.py` |

Tables 1, 2 and A1 are descriptive. The remaining scripts and result files belong to the numbers given in the text:

| Subject | Scripts in `code` |
|---|---|
| Anchors from the event log against the in-process time readings, order of the anchors | `analyse_anchor_all.py`, `analyse_anchor_checks.py` |
| Ranges between runs | `analyse_uncertainty_ev.py` |
| Reference runs: dependence on the number of records, first commits of a run | `analyse_rq1_without.py`, `analyse_rq1_without_warmup.py` |
| Records per commit, one cell of Table 4 | `analyse_data_volume_per_commit.py`, `analyse_cell_iceberg_sf200.py` |
| Driver logs, commit reports of the Iceberg library, stage and task metrics | `analyse_driverlog.py`, `analyse_driverlog_delta.py`, `analyse_commitreports_ev.py`, `analyse_stage_metrics.py` |
| Size of the Iceberg metadata file per commit | `analyse_metadata_json_size.py` |
| Commits at position 0 of the Delta Lake period | `analyse_position0_append.py` |
| Delayed write tasks and delayed commits, threshold of 250 ms, replication factor | `analyse_write_tasks.py`, `analyse_delayed_tasks_sf50.py`, `analyse_threshold_250ms.py`, `analyse_delay_commit_ev.py`, `analyse_replication_factor.py` |
| Queries of the table state (read path) | `analyse_read_path.py`, `analyse_state_queries_window.py` |
| Append and throughput over 9,000 commits without instrumentation | `analyse_trend_without.py` |
| Append duration as a function of batch size and table history | `analyse_model3.py`, `analyse_model3_bins.py`, `analyse_model3_rotation.py`, `analyse_exclusion_relation3.py` |
| With and without instrumentation | `analyse_rq3.py`, `analyse_rq3_sf500.py`, `analyse_slope_900_runs.py`, `analyse_time_before_append.py` |
| Run without the two options of the idempotent write | `analyse_run_without_idempotence.py` |

Two result files come from logs of the cluster: `replication_runs.csv` gives the HDFS replication factor of each run (`repl`) and its source (`source`), and `namenode_rejections_iceberg_sf500_mopt160_r03.csv` holds one row per file whose completion the NameNode rejected once in the instrumented Iceberg run at SF 500 and 160,000 records, repetition 3 (kind of file, time of the rejection, time until the file was completed, micro-batch); `analyse_namenode_log_output.txt` holds the counts derived from it.

## Running the scripts

Python 3 with `pandas`, `numpy` and `matplotlib`. Run a script from `analysis/code`, for example:

```
cd analysis/code
python analyse_rq1_ev.py
```

The scripts read from and write to `analysis/results`; `run_list.py` supplies the list of runs from `runs.csv`, and `data_ev.py` the data per micro-batch with the anchors from the event log. Every script in `analysis/code` runs on the content of this repository alone and reproduces its result files and its printed output. The stored files were produced with Python 3.10, pandas 2.3, numpy 2.2 and matplotlib 3.10; with other versions the last digits of floating-point values and the bytes of the figures can differ.

The scripts in `analysis/extraction` document how the data in `results` were derived from the raw files of the runs: the Spark event log, the driver log and the metrics file of each run, a listing of the table folder and a NameNode log. These raw files are not part of the repository because of their size, so these scripts are provided for reference. The result files they wrote are in `results`.
