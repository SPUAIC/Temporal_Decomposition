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
    laeufe.csv                       list of the 96 runs
    jobklassen/                      one file per run, one row per micro-batch
    batches_mit_eventloganker/       one file per instrumented run, one row per micro-batch
    batches_ohne/                    one file per reference run, one row per micro-batch
    batches_mit/                     one file per instrumented run, append delimited by the in-process time readings
    stagekennzahlen/                 one file per run, stage and task metrics per job
    schreibtasks/                    the tasks of the write stage, one row per task
    driverlog/                       extracts of the driver logs
    lauf_ohne_idempotenz/            the further reference run without the two options of the idempotent write
    abbildungen/                     the figures of the article
    *.csv, *_ausgabe.txt             result files and printed output of the scripts
```

All runs use Spark 3.5.0 (Structured Streaming), Kafka as source and HDFS as storage. The settings are in `pipeline/*/config` and in Table A1 of the article.

## Runs

`results/laeufe.csv` lists the 96 runs: 72 instrumented runs (2 formats, 4 scale factors, 3 micro-batch sizes, 3 repetitions) and 24 reference runs without in-process instrumentation.

| Column | Meaning |
|---|---|
| `format` | `delta` or `iceberg` |
| `messung` | `mit` = with in-process instrumentation, `ohne` = without |
| `sf` | TPC-DS scale factor (50, 100, 200, 500) |
| `mopt` | `maxOffsetsPerTrigger`, records per micro-batch |
| `rep` | repetition (1 to 3) |
| `kennung` | run identifier; the files per run carry this name |
| `ordner`, `eventlog`, `eventlog_bytes`, `metrikdatei` | location and size of the raw files of the run |

`results/lauf_ohne_idempotenz/` holds the data of the further reference run described in Section 3.2 of the article (Delta Lake, SF 500, 160,000 records per micro-batch, append without the options `txnAppId` and `txnVersion`). It is not one of the 96 runs. Its consumer is `pipeline/delta_without_instrumentation/run_spark_consumer_delta_no_metrics.py` without the two lines that set these options.

## Data per micro-batch

All times are in milliseconds. Unless stated otherwise they are taken from the Spark event log of the run.

- `batches_mit_eventloganker/<kennung>.csv` (instrumented runs) and `batches_ohne/<kennung>.csv` (reference runs) have the same columns. `b` is the number of the micro-batch and `rows` the number of records. `x_start` and `x_end` are the start and the end of the SQL execution of the append (anchors A0 and A3 of the article), `s_sub` and `s_end` the start and the end of the write stage (A1 and A2). `append`, `preWrite`, `physWrite`, `postWrite` and `preAppend` are the intervals of the article. `maxw` and `medw` are the duration of the slowest and of the median write task. `trig` and `addBatch` are the durations reported by the engine.
- `jobklassen/<kennung>.csv.gz` (all runs) holds one row per micro-batch (`batch`) with the number of records (`rc`), the intervals, and the jobs of the micro-batch grouped by class with their number and duration. In the files of the instrumented runs `A0` and `A3` are the two in-process time readings around the append call; the scripts replace them by the anchors from the event log (`code/daten_ev.py`) and keep the in-process readings for verification.
- `stagekennzahlen/<kennung>.csv.gz` holds stage and task metrics per job (records read and written, executor run time, CPU time).
- `schreibtasks/<kennung>.csv.gz` holds one row per task of the write stage (launch and finish time, run time, CPU time, records, executor). The files exist for the 72 instrumented runs and the 18 reference runs at SF 50.
- `driverlog/commitreports/<application>.csv.gz` holds the commit reports that the Iceberg library writes to the driver log, one row per commit, for the 38 Iceberg runs with a complete driver log. `driverlog/delta/` and the files `driverlog/*_sf500_160_r*.csv` hold extracts of the driver logs of Delta Lake runs and of the reference runs at SF 500.
- `batches_mit/<kennung>.csv` (instrumented runs) holds the anchors and intervals per micro-batch with the append delimited by the two in-process time readings (`A0_ms`, `A3_ms`). `analyse_anker_alle.py` compares them with the anchors from the event log.

The scripts use micro-batches with `batch > 0` and more than 60 % of `mopt` records.

## Tables and figures

| Article | Result file in `results` | Script in `code` |
|---|---|---|
| Figure 1 | `abbildungen/messmodell_ev.png` | `abbildung_messmodell_ev.py` |
| Table 3 | `rq_laeufe.csv`, `rq_laeufe_ohne_messung.csv` | `analyse_rq.py` |
| Table 4, Figure 2 | `rq1_tabelle_aufbau_ev.csv`, `abbildungen/rq1_aufbau_append_ev.png` | `analyse_rq1_ev.py` |
| Table 5, Figure 3 | `rq1_tabelle_abhaengigkeit_ev.csv`, `abbildungen/rq1_physwrite_datensaetze_ev.png` | `analyse_rq1_ev.py` |
| Table 6, Figure 4 | `rq2_zustand_fit_ev.csv`, `abbildungen/rq2_zustand_commits_ev.png` | `analyse_rq2_ev.py` |
| Table 7 | `rq2_zyklus_zellen_laeufe_ev.csv` | `analyse_zyklus_zellen_laeufe_ev.py` |
| Figure 5 | `rq2_zyklus_position_laeufe_ev.csv`, `abbildungen/rq2_zyklus_postwrite_laeufe_ev.png` | `abbildung5_laeufe_ev.py` |
| Table 8 | `modell3_parameter.csv` | `analyse_modell3.py` |
| Figure 6, Table A5 | `abbildungen/rq3_sf500_mit_ohne.png`, `rq3_sf500_fenster.csv`, `rq3_sf500_zyklus.csv` | `analyse_rq3_sf500.py` |
| Table A2 | `rq3_zyklus.csv` | `analyse_rq3.py` |
| Table A3 | `rq2_deckung_sf_ev.csv` | `analyse_rq2_ev.py` |
| Table A4 | `rq3_append.csv` | `analyse_rq3.py` |
| Table A6 | `rq3_ebenen.csv` | `analyse_rq3.py` |

Tables 1, 2 and A1 are descriptive. The remaining scripts and result files belong to the numbers given in the text:

| Subject | Scripts in `code` |
|---|---|
| Anchors from the event log against the in-process time readings, order of the anchors | `analyse_anker_alle.py`, `analyse_anker_pruefungen.py` |
| Ranges between runs | `analyse_unsicherheit_ev.py` |
| Reference runs: dependence on the number of records, first commits of a run | `analyse_rq1_ohne.py`, `analyse_rq1_ohne_anlauf.py` |
| Records per commit, one cell of Table 4 | `analyse_datenmenge_je_commit.py`, `analyse_zelle_iceberg_sf200.py` |
| Driver logs, commit reports of the Iceberg library, stage and task metrics | `analyse_driverlog.py`, `analyse_driverlog_delta.py`, `analyse_commitreports_ev.py`, `analyse_stagekennzahlen.py` |
| Size of the Iceberg metadata file per commit | `analyse_metadata_json_groesse.py` |
| Commits at position 0 of the Delta Lake period | `analyse_position0_append.py` |
| Delayed write tasks and delayed commits, threshold of 250 ms, replication factor | `analyse_schreibtasks.py`, `analyse_verzoegerte_tasks_sf50.py`, `analyse_schwelle_250ms.py`, `analyse_verzoegerung_commit_ev.py`, `analyse_replikationsfaktor.py` |
| Queries of the table state (read path) | `analyse_lesepfad.py`, `analyse_zustandsabfragen_fenster.py` |
| Append and throughput over 9,000 commits without instrumentation | `analyse_verlauf_ohne.py` |
| Append duration as a function of batch size and table history | `analyse_modell3.py`, `analyse_modell3_klassen.py`, `analyse_modell3_wechsel.py`, `analyse_ausschluss_beziehung3.py` |
| With and without instrumentation | `analyse_rq3.py`, `analyse_rq3_sf500.py`, `analyse_steigung_900_laeufe.py`, `analyse_zeit_vor_append.py` |
| Run without the two options of the idempotent write | `analyse_lauf_ohne_idempotenz.py` |

Two result files come from logs of the cluster: `replikation_laeufe.csv` gives the HDFS replication factor of each run (`repl`) and its source (`quelle`), and `namenode_ablehnungen_iceberg_sf500_mopt160_r03.csv` holds one row per file whose completion the NameNode rejected once in the instrumented Iceberg run at SF 500 and 160,000 records, repetition 3 (kind of file, time of the rejection, time until the file was completed, micro-batch); `analyse_namenode_log_ausgabe.txt` holds the counts derived from it.

## Running the scripts

Python 3 with `pandas`, `numpy` and `matplotlib`. Run a script from `analysis/code`, for example:

```
cd analysis/code
python analyse_rq1_ev.py
```

The scripts read from and write to `analysis/results`; `laufliste.py` supplies the list of runs from `laeufe.csv`, and `daten_ev.py` the data per micro-batch with the anchors from the event log. Every script in `analysis/code` runs on the content of this repository alone and reproduces its result files and its printed output. The stored files were produced with Python 3.10, pandas 2.3, numpy 2.2 and matplotlib 3.10; with other versions the last digits of floating-point values and the bytes of the figures can differ.

The scripts in `analysis/extraction` document how the data in `results` were derived from the raw files of the runs: the Spark event log, the driver log and the metric table of each run, a listing of the table folder and a NameNode log. These raw files are not part of the repository because of their size, so these scripts are provided for reference. The result files they wrote are in `results`.

## Language

File names, column names and comments of the analysis are in German.

| German | English |
|---|---|
| Lauf, Läufe (`laeufe`) | run, runs |
| mit / ohne (Messung) | with / without in-process instrumentation |
| Kennung | run identifier |
| Ausgabe | printed output |
| Abbildung | figure |
| Zelle (`zellen`) | cell: format, scale factor and micro-batch size |
| Steigung | slope |
| Zustand | table state |
| Zyklus | period of ten commits (Delta Lake) |
| Zustandsabfragen | queries of the table state |
| Lesepfad | read path |
| Schreibtasks | write tasks |
| verzögert (`verzoegert`) | delayed |
| Schwelle | threshold |
| Zusammenführung (`zusammenfuehrungen`) | merge of manifests (Iceberg) |
| Replikationsfaktor | HDFS replication factor |
| Ablehnung (`ablehnungen`) | rejected completion of a file |
| Datenmenge | data volume |
| Verlauf | course over the commits of a run |
| Anker | anchor |
| Lauf ohne Idempotenz | run without the two options of the idempotent write |
