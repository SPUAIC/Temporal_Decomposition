# Data and code: How Table History Slows Streaming Appends

This repository accompanies the article *How Table History Slows Streaming Appends: A Temporal Decomposition of Micro-Batch Ingestion into Apache Iceberg and Delta Lake*. It contains the code and configuration of the ingestion pipeline, the scripts of the analysis, the data per micro-batch derived from the Spark event logs of all 96 runs, and the result files on which the tables and figures of the article are based.

## Contents

```
pipeline/
  delta_with_instrumentation/        consumer, configuration and launch command (Delta Lake 3.2.0)
  delta_without_instrumentation/     consumer that performs the append only
  iceberg_with_instrumentation/      consumer, configuration and launch command (Apache Iceberg 1.4.2)
  iceberg_without_instrumentation/   consumer that performs the append only
analysis_part01/ ... analysis_part10/  the analysis, split into ten folders
  code/                              scripts of the analysis (Python)
  results/                           results
    laeufe.csv                       list of the 96 runs
    jobklassen/                      one file per run, one row per micro-batch
    batches_mit_eventloganker/       one file per instrumented run, one row per micro-batch
    batches_ohne/                    one file per reference run, one row per micro-batch
    stagekennzahlen/                 one file per run, stage and task metrics per job
    jobs/                            two files per run: the Spark jobs and the stages
    schreibtasks/                    the tasks of the write stage, one row per task
    driverlog/                       extracts of the driver logs
    batches_mit/                     one file per instrumented run, append delimited by the in-process time readings
    abbildungen/                     the figures of the article
    *.csv, *_ausgabe.txt             result files and printed output of the scripts
```

The folders `analysis_part01` to `analysis_part10` form one tree that is split only to keep each folder below 100 files. To work with the analysis, copy the content of all ten folders into one folder, so that `code` and a single `results` folder lie side by side.

| Folder | Content |
|---|---|
| `analysis_part01` | `code`, result files |
| `analysis_part02` | result files, `results/abbildungen` |
| `analysis_part03` | `results/batches_mit` |
| `analysis_part04` | `results/batches_mit_eventloganker` |
| `analysis_part05` | `results/batches_ohne`, `results/driverlog`, `results/jobklassen` |
| `analysis_part06` | `results/jobklassen`, `results/jobs` |
| `analysis_part07`, `analysis_part08` | `results/jobs` |
| `analysis_part09` | `results/schreibtasks`, `results/stagekennzahlen` |
| `analysis_part10` | `results/stagekennzahlen` |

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

## Data per micro-batch

All times are in milliseconds. Unless stated otherwise they are taken from the Spark event log of the run.

- `batches_mit_eventloganker/<kennung>.csv` (instrumented runs) and `batches_ohne/<kennung>.csv` (reference runs) have the same columns. `b` is the number of the micro-batch and `rows` the number of records. `x_start` and `x_end` are the start and the end of the SQL execution of the append (anchors A0 and A3 of the article), `s_sub` and `s_end` the start and the end of the write stage (A1 and A2). `append`, `preWrite`, `physWrite`, `postWrite` and `preAppend` are the intervals of the article. `maxw` and `medw` are the duration of the slowest and of the median write task. `trig` and `addBatch` are the durations reported by the engine.
- `jobklassen/<kennung>.csv.gz` (all runs) holds one row per micro-batch (`batch`) with the number of records (`rc`), the intervals, and the jobs of the micro-batch grouped by class with their number and duration. In the files of the instrumented runs `A0` and `A3` are the two in-process time readings around the append call; the scripts replace them by the anchors from the event log (`code/daten_ev.py`) and keep the in-process readings for verification.
- `stagekennzahlen/<kennung>.csv.gz` holds stage and task metrics per job (records read and written, executor run time, CPU time).
- `jobs/<kennung>_jobs.csv.gz` holds one row per Spark job (submission and end time, job group, micro-batch, description, SQL execution, stages) and `jobs/<kennung>_stages.csv.gz` one row per stage with the sums over its tasks.
- `schreibtasks/<kennung>.csv.gz` holds one row per task of the write stage (launch and finish time, run time, CPU time, records, executor). The files exist for the 72 instrumented runs and the 18 reference runs at SF 50.
- `driverlog/commitreports/<application>.csv.gz` holds the commit reports that the Iceberg library writes to the driver log, one row per commit, for the 38 Iceberg runs with a complete driver log. `driverlog/delta/` and the files `driverlog/*_sf500_160_r*.csv` hold extracts of the driver logs of Delta Lake runs and of the reference runs at SF 500.
- `batches_mit/<kennung>.csv` (instrumented runs) holds the anchors and intervals per micro-batch with the append delimited by the two in-process time readings (`A0_ms`, `A3_ms`). `analyse_anker_alle.py` compares them with the anchors from the event log.

The scripts use micro-batches with `batch > 0` and more than 60 % of `mopt` records.

## Tables and figures

| Article | Result file in `results` | Script in `code` |
|---|---|---|
| Table 3 | `rq_laeufe.csv`, `rq_laeufe_ohne_messung.csv` | `analyse_rq.py` |
| Table 4, Figure 2 | `rq1_tabelle_aufbau_ev.csv`, `abbildungen/rq1_aufbau_append_ev.png` | `analyse_rq1_ev.py` |
| Table 5, Figure 3 | `rq1_tabelle_abhaengigkeit_ev.csv`, `abbildungen/rq1_physwrite_datensaetze_ev.png` | `analyse_rq1_ev.py` |
| Table 6, Figure 4 | `rq2_zustand_fit_ev.csv`, `abbildungen/rq2_zustand_commits_ev.png` | `analyse_rq2_ev.py` |
| Table 7 | `rq2_zyklus_zellen_laeufe_ev.csv` | `analyse_zyklus_zellen_laeufe_ev.py` |
| Figure 5 | `rq2_zyklus_position_laeufe_ev.csv`, `abbildungen/rq2_zyklus_postwrite_laeufe_ev.png` | `abbildung5_laeufe_ev.py` |
| Table 8 | `tabelle8_laeufe.csv` | `analyse_tabelle8_laeufe.py` |
| Table 9 | `zustandsabfragen_einzeln_zellen.csv` | `analyse_zustandsabfragen_einzeln.py` |
| Figure 6 | `abbildungen/zustandsabfragen.png` | `abbildung_zustandsabfragen.py` |
| Table 10 | `modell3_parameter.csv` | `analyse_modell3.py` |
| Figure 7, Table A5 | `abbildungen/rq3_sf500_mit_ohne.png`, `rq3_sf500_fenster.csv`, `rq3_sf500_zyklus.csv` | `analyse_rq3_sf500.py` |
| Table A2 | `rq3_zyklus.csv` | `analyse_rq3.py` |
| Table A3 | `rq2_deckung_sf_ev.csv` | `analyse_rq2_ev.py` |
| Table A4 | `rq3_append.csv` | `analyse_rq3.py` |
| Table A6 | `rq3_ebenen.csv` | `analyse_rq3.py` |
| Figure 1 | `abbildungen/messmodell_ev.png` | `abbildung_messmodell_ev.py` |

Tables 1, 2 and A1 are descriptive. The remaining scripts and result files belong to the numbers given in the text, for example the delayed write tasks (`analyse_verzoegerte_tasks_sf50.py`, `analyse_schreibtasks.py`), the slope in the first 900 commits (`analyse_steigung_900_laeufe.py`), the commits at position 0 of the Delta Lake period (`analyse_position0_append.py`), the commit reports of the Iceberg library (`analyse_commitreports_ev.py`) and the comparison of the in-process time readings with the anchors from the event log (`analyse_anker_alle.py`).

## Running the scripts

Python 3 with `pandas`, `numpy` and `matplotlib`. After the ten folders have been copied into one, run a script from `code`, for example:

```
cd code
python analyse_rq1_ev.py
```

The scripts read from and write to `results`. `laufliste.py` supplies the list of runs from `laeufe.csv`.

The following scripts run on the content of this repository alone. They reproduce the result files behind Tables 3 to 10 and A2 to A6 and draw Figures 2 to 7:

`analyse_rq.py`, `analyse_rq1_ev.py`, `analyse_rq2_ev.py`, `analyse_rq3.py`, `analyse_rq3_sf500.py`, `analyse_modell3.py`, `analyse_modell3_klassen.py`, `analyse_tabelle8_laeufe.py`, `analyse_zustandsabfragen_einzeln.py`, `analyse_zyklus_zellen_laeufe_ev.py`, `abbildung5_laeufe_ev.py`, `abbildung_zustandsabfragen.py`, `analyse_verzoegerte_tasks_sf50.py`, `analyse_steigung_900_laeufe.py`, `analyse_position0_append.py`, `analyse_tabelle8_position0_writestage.py`, `analyse_laeufe_gestoert.py`, `analyse_laeufe_gestoert_ohne_merge.py`, `analyse_verlauf_ohne.py`, `analyse_rq1_ohne.py`, `analyse_rq1_ohne_anlauf.py`, `analyse_unsicherheit_ev.py`, `analyse_verzoegerung_commit_ev.py`, `analyse_stagekennzahlen.py`, `analyse_anker_alle.py`, `analyse_commitreports_ev.py`, `analyse_driverlog.py`, `analyse_driverlog_delta.py`, `gegenlesen_zeit_vor_append.py`, `gegenlesen_ohnejob_sf50.py` and `weg_a_pruefung_anker.py`.

Two notes. The files `zustandsabfragen_einzeln_*` (Table 9) were produced with the scale factor as argument: `python analyse_zustandsabfragen_einzeln.py 500`; without the argument the script covers all scale factors. `rq_laeufe_ohne_messung.csv` holds the 18 reference runs at SF 50; `analyse_rq.py` now also writes the six reference runs at SF 500, and the 18 rows are unchanged.

The scripts `extract_*.py` and `rechne_*.py` document how the data per micro-batch were derived from the raw files of the runs (Spark event log, driver log and metric table of each run). They and the scripts that read these raw files directly expect the run folders named in `laeufe.csv`. `analyse_schreibtasks.py` expects task files for all 96 runs.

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
| Schreibtasks | write tasks |
| verzögert | delayed |
