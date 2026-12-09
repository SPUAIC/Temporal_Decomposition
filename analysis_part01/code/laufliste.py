#!/usr/bin/env python3
"""Liste aller Laeufe fuer die Analyse. Einzige Quelle: die Lauf-Ordner
    metriken/iceberg/repeat sf<SF> mopt <MOPT> <REP> [no metrics]   und   metriken/delta/repeat ...
Ordner mit 'superseded' und alles ausserhalb der Lauf-Ordner werden nicht beruecksichtigt.
Aufruf: laufliste.py   -> schreibt ../results/laeufe.csv und gibt eine Uebersicht aus."""
import os, sys, re, glob, csv
HIER = os.path.dirname(os.path.abspath(__file__))
METRIKEN = os.path.dirname(os.path.dirname(HIER))            # .../metriken
ERGEBNISSE = os.path.join(os.path.dirname(HIER), 'results')
MUSTER = re.compile(r'^repeat sf(\d+) mopt (\d+) (\d\d)( no metrics)?(?: rerun \w+)?$')   # Wiederholungslauf: Ordnername mit Zusatz ' rerun <Zeitstempel>'
def _details(folder):
    p = os.path.join(folder, 'run_details.txt')
    if not os.path.exists(p): return {}
    return dict(l.strip().split('=', 1) for l in open(p, encoding='utf-8') if '=' in l)
def _kennung(ev, folder):
    b = os.path.basename(ev)
    for s in ('.eventlog.json.gz', '.eventlog.gz', '.json.gz', '.gz'):
        if b.endswith(s): b = b[:-len(s)]; break
    if b == 'spark_eventlog':
        d = _details(folder); b = d['run_id'] + '__' + (d.get('application_id') or d.get('spark_application_id'))
    return b
def laeufe():
    out = []
    if not any(glob.glob(os.path.join(METRIKEN, fmt, 'repeat*')) for fmt in ('iceberg', 'delta')):
        # Ohne Lauf-Ordner (Repository): die Liste der Laeufe steht in results/laeufe.csv
        with open(os.path.join(ERGEBNISSE, 'laeufe.csv'), newline='', encoding='utf-8') as f:
            out = [dict(r, sf=int(r['sf']), mopt=int(r['mopt']), rep=int(r['rep']), eventlog_bytes=int(r['eventlog_bytes'])) for r in csv.DictReader(f)]
        return sorted(out, key=lambda r: (r['format'], r['messung'], r['sf'], r['mopt'], r['rep']))
    for fmt in ('iceberg', 'delta'):
        for folder in sorted(glob.glob(os.path.join(METRIKEN, fmt, 'repeat*'))):
            m = MUSTER.match(os.path.basename(folder))
            if not m or not os.path.isdir(folder): continue
            messung = m.group(4) is None
            ev = sorted(glob.glob(os.path.join(folder, '*eventlog*gz'))); mc = sorted(glob.glob(os.path.join(folder, 'metrics_ingestion*.csv')))
            if len(ev) == 0:   # Ordner in Vorbereitung (noch kein Event Log): wird uebergangen, nicht als Lauf gezaehlt
                print('Hinweis: Ordner ohne Event Log uebergangen: %s' % os.path.basename(folder), file=sys.stderr); continue
            if len(ev) != 1 or (messung and len(mc) != 1) or (not messung and mc):
                raise SystemExit('Ordner unvollstaendig oder mehrdeutig: %s (Event Logs %d, Metrikdateien %d)' % (folder, len(ev), len(mc)))
            out.append(dict(format=fmt, messung='mit' if messung else 'ohne', sf=int(m.group(1)), mopt=int(m.group(2)) * 1000, rep=int(m.group(3)),
                            kennung=_kennung(ev[0], folder), ordner=os.path.relpath(folder, METRIKEN), eventlog=os.path.basename(ev[0]),
                            eventlog_bytes=os.path.getsize(ev[0]), metrikdatei=os.path.basename(mc[0]) if mc else ''))
    k = [r['kennung'] for r in out]
    if len(set(k)) != len(k): raise SystemExit('Kennungen nicht eindeutig')
    return sorted(out, key=lambda r: (r['format'], r['messung'], r['sf'], r['mopt'], r['rep']))
def pfad(r, was):
    """Absoluter Pfad zu 'eventlog' oder 'metrikdatei' eines Laufs."""
    return os.path.join(METRIKEN, r['ordner'], r[was])
if __name__ == '__main__':
    L = laeufe(); os.makedirs(ERGEBNISSE, exist_ok=True)
    with open(os.path.join(ERGEBNISSE, 'laeufe.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=list(L[0])); w.writeheader(); w.writerows(L)
    import collections
    c = collections.Counter((r['format'], r['messung']) for r in L)
    for (fmt, m), n in sorted(c.items()): print('%-8s %s Messung: %d Laeufe' % (fmt, m, n))
    z = collections.Counter((r['format'], r['messung'], r['sf'], r['mopt']) for r in L)
    print('Zellen', len(z), '| Zellen mit genau 3 Laeufen', sum(1 for v in z.values() if v == 3), '| Laeufe gesamt', len(L))
