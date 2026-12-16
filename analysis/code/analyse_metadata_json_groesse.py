#!/usr/bin/env python3
"""Groesse der Iceberg-Metadaten-Datei (v<N>.metadata.json) je Commit, Abschnitt 4.3.1.
Eingabe: results/iceberg_metadata_json_groesse.csv, je Version der Datei eine Zeile (v, bytes), aus einer rekursiven Auflistung des
Ordners metadata der Zieltabelle (hdfs dfs -ls -R) nach dem dritten Referenzlauf bei SF 500, MOPT 160k. Version v entsteht mit Commit v - 1.
Ausgabe: results/analyse_metadata_json_groesse_ausgabe.txt."""
import os, numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); E = os.path.join(os.path.dirname(H), 'results')
g = pd.read_csv(os.path.join(E, 'iceberg_metadata_json_groesse.csv')).sort_values('v'); c = g.v.values - 1; b = g.bytes.values.astype(float)
s, a = np.polyfit(c, b, 1); r2 = 1 - ((b - (a + s * c)) ** 2).sum() / ((b - b.mean()) ** 2).sum()
z = ['Versionen v1 bis v%d (Commits 0 bis %d)' % (g.v.max(), g.v.max() - 1), 'Wachstum je Commit: %.1f Bytes = %.3f KiB (lineare Anpassung, R2 = %.6f)' % (s, s / 1024, r2),
     'Groesse nach 9.000 Commits (v9001): %d Bytes = %.2f MiB' % (g.bytes[g.v == 9001].iloc[0], g.bytes[g.v == 9001].iloc[0] / 2 ** 20)]
print('\n'.join(z)); open(os.path.join(E, 'analyse_metadata_json_groesse_ausgabe.txt'), 'w', encoding='utf-8').write('\n'.join(z) + '\n')
