# -*- coding: utf-8 -*-
"""Exporta los datos que consume el dashboard: riesgo por provincia (dengue=modelo,
lepto=vigilancia observada) y series del canal endemico para el explorador."""
import csv, json, os, subprocess
from collections import defaultdict

base = os.path.dirname(__file__)
proc = os.path.join(base, '..', 'data', 'processed')
A = lambda f: os.path.join(proc, f)

# ---------- 1) RIESGO DENGUE (modelo, ultima semana 2026) ----------
def hdfs_cat(path):
    r = subprocess.run(['docker', 'exec', 'namenode', 'sh', '-c', 'hdfs dfs -cat ' + path],
                       capture_output=True, text=True)
    return r.stdout

riesgo = {'dengue': {}, 'leptospirosis': {}}
pred = hdfs_cat('/processed/predicciones_dengue/*.csv')
ult = {}
for row in csv.DictReader(pred.splitlines()):
    if row.get('anio') == '2026':
        p = row['provincia']; se = int(row['se']); pr = float(row['prob_brote'])
        if p not in ult or se > ult[p][0]:
            ult[p] = (se, pr)
for p, (se, pr) in ult.items():
    riesgo['dengue'][p] = round(pr, 3)

# ---------- 2) RIESGO LEPTO (vigilancia: ultima tasa vs umbral) ----------
lepto_rows = defaultdict(dict)
with open(A('serie_etiquetada_leptospirosis.csv'), encoding='utf-8') as f:
    for r in csv.DictReader(f):
        p = r['provincia']; y = int(r['anio']); se = int(r['se'])
        lepto_rows[p][(y, se)] = (float(r['tasa_nueva']), float(r['limite_sup']), int(r['brote']))
for p, d in lepto_rows.items():
    ks = sorted(d.keys())
    # ultima semana con umbral valido
    val = None
    for k in reversed(ks):
        t, lim, b = d[k]
        if lim > 0:
            val = min(1.0, t / lim / 1.5); break
    if val is None:
        val = 0.0
    riesgo['leptospirosis'][p] = round(val, 3)

json.dump(riesgo, open(os.path.join(base, 'assets', 'riesgo.json'), 'w', encoding='utf-8'), ensure_ascii=False)

# ---------- 3) CANAL para el explorador (ano de referencia 2024) ----------
def serie_de(path, anio):
    out = defaultdict(list)
    with open(path, encoding='utf-8') as f:
        for r in csv.DictReader(f):
            if int(r['anio']) == anio:
                out[r['provincia']].append([int(r['se']), round(float(r['tasa_nueva']), 1),
                                            round(float(r['limite_sup']), 1), int(r['brote'])])
    for p in out:
        out[p].sort()
    return out

canal = {
    'dengue': {'anio': 2024, 'prov': serie_de(A('serie_etiquetada.csv'), 2024)},
    'leptospirosis': {'anio': 2024, 'prov': serie_de(A('serie_etiquetada_leptospirosis.csv'), 2024)},
}
json.dump(canal, open(os.path.join(base, 'assets', 'canal.json'), 'w', encoding='utf-8'), ensure_ascii=False)

# ---------- 4) poblacion (para reportes) ----------
pobl = {}
with open(A('poblacion_provincias.csv'), encoding='utf-8') as f:
    for r in csv.DictReader(f):
        pobl[r['provincia']] = int(float(r[[c for c in r if c != 'provincia'][0]]))
json.dump(pobl, open(os.path.join(base, 'assets', 'poblacion.json'), 'w', encoding='utf-8'), ensure_ascii=False)

print('riesgo dengue prov:', len(riesgo['dengue']), ' lepto prov:', len(riesgo['leptospirosis']))
print('canal dengue prov:', len(canal['dengue']['prov']), ' lepto prov:', len(canal['leptospirosis']['prov']))
print('top dengue:', sorted(riesgo['dengue'].items(), key=lambda x: -x[1])[:3])
print('top lepto :', sorted(riesgo['leptospirosis'].items(), key=lambda x: -x[1])[:3])
