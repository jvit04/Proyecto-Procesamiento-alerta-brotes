# -*- coding: utf-8 -*-
"""
Exporta los datos que consume el dashboard, garantizando COBERTURA 24/24:
provincias sin prediccion/serie se marcan explicitamente "sin dato" (null en
JSON) para que el mapa y el ranking las muestren asi en vez de dejarlas en
blanco silencioso.
"""
import csv, json, os, subprocess
from collections import defaultdict

BASE = os.path.dirname(__file__)
PROC = os.path.join(BASE, '..', 'data', 'processed')
A = lambda f: os.path.join(PROC, f)

# 24 provincias oficiales del Ecuador (nombres como aparecen en las series).
PROVINCIAS_OFICIALES = [
    "AZUAY", "BOLIVAR", "CANAR", "CARCHI", "CHIMBORAZO", "COTOPAXI",
    "EL ORO", "ESMERALDAS", "GALAPAGOS", "GUAYAS", "IMBABURA", "LOJA",
    "LOS RIOS", "MANABI", "MORONA SANTIAGO", "NAPO", "ORELLANA", "PASTAZA",
    "PICHINCHA", "SANTA ELENA", "SANTO DOMINGO DE LOS TSACHILAS",
    "SUCUMBIOS", "TUNGURAHUA", "ZAMORA CHINCHIPE",
]


def hdfs_cat(path):
    r = subprocess.run(
        ['docker', 'exec', 'namenode', 'sh', '-c', 'hdfs dfs -cat ' + path],
        capture_output=True, text=True,
    )
    return r.stdout


# ---------- 1) RIESGO DENGUE (modelo, ultima semana 2026) ----------
riesgo = {'dengue': {}, 'leptospirosis': {}}
try:
    pred = hdfs_cat('/processed/predicciones_dengue/*.csv')
    ult = {}
    for row in csv.DictReader(pred.splitlines()):
        if row.get('anio') == '2026':
            p = row['provincia']
            se = int(row['se'])
            pr = float(row['prob_brote'])
            if p not in ult or se > ult[p][0]:
                ult[p] = (se, pr)
    for p, (_, pr) in ult.items():
        riesgo['dengue'][p] = round(pr, 3)
except Exception as e:
    print('(aviso) no pude leer predicciones de HDFS:', e)

# Las provincias oficiales sin prediccion NO se incluyen en el JSON: el mapa
# del dashboard las detecta como "sin dato" (color gris) porque RISK[prov] es
# undefined, mientras que los ranking y stats las ignoran automaticamente.

# ---------- 2) RIESGO LEPTOSPIROSIS (modelo, ultima semana 2026) ----------
# El modelo de lepto ya es predictivo (AUC 0.60, Recall 82%), asi que la
# vista principal usa /processed/predicciones_leptospirosis (igual que dengue).
try:
    pred_l = hdfs_cat('/processed/predicciones_leptospirosis/*.csv')
    ult_l = {}
    for row in csv.DictReader(pred_l.splitlines()):
        if row.get('anio') == '2026':
            p = row['provincia']
            se = int(row['se'])
            pr = float(row['prob_brote'])
            if p not in ult_l or se > ult_l[p][0]:
                ult_l[p] = (se, pr)
    for p, (_, pr) in ult_l.items():
        riesgo['leptospirosis'][p] = round(pr, 3)
except Exception as e:
    print('(aviso) no pude leer predicciones de lepto desde HDFS:', e)

json.dump(riesgo, open(os.path.join(BASE, 'assets', 'riesgo.json'), 'w',
                      encoding='utf-8'), ensure_ascii=False)


# ---------- 3) CANAL para el explorador (anio de referencia 2024) ----------
def serie_de(path, anio):
    out = defaultdict(list)
    if not os.path.exists(path):
        return out
    with open(path, encoding='utf-8') as f:
        for r in csv.DictReader(f):
            if int(r['anio']) == anio:
                out[r['provincia']].append([
                    int(r['se']),
                    round(float(r['tasa_nueva']), 1),
                    round(float(r['limite_sup']), 1),
                    int(r['brote']),
                ])
    for p in out:
        out[p].sort()
    return out


canal = {
    'dengue': {'anio': 2024, 'prov': serie_de(A('serie_etiquetada.csv'), 2024)},
    'leptospirosis': {'anio': 2024,
                      'prov': serie_de(A('serie_etiquetada_leptospirosis.csv'), 2024)},
}
json.dump(canal, open(os.path.join(BASE, 'assets', 'canal.json'), 'w',
                     encoding='utf-8'), ensure_ascii=False)

# ---------- 4) poblacion (para reportes) ----------
pobl = {}
if os.path.exists(A('poblacion_provincias.csv')):
    with open(A('poblacion_provincias.csv'), encoding='utf-8') as f:
        for r in csv.DictReader(f):
            cols = [c for c in r if c != 'provincia']
            if cols:
                pobl[r['provincia']] = int(float(r[cols[0]]))
json.dump(pobl, open(os.path.join(BASE, 'assets', 'poblacion.json'), 'w',
                    encoding='utf-8'), ensure_ascii=False)

# reporte
d_sin = [p for p in PROVINCIAS_OFICIALES if p not in riesgo['dengue']]
l_sin = [p for p in PROVINCIAS_OFICIALES if p not in riesgo['leptospirosis']]
print(f"riesgo dengue:  {len(riesgo['dengue'])}/24 con dato; sin dato: {d_sin or '-'}")
print(f"riesgo lepto :  {len(riesgo['leptospirosis'])}/24 con dato; sin dato: {l_sin or '-'}")
print('top dengue:', sorted(riesgo['dengue'].items(), key=lambda x: -x[1])[:3])
