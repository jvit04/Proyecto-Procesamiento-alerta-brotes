# -*- coding: utf-8 -*-
"""Regenera assets/canal.json con datos de varios años (2023, 2024, 2025, 2026)
para que el dashboard permita elegir el año en la sección Canal endémico."""
import csv, json, os, collections

base = os.path.dirname(__file__)
proc = os.path.join(base, '..', 'data', 'processed')

def leer_serie(path):
    rows = []
    with open(os.path.join(proc, path), encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
    por_anio_prov = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in rows:
        try:
            anio = int(r['anio']); se = int(r['se'])
            tasa = float(r.get('tasa_nueva', r.get('tasa', 0)))
            lim  = float(r.get('limite_sup', 0))
            brote = int(float(r.get('brote', 0)) or 0)
            por_anio_prov[anio][r['provincia']].append([se, round(tasa, 2), round(lim, 2), brote])
        except: pass
    for a in por_anio_prov:
        for p in por_anio_prov[a]:
            por_anio_prov[a][p].sort()
    return por_anio_prov

def arma(dis_data, anios):
    """dis_data: dict[anio][prov] -> lista. Devuelve estructura por año."""
    out = {'anios': anios, 'por_anio': {}, 'anio': anios[-1], 'prov': {}}
    for a in anios:
        out['por_anio'][str(a)] = {p: dis_data[a][p] for p in dis_data[a]}
    # mantiene la compatibilidad vieja: 'prov' y 'anio' apuntan al último año
    out['prov'] = out['por_anio'][str(anios[-1])]
    return out

den = leer_serie('serie_etiquetada.csv')
lep = leer_serie('serie_etiquetada_leptospirosis.csv')
anios = sorted(set(den.keys()) & set(lep.keys()))
# recortamos a los años que tienen sentido como vista (2023 en adelante)
anios_vista = [a for a in anios if a >= 2023]

canal = {
    'dengue': arma(den, anios_vista),
    'leptospirosis': arma(lep, anios_vista),
}
out = os.path.join(base, 'assets', 'canal.json')
with open(out, 'w', encoding='utf-8') as f:
    json.dump(canal, f, ensure_ascii=False, separators=(',', ':'))
print(f'OK → {out}  años: {anios_vista}')
