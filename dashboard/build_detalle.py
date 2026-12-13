# -*- coding: utf-8 -*-
"""Genera assets/detalle.json: estado operativo por provincia (semana activa)
+ serie últimas 20 semanas de casos vs umbral, para el panel lateral del mapa."""
import csv, json, os, collections

base = os.path.dirname(__file__)
proc = os.path.join(base, '..', 'data', 'processed')

def leer(nombre):
    with open(os.path.join(proc, nombre), encoding='utf-8') as f:
        return list(csv.DictReader(f))

def flotar(x, por_defecto=None):
    try: return float(x)
    except: return por_defecto

clima = leer('clima_provincias_semanal.csv')
agua  = leer('agua_estancada_semanal.csv')

# estado por provincia en la semana ACTIVA (la última disponible de 2026)
ult_anio = max(int(r['anio']) for r in clima)
ult_semana = max(int(r['se']) for r in clima if int(r['anio']) == ult_anio)
print(f'Semana activa: SE {ult_semana} / {ult_anio}')

# clima ult 4 semanas acumulado por provincia (anio=ult_anio, se en ult_semana-3..ult_semana)
rango = {(ult_anio, s) for s in range(max(1, ult_semana-3), ult_semana+1)}
lluvia_4s = collections.defaultdict(float); temp_vals = collections.defaultdict(list)
hum_vals = collections.defaultdict(list)
for r in clima:
    k = (int(r['anio']), int(r['se']))
    if k in rango:
        p = r['provincia']
        lluvia_4s[p] += flotar(r['lluvia_mm'], 0)
        t = flotar(r['temp_media']);
        if t is not None: temp_vals[p].append(t)
        h = flotar(r['humedad']);
        if h is not None: hum_vals[p].append(h)

# agua: usamos la última semana disponible del año activo
agua_actual = {}
for r in agua:
    if int(r['anio']) == ult_anio:
        agua_actual[r['provincia']] = flotar(r['agua_pct'])

# serie últimas 20 semanas y año entero (canal endémico) por provincia y enfermedad
def serie_etiquetada(path):
    rows = []
    with open(os.path.join(proc, path), encoding='utf-8') as f:
        rows = list(csv.DictReader(f))
    # columnas: anio, se, provincia, tasa_nueva, limite_sup, brote, (otras)
    por_prov = collections.defaultdict(list)
    for r in rows:
        try:
            anio = int(r['anio']); se = int(r['se'])
            tasa = flotar(r.get('tasa_nueva', r.get('tasa')))
            lim  = flotar(r.get('limite_sup'))
            brote = int(flotar(r.get('brote', 0)) or 0)
            if tasa is None or lim is None: continue
            por_prov[r['provincia']].append((anio, se, tasa, lim, brote))
        except: pass
    # ordena y toma últimas 20 + año entero del año activo
    out = {}
    for p, serie in por_prov.items():
        serie.sort()
        ult20 = serie[-20:]
        # año completo del año activo si existe
        anio_serie = [s for s in serie if s[0] == ult_anio]
        tasa_actual = ult20[-1][2] if ult20 else None
        out[p] = {
            'tasa_actual': round(tasa_actual, 2) if tasa_actual is not None else None,
            's20': [[f"{s[0]}·SE{s[1]:02d}", s[2], s[3], s[4]] for s in ult20],
            'anio': [[s[1], s[2], s[3], s[4]] for s in anio_serie]
        }
    return out

serie_den = serie_etiquetada('serie_etiquetada.csv')
serie_lep = serie_etiquetada('serie_etiquetada_leptospirosis.csv')

def avg(l): return round(sum(l)/len(l), 1) if l else None

# riesgo actual del modelo (ya existe)
riesgo = json.load(open(os.path.join(base, 'assets', 'riesgo.json'), encoding='utf-8'))

# arma el detalle por enfermedad y por provincia
def arma(dis, serie_mod):
    out = {}
    for p, prob in riesgo[dis].items():
        s = serie_mod.get(p, {})
        out[p] = {
            'prob': prob,
            'tasa_actual': s.get('tasa_actual'),
            'lluvia_4s': round(lluvia_4s.get(p, 0), 1) if p in lluvia_4s else None,
            'temp': avg(temp_vals.get(p, [])),
            'humedad': avg(hum_vals.get(p, [])),
            'agua_pct': round(agua_actual.get(p), 2) if agua_actual.get(p) is not None else None,
            's20': s.get('s20', []),
            'anio': s.get('anio', []),
        }
    return out

detalle = {
    'se': ult_semana,
    'anio': ult_anio,
    'dengue': arma('dengue', serie_den),
    'leptospirosis': arma('leptospirosis', serie_lep),
}

out_path = os.path.join(base, 'assets', 'detalle.json')
with open(out_path, 'w', encoding='utf-8') as f:
    json.dump(detalle, f, ensure_ascii=False, separators=(',', ':'))
print(f'OK → {out_path}  ({os.path.getsize(out_path)} bytes)')
