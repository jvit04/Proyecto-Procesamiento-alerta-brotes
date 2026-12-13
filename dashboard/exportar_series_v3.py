#!/usr/bin/env python3
"""Exporta observaciones históricas V3; no altera datos ni modelos."""
import argparse
import csv
import json
import math
import statistics
from collections import defaultdict
import unicodedata
from datetime import date, timedelta
from pathlib import Path

BASE = Path(__file__).resolve().parent

def norm(s):
    return ''.join(c for c in unicodedata.normalize('NFD', s.strip().upper()) if not unicodedata.combining(c))

def number(s):
    try:
        v = float(s)
        return v if math.isfinite(v) and v >= 0 else None
    except (TypeError, ValueError):
        return None

def read(root, filename, fields):
    result = {}
    skipped = 0
    with (root / filename).open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        required = {'anio', 'se', 'provincia', *fields}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError(f'{filename}: faltan columnas {required - set(reader.fieldnames or [])}')
        for row in reader:
            y, w, p = int(row['anio']), int(row['se']), norm(row['provincia'])
            try:
                date.fromisocalendar(y, w, 1)
            except ValueError:
                skipped += 1
                continue
            if not p or (y,w,p) in result:
                raise ValueError(f'{filename}: clave nula o duplicada {(y,w,p)}')
            result[y,w,p] = [number(row.get(k)) for k in fields]
    print(f'{filename}: {len(result)} registros ISO válidos; {skipped} excluidos')
    return result

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--origen', type=Path, default=BASE.parent/'data'/'candidato_v3')
    parser.add_argument('--destino', type=Path, default=BASE/'assets'/'series_v3.json')
    args = parser.parse_args()
    clima = read(args.origen, 'clima_provincias_semanal.csv', ['lluvia_mm','dias','temp_media','humedad'])
    # Satellite monthly reference: previous calendar month, never current/future month.
    agua = {}
    ruta_agua = BASE.parent/'data'/'processed_v2'/'agua_estancada_ecuador.csv'
    if ruta_agua.exists():
        with ruta_agua.open(encoding='utf-8-sig', newline='') as f:
            for r in csv.DictReader(f):
                v = number(r.get('pct_agua'))
                n = number(r.get('n_img'))
                if v is not None and v <= 100 and n is not None and n > 0:
                    agua[int(r['anio']),int(r['mes']),norm(r['provincia'])] = v
    out = {'schema_version': 3, 'fuente': 'data/candidato_v3', 'enfermedades': {}}
    for disease, inc, serie in [('dengue','incidencia_dengue_tasa.csv','serie_etiquetada.csv'), ('leptospirosis','incidencia_leptospirosis_tasa.csv','serie_etiquetada_leptospirosis.csv')]:
        tasas = read(args.origen, inc, ['tasa_nueva'])
        ref = defaultdict(list)
        for (y,w,p), (tasa,) in tasas.items():
            if 2020 <= y <= 2023 and tasa is not None:
                ref[w,p].append((y,tasa))
        limites = {}
        for y,w,p in set(tasas) | set(clima):
            valores = [v for a,v in ref[w,p] if a != y]
            if len(valores) >= 3:
                limites[y,w,p] = [statistics.mean(valores)+2*statistics.pstdev(valores)]
        years = {}
        # Conservar semanas climáticas aun cuando no exista observación epidemiológica.
        for y,w,p in sorted(set(tasas) | set(clima)):
            tasa = tasas.get((y,w,p), [None])[0]
            lim = limites.get((y,w,p), [None])[0]
            lluvia, dias, temp, humedad = clima.get((y,w,p), [None]*4)
            fecha = date.fromisocalendar(y,w,1)
            anterior = (fecha.replace(day=1) - timedelta(days=1))
            agua_ref = agua.get((anterior.year,anterior.month,p))
            if humedad is not None and humedad > 100: humedad = None
            # No presentar acumulados de semanas incompletas como totales semanales.
            if dias != 7:
                lluvia = None
            years.setdefault(str(y),{}).setdefault(p,[]).append([w,tasa,lim,lluvia,temp,humedad,agua_ref])
        out['enfermedades'][disease] = years
        print(f'{disease}: {len(years)} años; {sum(len(v) for a in years.values() for v in a.values())} filas de series')
    args.destino.parent.mkdir(parents=True, exist_ok=True)
    tmp = args.destino.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(out,ensure_ascii=False,separators=(',',':'),allow_nan=False),encoding='utf-8')
    tmp.replace(args.destino)
    print(f'VISIO: {args.destino} ({args.destino.stat().st_size:,} bytes)')

if __name__ == '__main__':
    main()
