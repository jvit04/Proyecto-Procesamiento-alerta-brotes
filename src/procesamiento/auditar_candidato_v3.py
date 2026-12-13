"""Audita una reconstrucción retrospectiva sin suavizado futuro. Por defecto solo lee.
--crear guarda tres CSV candidatos nuevos, nunca sobreescribe V2.
"""
import argparse
import csv
import math
import statistics
import unicodedata
from collections import Counter, defaultdict
from datetime import date, timedelta
from pathlib import Path


def normalizar(s):
    return ''.join(c for c in unicodedata.normalize('NFD', s.strip().upper())
                   if unicodedata.category(c) != 'Mn')


def numero(x):
    try:
        v = float(x)
        return v if math.isfinite(v) else None
    except (ValueError, TypeError):
        return None


def clave(r):
    return int(r['anio']), int(r['se']), normalizar(r['provincia'])


def leer(base, nombre):
    with (base / nombre).open(encoding='utf-8-sig', newline='') as f:
        return list(csv.DictReader(f))


def acumulados(base, nombre, columna):
    out = defaultdict(set)
    for r in leer(base, nombre):
        v = numero(r.get(columna))
        if v is not None and v >= 0:
            out[clave(r)].add(v)
    return out


def reconstruir(base, enfermedad, fuentes, poblacion):
    nombre = f'incidencia_{enfermedad}_tasa.csv'
    originales = leer(base, nombre)
    resultados, resumen, claves = [], Counter(), set()
    for r in originales:
        a, s, p = k = clave(r)
        if k in claves:
            raise ValueError(f'Clave duplicada en {nombre}: {k}')
        claves.add(k)
        try:
            date.fromisocalendar(a, s, 1)
        except ValueError:
            resumen['ISO incompatible'] += 1
            continue
        origen = r.get('origen', 'convertida_de_casos').lower()
        if enfermedad == 'dengue' and origen not in {'tasa_msp', 'convertida_de_casos'}:
            raise ValueError(f'Origen inesperado: {origen}')
        es_tasa = enfermedad == 'dengue' and origen == 'tasa_msp'
        fuente = fuentes['tasas_d'] if es_tasa else fuentes['casos_d' if enfermedad == 'dengue' else 'casos_l']
        actual = fuente.get(k, set())
        previo = {0.0} if s == 1 else fuente.get((a, s-1, p), set())
        if len(actual) != 1 or len(previo) != 1:
            resumen['Acumulado ausente o ambiguo'] += 1
            continue
        acum, anterior = next(iter(actual)), next(iter(previo))
        delta = acum - anterior
        if delta < 0:
            resumen['Revision negativa'] += 1
            continue
        pob = poblacion.get(p)
        if not es_tasa and (pob is None or pob <= 0):
            resumen['Sin poblacion'] += 1
            continue
        factor = 1 if es_tasa else 100000 / pob
        dec = 2 if enfermedad == 'dengue' else 3
        fila = dict(r, provincia=p, tasa_acum=round(acum * factor, dec),
                    tasa_nueva=round(delta * factor, dec), gap_semanas=0)
        if enfermedad == 'dengue':
            fila['corregido'] = 0
        else:
            fila['casos_nuevos'] = delta
        resultados.append(fila)
        resumen['Reconstruible'] += 1
        original = numero(r.get('tasa_nueva'))
        if original is not None and abs(original - fila['tasa_nueva']) > .001:
            resumen['Incidencia diferente (subconjunto)'] += 1
    print(f'\n=== {enfermedad.upper()} ===')
    print('Original:', len(originales), '| Candidato:', len(resultados))
    print(dict(resumen))
    return resultados


def evaluar(filas, enfermedad):
    tasas = {clave(r): float(r['tasa_nueva']) for r in filas}
    historico = defaultdict(dict)
    for (a,s,p),v in tasas.items():
        if 2020 <= a <= 2023:
            historico[p,s][a] = v
    etiquetas = {}
    etiquetas_piso = {}
    piso = 1.0 if enfermedad == 'dengue' else .3
    for (a,s,p),v in tasas.items():
        refs = [x for anio,x in historico[p,s].items() if anio != a]
        if len(refs) < 3:
            continue
        limite = statistics.mean(refs) + 2 * statistics.pstdev(refs)
        b = int(v > limite)
        k = (p, date.fromisocalendar(a,s,1))
        etiquetas[k] = b
        etiquetas_piso[k] = int(b and v >= piso)
    print('Etiquetas semanales disponibles:', len(etiquetas))
    print('Etiquetas que cambian solo al quitar el piso:', sum(etiquetas[k] != etiquetas_piso[k] for k in etiquetas))
    for modo in ('estricto', 'positivo_parcial'):
        conteos = Counter()
        for a,s,p in tasas:
            t = date.fromisocalendar(a,s,1)
            fin = (t + timedelta(weeks=4)).isocalendar()[0]
            if 2020 <= a <= 2023 and fin <= 2023:
                particion = 'train'
            elif a == 2024 and fin == 2024:
                particion = 'validacion'
            elif 2025 <= a <= 2026 and fin <= 2026:
                particion = 'test'
            else:
                continue
            futuras = [etiquetas.get((p,t+timedelta(weeks=h))) for h in (2,3,4)]
            if None not in futuras:
                label = max(futuras)
            elif modo == 'positivo_parcial' and 1 in futuras:
                label = 1
            else:
                continue
            conteos[particion,label] += 1
        print(f'--- Horizontes {modo} ---')
        for p in ('train','validacion','test'):
            n0,n1 = conteos[p,0],conteos[p,1]
            print(f'{p:12} negativos={n0:4} positivos={n1:4} total={n0+n1:4}')


def clima_corregido(base):
    ch = {}
    for r in leer(base,'lluvia_chirps_semanal.csv'):
        k = clave(r)
        if k in ch:
            raise ValueError(f'CHIRPS duplicado: {k}')
        ch[k] = r
    filas = leer(base,'clima_provincias_semanal.csv')
    c = Counter()
    for r in filas:
        if r['fuente_lluvia'].strip().upper() != 'CHIRPS':
            continue
        ref = ch.get(clave(r))
        if ref is None or numero(ref.get('dias')) != 7 or numero(ref.get('lluvia_mm_chirps')) is None or numero(ref.get('lluvia_mm_chirps')) < 0:
            if r.get('lluvia_mm') not in (None,''):
                c['Lluvia invalidada por cobertura CHIRPS'] += 1
                if numero(r.get('dias')) == 7:
                    c['Antes marcada como completa'] += 1
            r['lluvia_mm'] = ''
    print('\n=== CLIMA ===')
    print('Filas:',len(filas), '|',dict(c))
    print('Temperatura, humedad y dias Open-Meteo: sin cambios.')
    return filas


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--base', type=Path, default=Path('data/processed_v2'))
    p.add_argument('--crear', action='store_true', help='Guardar candidatos en directorio nuevo')
    p.add_argument('--destino', type=Path, default=Path('data/candidato_v3'))
    a = p.parse_args()
    base = a.base
    if a.crear and a.destino.exists():
        raise FileExistsError(f'No se sobrescribe: {a.destino}')
    pob = {normalizar(r['provincia']):numero(r['poblacion']) for r in leer(base,'poblacion_provincias.csv')}
    fuentes = {k:acumulados(base,n,c) for k,n,c in [
        ('casos_d','casos_dengue_acumulado.csv','casos_acum'),
        ('tasas_d','tasas_dengue_acumulado.csv','tasa_acum'),
        ('casos_l','casos_leptospirosis_acumulado.csv','casos_acum')]}
    salida = {}
    for e in ('dengue','leptospirosis'):
        f = reconstruir(base,e,fuentes,pob)
        evaluar(f,e)
        salida[f'incidencia_{e}_tasa.csv'] = f
    salida['clima_provincias_semanal.csv'] = clima_corregido(base)
    if a.crear:
        a.destino.mkdir(parents=True,exist_ok=False)
        for nombre,filas in salida.items():
            if not filas:
                raise ValueError(f'Candidato sin filas: {nombre}')
            with (a.destino/nombre).open('x',encoding='utf-8',newline='') as f:
                w=csv.DictWriter(f,fieldnames=list(filas[0])); w.writeheader(); w.writerows(filas)
        print('\nCandidatos guardados:', a.destino)
    else:
        print('\nModo lectura: no se ha modificado ningun dataset.')
    print('Nota: conteos de horizonte antes de Spark, no incluyen control de features/densidad.')


if __name__ == '__main__':
    main()
