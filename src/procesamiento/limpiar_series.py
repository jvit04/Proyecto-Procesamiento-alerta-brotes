"""
limpiar_series.py
=================
Convierte los ACUMULADOS extraídos de las gacetas en la serie SEMANAL, es decir,
el valor NUEVO de cada semana (lo que de verdad usa el modelo para detectar brotes).

Entradas (en data/processed/):
    casos_dengue_acumulado.csv   (2020-2024, unidad = CASOS)
    tasas_dengue_acumulado.csv   (2025-2026, unidad = TASA por 100 mil hab.)

Qué hace, por cada (año, provincia):
    1) Ordena por semana epidemiológica (SE).
    2) Fuerza que el acumulado NO baje con REGRESIÓN ISOTÓNICA: busca la secuencia
       no-decreciente más cercana a los datos (mínimos cuadrados, algoritmo PAVA).
       En un acumulado es imposible que una semana tenga menos que la anterior; si
       pasa, es un error de lectura del PDF. A diferencia de un simple "cummax" (que
       toma un pico como verdad y aplana lo que sigue), la isotónica reparte el error
       entre los vecinos. Se marca corregido=1 si el valor cambió más de 2%.
    3) Resta semanas consecutivas presentes -> valor NUEVO de la semana.
       - La primera semana disponible del año toma su propio acumulado.
       - Si faltan semanas en medio (huecos), se anota cuántas en gap_semanas
         para decidir más tarde si se interpola.
    El acumulado se reinicia cada AÑO, por eso se agrupa por (año, provincia).

Salida:
    data/processed/incidencia_dengue_semanal.csv
    columnas: anio, se, provincia, unidad, acum_limpio, nuevo, corregido, gap_semanas

Nota de unidad: 2020-2024 queda en CASOS nuevos y 2025-2026 en incremento de TASA.
La unificación a una sola unidad (tasa) se hará después, al traer la población INEC.

Uso:
    py -3 src/procesamiento/limpiar_series.py
"""
import csv
from pathlib import Path
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"


def filtro_mediana(valores, k=1):
    """Quita picos/valles SUELTOS (lecturas erróneas de un solo punto) sin tocar la
    tendencia. En el INTERIOR reemplaza cada punto por la mediana de su vecindario
    (en una serie monótona la mediana de 3 es el propio punto, así que no la altera;
    solo corrige un punto que se sale). Los EXTREMOS NO se promedian:

    - El ÚLTIMO punto se deja igual: es el total acumulado del año y hay que preservarlo
      (promediarlo lo desinflaría).
    - El PRIMER punto se baja solo si supera al siguiente: un acumulado no puede EMPEZAR
      por encima de la semana que sigue (eso pasa cuando un PDF cuela la tasa de otro año
      en la 1a fila). Se iguala al vecino."""
    n = len(valores)
    if n < 2 * k + 1:
        return list(valores)
    out = list(valores)
    for i in range(k, n - k):                       # solo interior
        vent = sorted(valores[i - k:i + k + 1])
        out[i] = vent[k]
    if out[0] > out[1]:                             # pico en la 1a semana
        out[0] = out[1]
    return out


def isotonica(valores):
    """Regresión isotónica (PAVA): la secuencia NO-decreciente más cercana a 'valores'
    por mínimos cuadrados. Junta "violadores adyacentes" promediándolos."""
    bloques = []  # cada bloque: [valor_medio, cantidad]
    for y in valores:
        v, c = float(y), 1
        while bloques and bloques[-1][0] > v:        # el bloque previo es mayor -> viola
            pv, pc = bloques.pop()
            v = (pv * pc + v * c) / (pc + c)          # se fusionan promediando
            c = pc + c
        bloques.append([v, c])
    salida = []
    for v, c in bloques:
        salida.extend([v] * c)
    return salida


def cargar(path, col_valor, unidad):
    """Lee un CSV de acumulados y devuelve tuplas (anio, se, provincia, valor, unidad)."""
    filas = []
    if not path.exists():
        print(f"  (aviso) no existe {path.name}, se omite")
        return filas
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if not r.get("se"):
                continue
            try:
                se = int(r["se"])
                val = float(r[col_valor])
            except (ValueError, KeyError):
                continue
            filas.append((r["anio"], se, r["provincia"], val, unidad))
    return filas


def main():
    datos = []
    datos += cargar(PROC / "casos_dengue_acumulado.csv", "casos_acum", "CASOS")
    datos += cargar(PROC / "tasas_dengue_acumulado.csv", "tasa_acum", "TASA")

    # Agrupar por (año, provincia, unidad): el acumulado se reinicia cada año.
    grupos = defaultdict(list)
    for anio, se, prov, val, uni in datos:
        grupos[(anio, prov, uni)].append((se, val))

    salida = []
    n_corr = 0
    for (anio, prov, uni), serie in grupos.items():
        # Una sola fila por semana (si hubo duplicados, el mayor).
        por_se = {}
        for se, val in serie:
            if se not in por_se or val > por_se[se]:
                por_se[se] = val
        semanas = sorted(por_se)

        # 2) Quitar picos sueltos (mediana) y luego forzar monotonía (isotónica).
        crudos = [por_se[se] for se in semanas]
        suaves = isotonica(filtro_mediana(crudos))
        acum_limpio, corr = {}, {}
        for se, crudo, suave in zip(semanas, crudos, suaves):
            acum_limpio[se] = suave
            cambio = abs(suave - crudo) / max(abs(crudo), 1.0) > 0.02
            corr[se] = cambio
            if cambio:
                n_corr += 1

        # 3) Restar semanas consecutivas -> valor nuevo.
        prev = None
        for se in semanas:
            if prev is None:
                nuevo, gap = acum_limpio[se], 0
            else:
                nuevo = acum_limpio[se] - acum_limpio[prev]
                gap = se - prev - 1
            if nuevo < 0:
                nuevo = 0.0
            salida.append({
                "anio": anio, "se": se, "provincia": prov, "unidad": uni,
                "acum_limpio": round(acum_limpio[se], 2),
                "nuevo": round(nuevo, 2),
                "corregido": int(corr[se]),
                "gap_semanas": gap,
            })
            prev = se

    salida.sort(key=lambda r: (r["anio"], r["provincia"], r["se"]))
    out = PROC / "incidencia_dengue_semanal.csv"
    with out.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "unidad",
                                          "acum_limpio", "nuevo", "corregido", "gap_semanas"])
        w.writeheader()
        w.writerows(salida)

    # Resumen
    con_gap = sum(1 for r in salida if r["gap_semanas"] > 0)
    print("================ LIMPIEZA ================")
    print(f"Filas semanales generadas: {len(salida)}")
    print(f"Correcciones de monotonía (acumulado que bajaba): {n_corr}")
    print(f"Semanas con hueco previo (gap>0): {con_gap}")
    print(f"Guardado en: {out.relative_to(RAIZ)}")


if __name__ == "__main__":
    main()
