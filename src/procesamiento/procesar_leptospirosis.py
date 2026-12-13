"""
procesar_leptospirosis.py
=========================
Hace, en un solo paso, lo mismo que para dengue hicieron limpiar_series + unificar_tasa
+ canal_endemico, pero para LEPTOSPIROSIS (que viene toda en CASOS, un solo archivo).

Entrada:
    data/processed/casos_leptospirosis_acumulado.csv  (anio, se, provincia, casos_acum)
    data/processed/poblacion_provincias.csv           (población base MSP)

Pasos, por cada (año, provincia):
    1) Limpia el acumulado: filtro de mediana (quita picos sueltos) + regresión
       isotónica (fuerza que no baje). Reusa las funciones de limpiar_series.py.
    2) Resta semanas consecutivas -> casos NUEVOS de la semana.
    3) Convierte a TASA por 100 mil hab.: tasa = casos / población × 100.000.
    4) Canal endémico (media+2σ) y etiqueta de BROTE con leave-one-out, igual que dengue.

Nota honesta: la leptospirosis es MUY poco frecuente (decenas a ~1.400 casos al año en
todo el país), así que la serie provincial es escasa y el canal es más ruidoso que el de
dengue. El umbral PISO_TASA evita declarar "brote" por un caso suelto.

Salidas:
    data/processed/incidencia_leptospirosis_tasa.csv
    data/processed/canal_leptospirosis.csv
    data/processed/serie_etiquetada_leptospirosis.csv

Uso:
    py -3 src/procesamiento/procesar_leptospirosis.py
"""
import csv
import statistics
import sys
from pathlib import Path
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"
sys.path.insert(0, str(RAIZ / "src" / "procesamiento"))
from limpiar_series import filtro_mediana, isotonica   # reuso de la limpieza

ANIOS_HIST = {"2020", "2021", "2022", "2023", "2024"}   # base del canal (train)
ANIOS_TEST = {"2025", "2026"}
MIN_ANIOS = 3
PISO_TASA = 0.3        # tasa/100k mínima para declarar brote (lepto es rara -> piso bajo)


def cargar_poblacion():
    pob = {}
    with (PROC / "poblacion_provincias.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            pob[r["provincia"]] = float(r["poblacion"])
    return pob


def main():
    pob = cargar_poblacion()

    # --- cargar acumulados ---
    grupos = defaultdict(dict)   # (anio, prov) -> {se: casos_acum}
    with (PROC / "casos_leptospirosis_acumulado.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if not r.get("se"):
                continue
            try:
                se, val = int(r["se"]), float(r["casos_acum"])
            except ValueError:
                continue
            g = grupos[(r["anio"], r["provincia"])]
            if se not in g or val > g[se]:
                g[se] = val

    # --- limpiar + diferenciar + convertir a tasa ---
    filas = []
    sin_pob = set()
    for (anio, prov), por_se in grupos.items():
        if prov not in pob:
            sin_pob.add(prov)
            continue
        factor = 100_000 / pob[prov]
        semanas = sorted(por_se)
        crudos = [por_se[se] for se in semanas]
        suaves = isotonica(filtro_mediana(crudos))
        acum = dict(zip(semanas, suaves))
        prev = None
        for se in semanas:
            if prev is None:
                nuevo, gap = acum[se], 0
            else:
                nuevo = max(0.0, acum[se] - acum[prev])
                gap = se - prev - 1
            filas.append({
                "anio": anio, "se": se, "provincia": prov,
                "tasa_acum": round(acum[se] * factor, 3),
                "tasa_nueva": round(nuevo * factor, 3),
                "casos_nuevos": round(nuevo, 1),
                "gap_semanas": gap,
            })
            prev = se

    filas.sort(key=lambda x: (x["anio"], x["provincia"], x["se"]))
    with (PROC / "incidencia_leptospirosis_tasa.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_acum",
                                          "tasa_nueva", "casos_nuevos", "gap_semanas"])
        w.writeheader()
        w.writerows(filas)

    # --- canal endémico FIJO con 2020-2024 (sin fuga de prueba) ---
    hist = defaultdict(dict)   # (prov, se) -> {anio: tasa_nueva}  SOLO train
    for r in filas:
        if r["anio"] in ANIOS_HIST:
            hist[(r["provincia"], r["se"])][r["anio"]] = r["tasa_nueva"]

    canal = {}
    for clave, poraño in hist.items():
        vals = list(poraño.values())
        if len(vals) < MIN_ANIOS:
            continue
        m, d = statistics.mean(vals), statistics.pstdev(vals)
        canal[clave] = (len(vals), m, d, m + 2 * d)

    with (PROC / "canal_leptospirosis.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["provincia", "se", "n_anios", "media", "desv", "limite_sup"])
        for (prov, se), (n, m, d, lim) in sorted(canal.items()):
            w.writerow([prov, se, n, round(m, 3), round(d, 3), round(lim, 3)])

    # Etiqueta: train 2020-2024 con leave-one-out dentro de ese rango;
    # test 2025-2026 contra el canal fijo (sin fuga).
    etiquetadas, n_brotes = [], 0
    for r in filas:
        clave = (r["provincia"], r["se"])
        poraño = hist.get(clave, {})
        tasa = r["tasa_nueva"]

        if r["anio"] in ANIOS_HIST:
            otros = [v for a, v in poraño.items() if a != r["anio"]]
            if len(otros) < MIN_ANIOS:
                continue
            lim = statistics.mean(otros) + 2 * statistics.pstdev(otros)
            particion = "train"
        elif r["anio"] in ANIOS_TEST:
            if clave not in canal:
                continue
            lim = canal[clave][3]
            particion = "test"
        else:
            continue

        brote = int(tasa > lim and tasa >= PISO_TASA)
        n_brotes += brote
        etiquetadas.append({
            "anio": r["anio"], "se": r["se"], "provincia": r["provincia"],
            "tasa_nueva": round(tasa, 3), "limite_sup": round(lim, 3),
            "sobre_canal": round(tasa - lim, 3), "brote": brote,
            "particion": particion,
        })

    etiquetadas.sort(key=lambda x: (x["anio"], x["provincia"], x["se"]))
    with (PROC / "serie_etiquetada_leptospirosis.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_nueva",
                                          "limite_sup", "sobre_canal", "brote",
                                          "particion"])
        w.writeheader()
        w.writerows(etiquetadas)

    por_anio = defaultdict(int)
    for e in etiquetadas:
        por_anio[e["anio"]] += e["brote"]
    print("================ LEPTOSPIROSIS: TASA + CANAL + BROTES ================")
    print(f"Filas semanales: {len(filas)}   pares (prov,se) con canal: {len(canal)}")
    print(f"Filas etiquetadas: {len(etiquetadas)}")
    if etiquetadas:
        print(f"Brotes: {n_brotes} ({100*n_brotes/len(etiquetadas):.1f}%)")
        print("Brotes por año:", {a: por_anio[a] for a in sorted(por_anio)})
    if sin_pob:
        print("(aviso) sin población:", sorted(sin_pob))


if __name__ == "__main__":
    main()
