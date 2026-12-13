"""
canal_endemico.py
=================
Construye el CANAL ENDÉMICO de dengue y etiqueta los BROTES, SIN FUGA TEMPORAL.

Regla del examen (secciones 3.6 y 4.5):
    - Periodo de entrenamiento: 2020-2024 (incluye El Niño 2023-24).
    - Periodo de prueba:        2025-2026.
    - Brote = la semana supera el canal endémico (media + 2σ).

Para que la evaluación sea honesta, el canal endémico se calcula UNA SOLA VEZ
con los años 2020-2024 (base histórica). Las etiquetas:

    * 2020-2024 (entrenamiento): leave-one-out DENTRO de 2020-2024, para
      repartir los brotes a lo largo de la serie y que ningún año se juzgue
      a sí mismo.
    * 2025-2026 (prueba): se comparan contra el canal fijo 2020-2024. En
      este tramo no hay leave-one-out: queremos saber si los años nuevos
      están sobre lo esperable según la historia, sin que ellos mismos
      alteren el umbral.

Entrada:
    data/processed/incidencia_dengue_tasa.csv

Salidas:
    data/processed/canal_endemico.csv      (provincia, se, n_anios, media, desv,
                                            limite_sup)   -> SOLO con 2020-2024
    data/processed/serie_etiquetada.csv    (anio, se, provincia, tasa_nueva,
                                            limite_sup, sobre_canal, brote,
                                            particion)

Uso:
    py -3 src/procesamiento/canal_endemico.py
"""
import csv
import statistics
from pathlib import Path
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"

ANIOS_HIST = {"2020", "2021", "2022", "2023", "2024"}  # base del canal (train)
ANIOS_TEST = {"2025", "2026"}
MIN_ANIOS = 3          # mínimo de años para que el canal sea confiable
PISO_TASA = 1.0        # piso de tasa/100k: por debajo no se declara brote


def main():
    entrada = PROC / "incidencia_dengue_tasa.csv"
    filas = []
    with entrada.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            r["se"] = int(r["se"])
            r["tasa_nueva"] = float(r["tasa_nueva"])
            filas.append(r)

    # Base histórica por (provincia, semana): SOLO 2020-2024.
    hist = defaultdict(dict)   # (prov, se) -> {anio: tasa}
    for r in filas:
        if r["anio"] in ANIOS_HIST:
            hist[(r["provincia"], r["se"])][r["anio"]] = r["tasa_nueva"]

    # CANAL FIJO: media + 2σ con 2020-2024.
    canal = {}
    for clave, poraño in hist.items():
        vals = list(poraño.values())
        if len(vals) < MIN_ANIOS:
            continue
        media = statistics.mean(vals)
        desv = statistics.pstdev(vals)
        canal[clave] = (len(vals), media, desv, media + 2 * desv)

    with (PROC / "canal_endemico.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["provincia", "se", "n_anios", "media", "desv", "limite_sup"])
        for (prov, se), (n, m, d, lim) in sorted(canal.items()):
            w.writerow([prov, se, n, round(m, 2), round(d, 2), round(lim, 2)])

    # ETIQUETADO
    etiquetadas = []
    n_brotes = 0
    for r in filas:
        clave = (r["provincia"], r["se"])
        poraño = hist.get(clave, {})
        tasa = r["tasa_nueva"]

        if r["anio"] in ANIOS_HIST:
            # Train: leave-one-out dentro de 2020-2024.
            otros = [v for a, v in poraño.items() if a != r["anio"]]
            if len(otros) < MIN_ANIOS:
                continue
            lim = statistics.mean(otros) + 2 * statistics.pstdev(otros)
            particion = "train"
        elif r["anio"] in ANIOS_TEST:
            # Test: contra canal fijo 2020-2024. Sin fuga.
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
            "tasa_nueva": round(tasa, 2), "limite_sup": round(lim, 2),
            "sobre_canal": round(tasa - lim, 2), "brote": brote,
            "particion": particion,
        })

    etiquetadas.sort(key=lambda x: (x["anio"], x["provincia"], x["se"]))
    with (PROC / "serie_etiquetada.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_nueva",
                                          "limite_sup", "sobre_canal", "brote",
                                          "particion"])
        w.writeheader()
        w.writerows(etiquetadas)

    # Resumen
    por_anio = defaultdict(int)
    for e in etiquetadas:
        por_anio[e["anio"]] += e["brote"]
    print("================ CANAL ENDÉMICO Y BROTES (sin fuga) ================")
    print(f"Canal fijo (2020-2024): {len(canal)} pares (provincia, semana)")
    print(f"Filas etiquetadas: {len(etiquetadas)}")
    print(f"Brotes totales: {n_brotes} ({100*n_brotes/len(etiquetadas):.1f}% de las semanas)")
    print("Brotes por año:")
    for a in sorted(por_anio):
        tag = "train" if a in ANIOS_HIST else "test"
        print(f"  {a} ({tag:5}): {por_anio[a]}")
    print("\nGuardado: canal_endemico.csv y serie_etiquetada.csv")


if __name__ == "__main__":
    main()
