"""
canal_endemico.py
=================
Construye el CANAL ENDÉMICO del dengue y etiqueta los BROTES.

Idea (epidemiología clásica): para cada provincia y cada semana del año, se mira
cuánto dengue hubo en los años históricos (2020-2024) y se calcula:
    media  = promedio de la tasa nueva de esa semana en esos años
    desv   = desviación estándar
    límite = media + 2·desv      (la "zona normal" llega hasta aquí)
Si en un año la tasa nueva de esa semana SUPERA el límite, es un BROTE (hubo más
dengue del esperable para esa época del año en esa provincia).

Ese BROTE (sí/no) es la ETIQUETA que luego el modelo aprenderá a predecir.

Entrada:
    data/processed/incidencia_dengue_tasa.csv   (serie unificada en tasa/100k)

Salidas:
    data/processed/canal_endemico.csv    (provincia, se, n_anios, media, desv, limite_sup)
    data/processed/serie_etiquetada.csv  (anio, se, provincia, tasa_nueva, limite_sup,
                                          sobre_canal, brote)

Uso:
    py -3 src/procesamiento/canal_endemico.py
"""
import csv
import statistics
from pathlib import Path
from collections import defaultdict

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"

ANIOS_HIST = {"2020", "2021", "2022", "2023", "2024"}  # base para el canal
MIN_ANIOS = 3          # mínimo de años para que el canal sea confiable
PISO_TASA = 1.0        # piso de tasa/100k: por debajo no se declara brote (ruido)


def main():
    entrada = PROC / "incidencia_dengue_tasa.csv"
    filas = []
    with entrada.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            r["se"] = int(r["se"])
            r["tasa_nueva"] = float(r["tasa_nueva"])
            filas.append(r)

    # Por (provincia, semana): todas las tasas nuevas, año por año (2020-2026).
    por_clave = defaultdict(dict)   # (prov, se) -> {anio: tasa_nueva}
    for r in filas:
        por_clave[(r["provincia"], r["se"])][r["anio"]] = r["tasa_nueva"]

    # CANAL de referencia (para el dashboard): media+2σ con TODOS los años.
    canal = {}
    for clave, poraño in por_clave.items():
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

    # ETIQUETA de brote con LEAVE-ONE-OUT: cada año se compara contra el promedio
    # de los OTROS años, para que ningún año se juzgue a sí mismo y los brotes
    # queden repartidos en toda la serie (necesario para entrenar el modelo).
    etiquetadas = []
    n_brotes = 0
    for r in filas:
        clave = (r["provincia"], r["se"])
        poraño = por_clave[clave]
        otros = [v for a, v in poraño.items() if a != r["anio"]]
        if len(otros) < MIN_ANIOS:
            continue
        lim = statistics.mean(otros) + 2 * statistics.pstdev(otros)
        tasa = r["tasa_nueva"]
        brote = int(tasa > lim and tasa >= PISO_TASA)   # supera el canal y no es ruido
        n_brotes += brote
        etiquetadas.append({
            "anio": r["anio"], "se": r["se"], "provincia": r["provincia"],
            "tasa_nueva": round(tasa, 2), "limite_sup": round(lim, 2),
            "sobre_canal": round(tasa - lim, 2), "brote": brote,
        })

    etiquetadas.sort(key=lambda x: (x["anio"], x["provincia"], x["se"]))
    with (PROC / "serie_etiquetada.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["anio", "se", "provincia", "tasa_nueva",
                                          "limite_sup", "sobre_canal", "brote"])
        w.writeheader()
        w.writerows(etiquetadas)

    # Resumen
    por_anio = defaultdict(int)
    for e in etiquetadas:
        por_anio[e["anio"]] += e["brote"]
    print("================ CANAL ENDÉMICO Y BROTES ================")
    print(f"Pares (provincia, semana) con canal: {len(canal)}")
    print(f"Filas etiquetadas: {len(etiquetadas)}")
    print(f"Brotes detectados (total): {n_brotes}  "
          f"({100*n_brotes/len(etiquetadas):.1f}% de las semanas)")
    print("Brotes por año:")
    for a in sorted(por_anio):
        print(f"  {a}: {por_anio[a]}")
    print(f"\nGuardado: canal_endemico.csv y serie_etiquetada.csv")


if __name__ == "__main__":
    main()
