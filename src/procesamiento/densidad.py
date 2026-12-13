"""
densidad.py
===========
Calcula la DENSIDAD POBLACIONAL (habitantes por km2) de cada provincia, que es una de las
variables mínimas del modelo: donde vive más gente junta, una enfermedad se propaga distinto.

densidad = poblacion / area_km2

- poblacion: de data/processed/poblacion_provincias.csv (ya calculada antes)
- area_km2 : superficie oficial de cada provincia (INEC), tabla fija de abajo

Salida:
    data/processed/densidad_provincias.csv
    columnas: provincia, poblacion, area_km2, densidad

Uso:
    py -3 src/procesamiento/densidad.py
"""
import csv
from pathlib import Path

RAIZ = Path(__file__).resolve().parents[2]
PROC = RAIZ / "data" / "processed"

# Superficie oficial aproximada por provincia, en km2 (INEC / divisiones provinciales).
AREA_KM2 = {
    "GUAYAS": 15430, "PICHINCHA": 9494, "MANABI": 18400, "LOS RIOS": 7205,
    "AZUAY": 8639, "EL ORO": 5879, "ESMERALDAS": 16132, "TUNGURAHUA": 3335,
    "SANTO DOMINGO DE LOS TSACHILAS": 3857, "IMBABURA": 4599, "LOJA": 11027,
    "COTOPAXI": 6085, "CHIMBORAZO": 6500, "SANTA ELENA": 3763, "CANAR": 3146,
    "MORONA SANTIAGO": 24059, "BOLIVAR": 3945, "SUCUMBIOS": 18612, "ORELLANA": 21692,
    "CARCHI": 3790, "NAPO": 13271, "PASTAZA": 29520, "ZAMORA CHINCHIPE": 10556,
    "GALAPAGOS": 8010,
}


def main():
    pobl = {}
    with (PROC / "poblacion_provincias.csv").open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            pobl[r["provincia"].strip().upper()] = float(r["poblacion"])

    filas = []
    for prov, area in AREA_KM2.items():
        p = pobl.get(prov)
        if p is None:
            print(f"  (aviso) sin población para {prov}, se omite")
            continue
        filas.append({
            "provincia": prov,
            "poblacion": int(p),
            "area_km2": area,
            "densidad": round(p / area, 1),
        })

    filas.sort(key=lambda r: -r["densidad"])
    salida = PROC / "densidad_provincias.csv"
    with salida.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["provincia", "poblacion", "area_km2", "densidad"])
        w.writeheader()
        w.writerows(filas)

    print(f"Guardado: {salida.relative_to(RAIZ)}  ({len(filas)} provincias)")
    print("Más densas (hab/km2):")
    for r in filas[:5]:
        print(f"    {r['provincia']:32} {r['densidad']:.1f}")


if __name__ == "__main__":
    main()
