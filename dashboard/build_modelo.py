# -*- coding: utf-8 -*-
"""
build_modelo.py
===============
Toma las metricas que escribio Spark (metricas_modelo_dengue.json,
metricas_modelo_leptospirosis.json) y las combina en el modelo.json que
consume el dashboard. Asi las cifras del tablero siempre vienen de la ultima
corrida real del modelo, sin escribir numeros a mano (trazabilidad, 4.5).

Uso:
    py -3 dashboard/build_modelo.py
"""
import json
import os

BASE = os.path.dirname(__file__)
PROC = os.path.join(BASE, "..", "data", "processed")


def cargar(nombre):
    ruta = os.path.join(PROC, nombre)
    if not os.path.exists(ruta):
        return None
    with open(ruta, encoding="utf-8") as fh:
        return json.load(fh)


d = cargar("metricas_modelo_dengue.json")
l = cargar("metricas_modelo_leptospirosis.json")

# si falta alguno, usamos un fallback suave (no romper el dashboard).
modelo = {}
if d:
    modelo["dengue"] = {
        "ok": d.get("ok", False),
        "ganador": d.get("ganador"),
        "umbral": d.get("umbral"),
        "auc": d.get("auc"),
        "thr": d.get("umbral"),         # alias compatible con el dashboard viejo
        "recall": d.get("recall"),
        "prec": d.get("prec"),
        "f1": d.get("f1"),
        "tp": d.get("tp"), "fn": d.get("fn"), "fp": d.get("fp"), "tn": d.get("tn"),
        "gbt": {
            "auc": (d.get("otro") or {}).get("auc"),
            "recall": (d.get("otro") or {}).get("recall"),
            "prec": (d.get("otro") or {}).get("prec"),
            "f1": (d.get("otro") or {}).get("f1"),
        },
        "importances": d.get("importances") or [],
        "nota_recall": d.get("nota_recall"),
    }
else:
    modelo["dengue"] = {"ok": False, "nota": "metricas_modelo_dengue.json no encontrado"}

if l:
    modelo["leptospirosis"] = {
        "ok": l.get("ok", False),
        "ganador": l.get("ganador"),
        "umbral": l.get("umbral"),
        "auc": l.get("auc"),
        "recall": l.get("recall"),
        "prec": l.get("prec"),
        "f1": l.get("f1"),
        "gbt": {
            "auc": (l.get("otro") or {}).get("auc"),
            "recall": (l.get("otro") or {}).get("recall"),
            "prec": (l.get("otro") or {}).get("prec"),
            "f1": (l.get("otro") or {}).get("f1"),
        },
        "importances": l.get("importances") or [],
        "nota": l.get("nota"),
    }
else:
    modelo["leptospirosis"] = {"ok": False, "nota": "metricas_modelo_leptospirosis.json no encontrado"}

destino = os.path.join(BASE, "assets", "modelo.json")
with open(destino, "w", encoding="utf-8") as fh:
    json.dump(modelo, fh, ensure_ascii=False, indent=2)
print("modelo.json actualizado:", destino)
print(json.dumps(modelo, indent=2, ensure_ascii=False)[:600])
