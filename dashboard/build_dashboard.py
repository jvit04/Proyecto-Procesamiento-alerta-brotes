# -*- coding: utf-8 -*-
"""Construye index.html (dashboard completo, offline) inyectando los datos reales."""
import os
base = os.path.dirname(__file__)
A = lambda f: open(os.path.join(base, 'assets', f), encoding='utf-8').read()
PATHS = A('provincias_svg.json'); RISK = A('riesgo.json'); CANAL = A('canal.json')
MODELO = A('modelo.json'); POBL = A('poblacion.json'); CASLLU = A('casos_lluvia.json')
DETALLE = A('detalle.json')

TPL = open(os.path.join(base, 'plantilla.html'), encoding='utf-8').read()
out = (TPL.replace('/*__PATHS__*/0', PATHS).replace('/*__RISK__*/0', RISK)
          .replace('/*__CANAL__*/0', CANAL).replace('/*__MODELO__*/0', MODELO)
          .replace('/*__POBL__*/0', POBL).replace('/*__CASLLU__*/0', CASLLU)
          .replace('/*__DETALLE__*/0', DETALLE))
open(os.path.join(base, 'historico.html'), 'w', encoding='utf-8').write(out)
print('index.html construido:', len(out), 'bytes')

# --- app ciudadana (movil) ---
TPL_C = open(os.path.join(base, 'plantilla_ciudadano.html'), encoding='utf-8').read()
out_c = TPL_C.replace('/*__RISK__*/0', RISK).replace('/*__POBL__*/0', POBL)
open(os.path.join(base, 'ciudadano.html'), 'w', encoding='utf-8').write(out_c)
print('ciudadano.html construido:', len(out_c), 'bytes')
