# -*- coding: utf-8 -*-
"""Convierte el topojson de Ecuador en paths SVG ya proyectados (sin librerias),
para incrustarlos en el dashboard y que el mapa funcione offline."""
import json, math, unicodedata, os

VB_W, VB_H = 560, 360

def norm(s):
    s = unicodedata.normalize('NFD', s)
    s = ''.join(c for c in s if unicodedata.category(c) != 'Mn')
    return s.upper().strip()

def merc(lon, lat):
    x = math.radians(lon)
    y = math.log(math.tan(math.pi/4 + math.radians(lat)/2))
    return x, y

def decode_topo(path):
    topo = json.load(open(path, encoding='utf-8'))
    tr = topo['transform']; sx, sy = tr['scale']; tx, ty = tr['translate']
    arcs = []
    for arc in topo['arcs']:
        pts = []; x = 0; y = 0
        for dx, dy in arc:
            x += dx; y += dy
            pts.append((x*sx+tx, y*sy+ty))
        arcs.append(pts)
    obj = topo['objects']['ecu']
    feats = []
    for g in obj['geometries']:
        name = g['properties']['name']
        polys = g['arcs'] if g['type'] == 'MultiPolygon' else [g['arcs']]
        rings_out = []
        for poly in polys:
            for ring in poly:
                coords = []
                for idx in ring:
                    a = arcs[idx] if idx >= 0 else arcs[~idx][::-1]
                    coords.extend(a[1:] if coords else a)
                rings_out.append(coords)
        feats.append((name, rings_out))
    return feats

def fit(feats, x0, y0, w, h):
    pts = [merc(lon, lat) for _, rings in feats for ring in rings for lon, lat in ring]
    xs = [p[0] for p in pts]; ys = [p[1] for p in pts]
    minx, maxx, miny, maxy = min(xs), max(xs), min(ys), max(ys)
    scale = min(w/(maxx-minx), h/(maxy-miny))
    offx = x0 + (w-(maxx-minx)*scale)/2
    offy = y0 + (h-(maxy-miny)*scale)/2
    def proj(lon, lat):
        mx, my = merc(lon, lat)
        return (offx+(mx-minx)*scale, offy+(maxy-my)*scale)
    return proj

def path_d(rings, proj):
    d = []
    for ring in rings:
        pr = [proj(lon, lat) for lon, lat in ring]
        d.append('M' + ' L'.join(f'{x:.1f},{y:.1f}' for x, y in pr) + 'Z')
    return ''.join(d)

base = os.path.dirname(__file__)
feats = decode_topo(os.path.join(base, 'assets', 'ecuador.topo.json'))
main = [f for f in feats if norm(f[0]) != 'GALAPAGOS']
gala = [f for f in feats if norm(f[0]) == 'GALAPAGOS']

proj_main = fit(main, 8, 14, 395, 334)
out = [{'name': norm(n), 'region': 'main', 'd': path_d(r, proj_main)} for n, r in main]
if gala:
    proj_gala = fit(gala, 427, 304, 122, 48)
    out += [{'name': norm(n), 'region': 'gala', 'd': path_d(r, proj_gala)} for n, r in gala]

json.dump(out, open(os.path.join(base, 'assets', 'provincias_svg.json'), 'w', encoding='utf-8'), ensure_ascii=False)
print(f'OK: {len(out)} paths ({len(main)} continente + {len(gala)} Galapagos)')
print('viewBox', VB_W, VB_H)
