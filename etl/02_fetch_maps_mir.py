"""
ETL 02 — Descarga de cartografía oficial TopoJSON del Ministerio del Interior
Fuente: https://resultados.29neleccionesgenerales.es/shared-assets/{version}/maps/...

Descarga:
  - España por CCAA (con Canarias en recuadro)
  - España por Provincias (con Canarias en recuadro)
  - Municipios de cada una de las 52 provincias (para drill-down multinivel en el mapa)
"""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import requests

BASE_URL = "https://resultados.29neleccionesgenerales.es"
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
    "Referer": f"{BASE_URL}/index.html",
}

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "mir_29N"
GEO_DIR = ROOT_DIR / "data" / "resultados" / "geo"


def fetch_topo(session: requests.Session, version: str, map_key: str) -> tuple[str, Any | None]:
    url = f"{BASE_URL}/shared-assets/{version}/maps/{map_key}.topojson"
    for attempt in range(1, 4):
        try:
            r = session.get(url, headers=HEADERS, timeout=25)
            if r.status_code == 200:
                return map_key, r.json()
            if r.status_code == 404:
                return map_key, None
            time.sleep(0.5 * attempt)
        except Exception:
            if attempt == 3:
                return map_key, None
            time.sleep(0.5 * attempt)
    return map_key, None


def main() -> None:
    t0 = time.time()
    GEO_DIR.mkdir(parents=True, exist_ok=True)
    (GEO_DIR / "municipios_por_prov").mkdir(parents=True, exist_ok=True)

    current = json.loads((RAW_DIR / "current.json").read_text(encoding="utf-8"))
    manifest = json.loads((RAW_DIR / "maps_manifest.json").read_text(encoding="utf-8"))
    nomenclator = json.loads((RAW_DIR / "nomenclator.json").read_text(encoding="utf-8"))

    version = current["version"]
    maps_available = set(manifest["maps"].keys())

    congreso_ambs = next(a["ambitos"] for a in nomenclator["amb"] if a["elec"] == 2)
    espana = next(a for a in congreso_ambs if a["l"] == 1)
    provs = [a for a in congreso_ambs if a["l"] == 30]

    tasks: list[tuple[str, Path]] = []

    # España CCAA y Provincias (con Canarias en recuadro)
    es_ccaa_key = f"1/{espana['c']}/20"
    es_prov_key = f"1/{espana['c']}/30"
    if es_ccaa_key in maps_available:
        tasks.append((es_ccaa_key, GEO_DIR / "espana_ccaa.topojson"))
    if es_prov_key in maps_available:
        tasks.append((es_prov_key, GEO_DIR / "espana_provincias.topojson"))

    # Municipios por provincia
    for p in provs:
        k = f"30/{p['c']}/90"
        if k in maps_available:
            tasks.append((k, GEO_DIR / "municipios_por_prov" / f"prov_{p['co']}.topojson"))

    print(f"Descargando {len(tasks)} mapas TopoJSON oficiales (version={version})...")
    session = requests.Session()
    ok = 0
    total_bytes = 0

    with ThreadPoolExecutor(max_workers=8) as ex:
        fut_map = {ex.submit(fetch_topo, session, version, k): out_path for k, out_path in tasks}
        for fut in as_completed(fut_map):
            out_path = fut_map[fut]
            _, topo = fut.result()
            if topo is not None:
                raw_txt = json.dumps(topo, ensure_ascii=False, separators=(",", ":"))
                out_path.write_text(raw_txt, encoding="utf-8")
                ok += 1
                total_bytes += len(raw_txt.encode("utf-8"))

    print(f"Descargados {ok}/{len(tasks)} TopoJSON oficiales en {time.time() - t0:.1f}s ({total_bytes / 1e6:.2f} MB total).")


if __name__ == "__main__":
    main()
