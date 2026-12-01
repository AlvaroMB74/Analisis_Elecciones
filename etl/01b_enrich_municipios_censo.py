"""
ETL 01b — Enriquecimiento censal completo de los 8.132 municipios (Congreso 29-N 2026)
Fuente: https://resultados.29neleccionesgenerales.es/backend-difu/scope/data/getScopeData/{scopeId}/1/2/1/0

Añade a cada municipio:
  - censo_ine, censo_noche, censo_escrutado
  - mesas_total, mesas_escrutadas, porc_escrutado
  - votos_totales, votos_validos, votos_partidos, votos_blancos, votos_nulos, abstencion
  - participacion, participacion_23j_def

Guarda caché en data/resultados/raw/mir_29N/municipios_censo.jsonl (reanudable)
y actualiza la tabla congreso_mun en elecciones_29N.duckdb + Parquet.
"""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import requests
from requests.adapters import HTTPAdapter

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
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
PARQUET_DIR = PROC_DIR / "parquet"
DB_PATH = PROC_DIR / "elecciones_29N.duckdb"
CACHE_PATH = RAW_DIR / "municipios_censo.jsonl"


def make_session() -> requests.Session:
    s = requests.Session()
    adapter = HTTPAdapter(pool_connections=24, pool_maxsize=24)
    s.mount("https://", adapter)
    s.headers.update(HEADERS)
    return s


def fetch_mun(session: requests.Session, cod_mun: str, scope_id: str) -> dict[str, Any] | None:
    url = f"{BASE_URL}/backend-difu/scope/data/getScopeData/{scope_id}/1/2/1/0"
    for attempt in range(1, 4):
        try:
            r = session.get(url, timeout=20)
            if r.status_code == 200:
                sc = r.json()["scope"]
                e = sc["escrutinio"]
                ant = (e.get("escrutinioAnt") or [{}])[0]
                return {
                    "cod_mun": cod_mun,
                    "scope_id": scope_id,
                    "censo_ine": sc.get("censoINE"),
                    "censo_noche": sc.get("censoNoche"),
                    "censo_escrutado": e.get("censoNocheEscrutado", {}).get("pro"),
                    "mesas_total": sc.get("numMesas"),
                    "mesas_escrutadas": e.get("mesasEscrutadas", {}).get("pro"),
                    "porc_escrutado": e.get("porcMesasEscrutadas", {}).get("pro"),
                    "votos_totales": e.get("votosTotales", {}).get("pro"),
                    "votos_validos": e.get("votosValidos", {}).get("pro"),
                    "votos_partidos": e.get("votosPartidos", {}).get("pro"),
                    "votos_blancos": e.get("votosBlancos", {}).get("pro"),
                    "votos_nulos": e.get("votosNulos", {}).get("pro"),
                    "abstencion": e.get("abstencion", {}).get("pro"),
                    "participacion": e.get("participacion", {}).get("pro"),
                    "participacion_23j_def": ant.get("participacion", {}).get("def"),
                }
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(0.5 * attempt)
                continue
            return None
        except Exception:
            if attempt == 3:
                return None
            time.sleep(0.5 * attempt)
    return None


def main() -> None:
    t0 = time.time()
    con = duckdb.connect(str(DB_PATH), read_only=True)
    df_mun = con.execute("SELECT * FROM congreso_mun ORDER BY cod_mun").df()
    con.close()

    # Cargar caché existente si se reanuda
    done: dict[str, dict[str, Any]] = {}
    if CACHE_PATH.exists():
        for line in CACHE_PATH.read_text(encoding="utf-8").splitlines():
            if line.strip():
                rec = json.loads(line)
                done[rec["cod_mun"]] = rec

    todo = [(r["cod_mun"], r["scope_id"]) for _, r in df_mun.iterrows() if r["cod_mun"] not in done]
    print(f"Municipios totales: {len(df_mun)} | En caché: {len(done)} | Pendientes: {len(todo)}")

    if todo:
        session = make_session()
        failed = 0
        with CACHE_PATH.open("a", encoding="utf-8") as fh:
            with ThreadPoolExecutor(max_workers=16) as ex:
                futs = {ex.submit(fetch_mun, session, cm, sid): cm for cm, sid in todo}
                completed = 0
                for fut in as_completed(futs):
                    res = fut.result()
                    completed += 1
                    if res is not None:
                        done[res["cod_mun"]] = res
                        fh.write(json.dumps(res, ensure_ascii=False) + "\n")
                    else:
                        failed += 1
                    if completed % 1000 == 0 or completed == len(todo):
                        fh.flush()
                        elapsed = time.time() - t0
                        rate = completed / max(elapsed, 0.1)
                        print(
                            f"  Progreso: {len(done)}/{len(df_mun)} "
                            f"({completed}/{len(todo)} nuevos, {rate:.0f} mun/s, fallos={failed})"
                        )

    df_censo = pd.DataFrame(list(done.values()))
    # Eliminar columnas previas si ya se ejecutó antes
    drop_cols = [c for c in df_censo.columns if c in df_mun.columns and c not in ("cod_mun", "scope_id")]
    if drop_cols:
        df_mun = df_mun.drop(columns=drop_cols)

    df_merged = df_mun.merge(df_censo.drop(columns=["scope_id"]), on="cod_mun", how="left")

    # Verificar cierre censal exacto
    chk = (
        df_merged["votos_partidos"].fillna(0)
        + df_merged["votos_blancos"].fillna(0)
        + df_merged["votos_nulos"].fillna(0)
        + df_merged["abstencion"].fillna(0)
        - df_merged["censo_escrutado"].fillna(0)
    )
    mismatch = int((chk != 0).sum())
    missing = int(df_merged["censo_noche"].isna().sum())

    con = duckdb.connect(str(DB_PATH))
    con.execute("CREATE OR REPLACE TABLE congreso_mun AS SELECT * FROM df_merged")
    con.execute("CREATE OR REPLACE TABLE congreso_mun_censo AS SELECT * FROM df_censo")
    con.close()

    df_merged.to_parquet(PARQUET_DIR / "congreso_mun.parquet", index=False)
    print(
        f"Completado en {time.time() - t0:.1f}s | "
        f"Enriquecidos: {len(df_merged) - missing}/{len(df_merged)} | "
        f"Cierre censal exacto diff!=0: {mismatch}"
    )


if __name__ == "__main__":
    main()
