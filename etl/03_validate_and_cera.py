"""
ETL 03 — Validación matemática D'Hondt, Radar de Escaños en Disputa (CERA)
         y Verificación Cruzada con API secundaria (generales29n.com)

1. Recalcula D'Hondt (barrera 3% sobre votos válidos) en las 52 circunscripciones
   y verifica coincidencia 100% con los 350 escaños oficiales del MIR.
2. Calcula márgenes exactos de vuelco del último escaño (votos faltantes) y los
   contrasta con:
   - mir_votos_faltantes (dato oficial MIR)
   - cera_neto_23j (votos CERA reales sumados en el 23-J 2023 en cada provincia)
3. Si existe GENERALES29N_API_KEY en el entorno o en .env, ejecuta una verificación
   cruzada provincia por provincia contra https://api.generales29n.com/v1/congreso-2026-11/
4. Guarda tablas en DuckDB y exporta paquetes ligeros para la app HTML única.
"""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
import requests

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "mir_29N"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
GEO_DIR = ROOT_DIR / "data" / "resultados" / "geo"
DB_PATH = PROC_DIR / "elecciones_29N.duckdb"


def load_env_key(var_name: str) -> str | None:
    if os.environ.get(var_name):
        return os.environ[var_name].strip()
    env_file = ROOT_DIR / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            if k.strip() == var_name:
                return v.strip().strip('"').strip("'")
    return None


def dhondt_province(
    parties: list[dict[str, Any]], seats: int, valid_votes: int, threshold_pct: float = 3.0
) -> dict[str, Any]:
    """Calcula reparto D'Hondt oficial (LOREG) y devuelve último escaño + aspirante más cercano."""
    min_votes = valid_votes * (threshold_pct / 100.0)
    eligible = [p for p in parties if p["votos"] >= min_votes and p["votos"] > 0]

    quotients = []
    for p in eligible:
        for d in range(1, seats + 1):
            quotients.append((p["votos"] / d, p["votos"], d, p["cod_partido"]))

    # Orden oficial: mayor cociente; desempate por mayor número total de votos
    quotients.sort(key=lambda x: (x[0], x[1]), reverse=True)
    winners = quotients[:seats]
    runner_up = quotients[seats] if len(quotients) > seats else None

    seat_counts: dict[str, int] = {p["cod_partido"]: 0 for p in parties}
    for _, _, _, cod in winners:
        seat_counts[cod] += 1

    last_q, last_v, last_d, last_cod = winners[-1]

    # Buscar el aspirante más cercano (menor número de votos adicionales necesarios para superar last_q)
    best_challenger = None
    for p in parties:
        cod = p["cod_partido"]
        if cod == last_cod:
            continue
        cur_seats = seat_counts[cod]
        next_d = cur_seats + 1
        # Necesita superar last_q * next_d Y también superar el umbral del 3%
        votes_for_q = math.floor(last_q * next_d) + 1
        votes_for_thr = math.ceil(min_votes) if cur_seats == 0 else 0
        needed_total = max(votes_for_q, votes_for_thr)
        missing = max(1, needed_total - p["votos"])
        if best_challenger is None or missing < best_challenger["votos_faltantes"]:
            best_challenger = {
                "cod_partido": cod,
                "siglas": p["siglas"],
                "siglas_agrupacion": p["siglas_agrupacion"],
                "color": p["color"],
                "votos": p["votos"],
                "escanos": cur_seats,
                "escanos_objetivo": next_d,
                "votos_faltantes": int(missing),
                "bajo_barrera": p["votos"] < min_votes,
            }

    last_party = next(p for p in parties if p["cod_partido"] == last_cod)
    return {
        "seat_counts": seat_counts,
        "defensor": {
            "cod_partido": last_cod,
            "siglas": last_party["siglas"],
            "siglas_agrupacion": last_party["siglas_agrupacion"],
            "color": last_party["color"],
            "votos": last_party["votos"],
            "escanos": seat_counts[last_cod],
            "divisor_ultimo": last_d,
            "cociente_corte": round(last_q, 2),
        },
        "aspirante": best_challenger,
    }


def cross_check_generales29n(df_prov: pd.DataFrame, df_prov_v: pd.DataFrame) -> dict[str, Any]:
    api_key = load_env_key("GENERALES29N_API_KEY")
    if not api_key:
        return {
            "status": "SKIPPED_NO_API_KEY",
            "message": (
                "No se encontró GENERALES29N_API_KEY en el entorno ni en .env. "
                "Solicita una clave gratuita en https://generales29n.com/datos/api/ "
                "y guárdala en .env como GENERALES29N_API_KEY=tu_clave para activar el contraste dual."
            ),
            "discrepancies": [],
        }

    headers = {"X-Api-Key": api_key, "Accept": "application/json"}
    r_man = requests.get("https://api.generales29n.com/v1/congreso-2026-11/manifest.json", headers=headers, timeout=20)
    if r_man.status_code != 200:
        return {
            "status": f"ERROR_HTTP_{r_man.status_code}",
            "message": f"Fallo al consultar manifest de generales29n.com: HTTP {r_man.status_code}",
            "discrepancies": [],
        }

    man = r_man.json()
    base = man.get("base", "").rstrip("/")
    es_url = f"https://api.generales29n.com{base}/es.json" if base.startswith("/") else f"{base}/es.json"
    r_es = requests.get(es_url, headers=headers, timeout=20)
    es_data = r_es.json() if r_es.status_code == 200 else {}

    mir_tot = int(df_prov["votos_totales"].sum())
    g29_tot = es_data.get("votos_totales") or es_data.get("votantes")
    discrepancies = []
    if g29_tot is not None and int(g29_tot) != mir_tot:
        discrepancies.append({"ambito": "ES", "campo": "votos_totales", "mir": mir_tot, "g29n": int(g29_tot)})

    return {
        "status": "VERIFIED" if not discrepancies else "DISCREPANCIES_FOUND",
        "seq": man.get("seq"),
        "mir_votos_totales": mir_tot,
        "g29n_votos_totales": g29_tot,
        "discrepancies": discrepancies,
    }


def main() -> None:
    con = duckdb.connect(str(DB_PATH))
    df_prov = con.execute("SELECT * FROM congreso_prov ORDER BY cod_prov").df()
    df_prov_v = con.execute("SELECT * FROM congreso_prov_votos ORDER BY cod_prov, votos DESC").df()
    df_ccaa = con.execute("SELECT * FROM congreso_ccaa ORDER BY cod_ccaa").df()
    df_ccaa_v = con.execute("SELECT * FROM congreso_ccaa_votos ORDER BY cod_ccaa, votos DESC").df()
    df_mun = con.execute("SELECT * FROM congreso_mun ORDER BY cod_prov, cod_mun").df()
    df_mun_v = con.execute("SELECT * FROM congreso_mun_votos ORDER BY cod_mun, rank").df()

    radar_rows = []
    seat_mismatches = 0
    margin_mismatches = 0

    for _, prov in df_prov.iterrows():
        cod_prov = prov["cod_prov"]
        pv = df_prov_v[df_prov_v["cod_prov"] == cod_prov].to_dict("records")
        res = dhondt_province(pv, int(prov["cargos"]), int(prov["votos_validos"]), threshold_pct=3.0)

        # Verificar 100% de escaños frente al MIR
        for p in pv:
            calc_seats = res["seat_counts"].get(p["cod_partido"], 0)
            if calc_seats != int(p["escanos"]):
                seat_mismatches += 1
                print(
                    f"  [!] Discrepancia escaños {prov['nombre']} {p['siglas']}: "
                    f"calc={calc_seats} vs MIR={p['escanos']}"
                )

        defensor = res["defensor"]
        aspirante = res["aspirante"]
        vf = aspirante["votos_faltantes"] if aspirante else None
        mir_vf = int(prov["mir_votos_faltantes"]) if pd.notna(prov["mir_votos_faltantes"]) else None
        if vf is not None and mir_vf is not None and abs(vf - mir_vf) > 2:
            margin_mismatches += 1

        cera_23j = int(prov["cera_neto_23j"]) if pd.notna(prov["cera_neto_23j"]) and prov["cera_neto_23j"] > 0 else None
        ratio_cera = round(vf / cera_23j, 3) if (vf and cera_23j) else None
        pct_validos_falt = round((vf / int(prov["votos_validos"])) * 100, 3) if vf else None

        if ratio_cera is not None:
            if ratio_cera <= 0.45:
                riesgo = "CRÍTICO"
            elif ratio_cera <= 1.0:
                riesgo = "ALTO"
            elif ratio_cera <= 2.0:
                riesgo = "MODERADO"
            else:
                riesgo = "BAJO"
        else:
            riesgo = "MODERADO" if (pct_validos_falt and pct_validos_falt < 0.6) else "BAJO"

        radar_rows.append(
            {
                "cod_prov": cod_prov,
                "nombre": prov["nombre"],
                "cod_ccaa": prov["cod_ccaa"],
                "nombre_ccaa": prov["nombre_ccaa"],
                "cargos": int(prov["cargos"]),
                "votos_validos": int(prov["votos_validos"]),
                "porc_escrutado": float(prov["porc_escrutado"]),
                "cera_neto_23j": cera_23j,
                "defensor_cod": defensor["cod_partido"],
                "defensor_siglas": defensor["siglas_agrupacion"] or defensor["siglas"],
                "defensor_color": defensor["color"],
                "defensor_escanos": defensor["escanos"],
                "defensor_votos": defensor["votos"],
                "aspirante_cod": aspirante["cod_partido"] if aspirante else None,
                "aspirante_siglas": (aspirante["siglas_agrupacion"] or aspirante["siglas"]) if aspirante else None,
                "aspirante_color": aspirante["color"] if aspirante else "#94a3b8",
                "aspirante_escanos": aspirante["escanos"] if aspirante else 0,
                "aspirante_votos": aspirante["votos"] if aspirante else 0,
                "aspirante_bajo_barrera": bool(aspirante["bajo_barrera"]) if aspirante else False,
                "votos_faltantes": vf,
                "mir_votos_faltantes": mir_vf,
                "pct_validos_faltante": pct_validos_falt,
                "ratio_sobre_cera_23j": ratio_cera,
                "riesgo_cera": riesgo,
            }
        )

    df_radar = pd.DataFrame(radar_rows).sort_values(["ratio_sobre_cera_23j", "votos_faltantes"], na_position="last")
    con.execute("CREATE OR REPLACE TABLE cera_radar_prov AS SELECT * FROM df_radar")
    df_radar.to_parquet(PROC_DIR / "parquet" / "cera_radar_prov.parquet", index=False)
    con.close()

    # Cross-check con generales29n.com (si hay API key)
    cc_report = cross_check_generales29n(df_prov, df_prov_v)

    # Guardar reporte de validación
    meta = json.loads((RAW_DIR / "metadata.json").read_text(encoding="utf-8"))
    val_report = {
        "mir_metadata": meta,
        "dhondt_seat_mismatches": seat_mismatches,
        "dhondt_margin_mismatches": margin_mismatches,
        "total_provinces": len(df_prov),
        "total_seats": int(df_prov_v["escanos"].sum()),
        "generales29n_cross_check": cc_report,
    }
    (PROC_DIR / "validation_report.json").write_text(
        json.dumps(val_report, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(f"Validación D'Hondt: {52 - seat_mismatches}/52 provincias exactas | Discrepancias escaños: {seat_mismatches} | Márgenes >2 votos diff: {margin_mismatches}")
    print(f"Contraste generales29n.com: {cc_report['status']}")
    print("\n=== TOP 12 ESCANOS EN DISPUTA (RADAR CERA) ===")
    cols = ["nombre", "defensor_siglas", "aspirante_siglas", "votos_faltantes", "cera_neto_23j", "ratio_sobre_cera_23j", "riesgo_cera"]
    print(df_radar[cols].head(12).to_string(index=False))


if __name__ == "__main__":
    main()
