"""
ETL 01 — Ingesta oficial de resultados provisionales 29-N 2026 (Ministerio del Interior)
Fuente: https://resultados.29neleccionesgenerales.es (backend-difu)

Descarga:
  - Configuración, catálogo oficial de partidos (colores/siglas/agrupaciones) y nomenclátor
  - Congreso y Senado: España, 19 CCAA y 52 Provincias (incluyendo comparativa 23-J 2023 pro/def)
  - Congreso: los 8.132 municipios (vía mapa provincial nivel 90 en 52 peticiones)

Genera:
  - data/resultados/raw/mir_29N/          (snapshot JSON inmutable + metadata.json)
  - data/resultados/processed/elecciones_29N.duckdb
  - data/resultados/processed/parquet/*.parquet
"""

from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd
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
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
PARQUET_DIR = PROC_DIR / "parquet"
DB_PATH = PROC_DIR / "elecciones_29N.duckdb"


def get_json(session: requests.Session, path: str, retries: int = 3) -> Any:
    url = f"{BASE_URL}{path}"
    for attempt in range(1, retries + 1):
        try:
            r = session.get(url, headers=HEADERS, timeout=25)
            if r.status_code == 200:
                return r.json()
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(0.8 * attempt)
                continue
            raise RuntimeError(f"HTTP {r.status_code} en {path}")
        except Exception:
            if attempt == retries:
                raise
            time.sleep(0.8 * attempt)
    raise RuntimeError(f"Fallo tras {retries} intentos: {path}")


def save_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")


def main() -> None:
    t0 = time.time()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)

    session = requests.Session()

    print("[1/5] Descargando metadatos oficiales MIR...")
    cfg = get_json(session, "/backend-difu/web/getConfig")
    current = get_json(session, "/shared-assets/current.json")
    partidos_raw = get_json(session, "/backend-difu/nomenclator/getPartidosColorAgrup")
    nomenclator = get_json(session, "/backend-difu/nomenclator/getNomenclator")
    maps_manifest = get_json(session, f"/shared-assets/{current['version']}/maps/manifest.json")

    save_json(RAW_DIR / "config.json", cfg)
    save_json(RAW_DIR / "current.json", current)
    save_json(RAW_DIR / "partidos.json", partidos_raw)
    save_json(RAW_DIR / "nomenclator.json", nomenclator)
    save_json(RAW_DIR / "maps_manifest.json", maps_manifest)

    # Extraer ámbitos de Congreso (elec=2, ord=1) y Senado (elec=3, ord=2)
    congreso_ambs = next(a["ambitos"] for a in nomenclator["amb"] if a["elec"] == 2)
    senado_ambs = next(a["ambitos"] for a in nomenclator["amb"] if a["elec"] == 3)

    congreso_by_idx = {a["i"]: a for a in congreso_ambs}
    espana = next(a for a in congreso_ambs if a["l"] == 1)
    ccaas = [a for a in congreso_ambs if a["l"] == 20]
    provs = [a for a in congreso_ambs if a["l"] == 30]
    senado_provs = [a for a in senado_ambs if a["l"] == 30]

    # Mapa provincia -> ccaa
    prov_to_ccaa: dict[str, tuple[str, str]] = {}
    for p in provs:
        ccaa_ref = next((x["p"][0] for x in p.get("p", []) if x["l"] == 20), None)
        if ccaa_ref is not None and ccaa_ref in congreso_by_idx:
            c = congreso_by_idx[ccaa_ref]
            prov_to_ccaa[p["co"]] = (c["co"], c["n"])

    print(f"[2/5] Descargando Congreso: España + {len(ccaas)} CCAA + {len(provs)} Provincias (con mapa municipal)...")
    espana_cong = get_json(session, f"/backend-difu/scope/data/getScopeData/{espana['c']}/1/2/1/0")
    espana_sen = get_json(session, f"/backend-difu/scope/data/getScopeData/{espana['c']}/2/3/1/0")
    save_json(RAW_DIR / "espana_congreso.json", espana_cong)
    save_json(RAW_DIR / "espana_senado.json", espana_sen)

    ccaa_cong_data: dict[str, Any] = {}
    prov_cong_data: dict[str, Any] = {}
    prov_sen_data: dict[str, Any] = {}

    def fetch_ccaa_cong(a: dict[str, Any]) -> tuple[str, Any]:
        return a["co"], get_json(session, f"/backend-difu/scope/data/getScopeData/{a['c']}/1/2/1/0")

    def fetch_prov_cong(a: dict[str, Any]) -> tuple[str, Any]:
        # Nivel 90 devuelve todos los municipios de la provincia en una sola petición.
        # Ceuta/Melilla no tienen mapa municipal nivel 90 (son ciudad autónoma única).
        if 90 in (a.get("ma") or []):
            try:
                return a["co"], get_json(
                    session, f"/backend-difu/scope/data/getScopeDataTopPartidosGanadores/{a['c']}/1/2/1/1/90"
                )
            except Exception:
                pass
        return a["co"], get_json(session, f"/backend-difu/scope/data/getScopeData/{a['c']}/1/2/1/0")

    def fetch_prov_sen(a: dict[str, Any]) -> tuple[str, Any]:
        return a["co"], get_json(session, f"/backend-difu/scope/data/getScopeData/{a['c']}/2/3/1/0")

    with ThreadPoolExecutor(max_workers=6) as ex:
        futs_ccaa = [ex.submit(fetch_ccaa_cong, a) for a in ccaas]
        futs_pcong = [ex.submit(fetch_prov_cong, a) for a in provs]
        futs_psen = [ex.submit(fetch_prov_sen, a) for a in senado_provs]

        for f in as_completed(futs_ccaa):
            co, data = f.result()
            ccaa_cong_data[co] = data
        for f in as_completed(futs_pcong):
            co, data = f.result()
            prov_cong_data[co] = data
        for f in as_completed(futs_psen):
            co, data = f.result()
            prov_sen_data[co] = data

    save_json(RAW_DIR / "ccaas_congreso.json", ccaa_cong_data)
    save_json(RAW_DIR / "provincias_congreso_con_municipios.json", prov_cong_data)
    save_json(RAW_DIR / "provincias_senado.json", prov_sen_data)

    # Guardar metadata del snapshot
    esc_es = espana_cong["scope"]["escrutinio"]
    metadata = {
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": BASE_URL,
        "config_version": cfg.get("version"),
        "shared_assets_version": current.get("version"),
        "envio_congreso": esc_es.get("envio"),
        "fecha_escrutinio_congreso": esc_es.get("fecha", {}).get("pro"),
        "porc_mesas_escrutadas": esc_es.get("porcMesasEscrutadas", {}).get("pro"),
        "mesas_escrutadas": esc_es.get("mesasEscrutadas", {}).get("pro"),
        "num_mesas_total": espana_cong["scope"].get("numMesas"),
        "censo_ine": espana_cong["scope"].get("censoINE"),
        "estado": "PROVISIONAL_SIN_CERA",
    }
    save_json(RAW_DIR / "metadata.json", metadata)

    print("[3/5] Normalizando catálogo de partidos y tablas analíticas...")
    # Catálogo de partidos Congreso 11-26
    elec2_cat = next(e for e in partidos_raw["elecciones"] if e["eleccion"] == 2)
    conv_26 = elec2_cat["convocatoria"].get("11-26", {}).get("partidos", {})
    partidos_rows = []
    for cod, info in conv_26.items():
        agrup = str(info.get("agrupacion") or cod)
        agrup_info = conv_26.get(agrup, info)
        partidos_rows.append(
            {
                "cod_partido": str(cod),
                "nombre": info.get("nombre"),
                "siglas": info.get("siglas"),
                "cod_agrupacion": agrup,
                "siglas_agrupacion": agrup_info.get("siglas"),
                "color": info.get("color") or agrup_info.get("color") or "#64748b",
            }
        )
    df_partidos = pd.DataFrame(partidos_rows)
    partido_lookup = df_partidos.set_index("cod_partido").to_dict("index")

    # Tablas de CCAA Congreso
    ccaa_summary_rows = []
    ccaa_votos_rows = []
    for a in ccaas:
        co = a["co"]
        sc = ccaa_cong_data[co]["scope"]
        esc = sc["escrutinio"]
        ant = (esc.get("escrutinioAnt") or [{}])[0]
        ccaa_summary_rows.append(
            {
                "cod_ccaa": co,
                "scope_id": a["c"],
                "nombre": a["n"],
                "cargos": esc.get("cargos"),
                "censo_ine": sc.get("censoINE"),
                "censo_noche": sc.get("censoNoche"),
                "mesas_total": sc.get("numMesas"),
                "mesas_escrutadas": esc.get("mesasEscrutadas", {}).get("pro"),
                "porc_escrutado": esc.get("porcMesasEscrutadas", {}).get("pro"),
                "votos_totales": esc.get("votosTotales", {}).get("pro"),
                "votos_validos": esc.get("votosValidos", {}).get("pro"),
                "votos_blancos": esc.get("votosBlancos", {}).get("pro"),
                "votos_nulos": esc.get("votosNulos", {}).get("pro"),
                "abstencion": esc.get("abstencion", {}).get("pro"),
                "participacion": esc.get("participacion", {}).get("pro"),
                "votos_totales_23j_pro": ant.get("votosTotales", {}).get("pro"),
                "votos_totales_23j_def": ant.get("votosTotales", {}).get("def"),
                "participacion_23j_def": ant.get("participacion", {}).get("def"),
            }
        )
        for p in esc.get("partidos", []):
            cod = str(p["codigo"])
            meta = partido_lookup.get(cod, {})
            enf = (p.get("partidosEnfrentamiento") or [{}])[0]
            ccaa_votos_rows.append(
                {
                    "cod_ccaa": co,
                    "cod_partido": cod,
                    "siglas": meta.get("siglas", cod),
                    "cod_agrupacion": meta.get("cod_agrupacion", cod),
                    "siglas_agrupacion": meta.get("siglas_agrupacion", meta.get("siglas", cod)),
                    "color": meta.get("color", "#64748b"),
                    "votos": p["votos"]["pro"],
                    "porcentaje": p["porcentaje"]["pro"],
                    "escanos": p["cargos"]["pro"],
                    "votos_23j_pro": enf.get("votos", {}).get("pro"),
                    "votos_23j_def": enf.get("votos", {}).get("def"),
                    "escanos_23j_def": enf.get("cargos", {}).get("def"),
                    "delta_votos": enf.get("delta", {}).get("votos", {}).get("pro"),
                    "delta_porc": enf.get("delta", {}).get("votosPorc", {}).get("pro"),
                    "delta_escanos": enf.get("delta", {}).get("cargos", {}).get("pro"),
                }
            )

    # Tablas de Provincias y Municipios Congreso
    prov_summary_rows = []
    prov_votos_rows = []
    mun_votos_rows = []
    mun_summary_rows = []

    for a in provs:
        co = a["co"]
        ccaa_co, ccaa_nom = prov_to_ccaa.get(co, ("", ""))
        payload = prov_cong_data[co]
        sc = payload["scope"]
        esc = sc["escrutinio"]
        ant = (esc.get("escrutinioAnt") or [{}])[0]
        ult = esc.get("partidoUltimoEscano") or {}
        cerc = esc.get("partidoCercano") or {}

        v23_pro = ant.get("votosTotales", {}).get("pro")
        v23_def = ant.get("votosTotales", {}).get("def")
        cera_est_23j = (v23_def - v23_pro) if (v23_def is not None and v23_pro is not None) else None

        prov_summary_rows.append(
            {
                "cod_prov": co,
                "scope_id": a["c"],
                "nombre": a["n"],
                "cod_ccaa": ccaa_co,
                "nombre_ccaa": ccaa_nom,
                "cargos": esc.get("cargos"),
                "censo_ine": sc.get("censoINE"),
                "censo_noche": sc.get("censoNoche"),
                "mesas_total": sc.get("numMesas"),
                "mesas_escrutadas": esc.get("mesasEscrutadas", {}).get("pro"),
                "porc_escrutado": esc.get("porcMesasEscrutadas", {}).get("pro"),
                "votos_totales": esc.get("votosTotales", {}).get("pro"),
                "votos_validos": esc.get("votosValidos", {}).get("pro"),
                "votos_blancos": esc.get("votosBlancos", {}).get("pro"),
                "votos_nulos": esc.get("votosNulos", {}).get("pro"),
                "abstencion": esc.get("abstencion", {}).get("pro"),
                "participacion": esc.get("participacion", {}).get("pro"),
                "votos_totales_23j_pro": v23_pro,
                "votos_totales_23j_def": v23_def,
                "cera_neto_23j": cera_est_23j,
                "participacion_23j_def": ant.get("participacion", {}).get("def"),
                "mir_ultimo_escano_cod": str(ult.get("codigo")) if ult.get("codigo") is not None else None,
                "mir_cercano_cod": str(cerc.get("codigo")) if cerc.get("codigo") is not None else None,
                "mir_cercano_siglas": cerc.get("siglas"),
                "mir_votos_faltantes": cerc.get("votosFaltantes"),
                "mir_porc_faltante": cerc.get("porcentajeFaltante"),
            }
        )

        for p in esc.get("partidos", []):
            cod = str(p["codigo"])
            meta = partido_lookup.get(cod, {})
            enf = (p.get("partidosEnfrentamiento") or [{}])[0]
            prov_votos_rows.append(
                {
                    "cod_prov": co,
                    "cod_ccaa": ccaa_co,
                    "cod_partido": cod,
                    "siglas": meta.get("siglas", cod),
                    "cod_agrupacion": meta.get("cod_agrupacion", cod),
                    "siglas_agrupacion": meta.get("siglas_agrupacion", meta.get("siglas", cod)),
                    "color": meta.get("color", "#64748b"),
                    "votos": p["votos"]["pro"],
                    "porcentaje": p["porcentaje"]["pro"],
                    "escanos": p["cargos"]["pro"],
                    "votos_23j_pro": enf.get("votos", {}).get("pro"),
                    "votos_23j_def": enf.get("votos", {}).get("def"),
                    "escanos_23j_def": enf.get("cargos", {}).get("def"),
                    "delta_votos": enf.get("delta", {}).get("votos", {}).get("pro"),
                    "delta_porc": enf.get("delta", {}).get("votosPorc", {}).get("pro"),
                    "delta_escanos": enf.get("delta", {}).get("cargos", {}).get("pro"),
                }
            )

        # Municipios de esta provincia (desde payload["mapa"])
        for m in payload.get("mapa") or []:
            cod_mun = str(m.get("codigo") or "").zfill(5)
            m_esc = m.get("escrutinio") or {}
            m_partidos = m_esc.get("partidos") or []
            total_v_partidos = sum((mp.get("votos", {}).get("pro") or 0) for mp in m_partidos)
            ganador = m_partidos[0] if m_partidos else None
            gan_cod = str(ganador["codigo"]) if ganador else None
            gan_meta = partido_lookup.get(gan_cod, {}) if gan_cod else {}
            mun_summary_rows.append(
                {
                    "cod_mun": cod_mun,
                    "scope_id": (m.get("id") or {}).get("scopeId"),
                    "nombre": m.get("nombre"),
                    "cod_prov": co,
                    "cod_ccaa": ccaa_co,
                    "votos_partidos_sum": total_v_partidos,
                    "ganador_cod": gan_cod,
                    "ganador_siglas": gan_meta.get("siglas_agrupacion") or gan_meta.get("siglas"),
                    "ganador_color": gan_meta.get("color", "#64748b"),
                    "ganador_votos": ganador["votos"]["pro"] if ganador else 0,
                    "ganador_porc": ganador["porcentaje"]["pro"] if ganador else 0.0,
                }
            )
            for rank, mp in enumerate(m_partidos, start=1):
                mc = str(mp["codigo"])
                mmeta = partido_lookup.get(mc, {})
                mun_votos_rows.append(
                    {
                        "cod_mun": cod_mun,
                        "cod_prov": co,
                        "cod_ccaa": ccaa_co,
                        "rank": rank,
                        "cod_partido": mc,
                        "siglas": mmeta.get("siglas", mc),
                        "siglas_agrupacion": mmeta.get("siglas_agrupacion", mmeta.get("siglas", mc)),
                        "color": mmeta.get("color", "#64748b"),
                        "votos": mp["votos"]["pro"],
                        "porcentaje": mp["porcentaje"]["pro"],
                    }
                )

    # Senado por provincia
    senado_rows = []
    for a in senado_provs:
        co = a["co"]
        sc = prov_sen_data[co]["scope"]
        esc = sc["escrutinio"]
        for p in esc.get("partidos", []):
            cod = str(p["codigo"])
            senado_rows.append(
                {
                    "cod_prov": co,
                    "nombre_prov": a["n"],
                    "cod_partido": cod,
                    "escanos": p["cargos"]["pro"],
                    "votos_partido": p["votos"]["pro"],
                    "porcentaje": p["porcentaje"]["pro"],
                }
            )

    df_ccaa = pd.DataFrame(ccaa_summary_rows)
    df_ccaa_v = pd.DataFrame(ccaa_votos_rows)
    df_prov = pd.DataFrame(prov_summary_rows)
    df_prov_v = pd.DataFrame(prov_votos_rows)
    df_mun = pd.DataFrame(mun_summary_rows)
    df_mun_v = pd.DataFrame(mun_votos_rows)
    df_sen = pd.DataFrame(senado_rows)

    print(
        f"[4/5] Guardando DuckDB ({DB_PATH.name}) y Parquet... "
        f"({len(df_ccaa)} CCAA, {len(df_prov)} provincias, {len(df_mun)} municipios, {len(df_mun_v)} filas voto municipal)"
    )
    tables = {
        "partidos": df_partidos,
        "congreso_ccaa": df_ccaa,
        "congreso_ccaa_votos": df_ccaa_v,
        "congreso_prov": df_prov,
        "congreso_prov_votos": df_prov_v,
        "congreso_mun": df_mun,
        "congreso_mun_votos": df_mun_v,
        "senado_prov_votos": df_sen,
    }

    con = duckdb.connect(str(DB_PATH))
    for name, df in tables.items():
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM df")
        df.to_parquet(PARQUET_DIR / f"{name}.parquet", index=False)
    con.close()

    # Validación rápida de totales
    tot_escanos = int(df_prov_v["escanos"].sum())
    tot_votos_prov = int(df_prov["votos_totales"].sum())
    tot_votos_es = int(esc_es["votosTotales"]["pro"])
    print(
        f"[5/5] Completado en {time.time() - t0:.1f}s | "
        f"Escaños suma provincias: {tot_escanos} (esperado 350) | "
        f"Votos totales suma prov: {tot_votos_prov:,} vs España: {tot_votos_es:,} "
        f"(diff={tot_votos_prov - tot_votos_es})"
    )


if __name__ == "__main__":
    main()
