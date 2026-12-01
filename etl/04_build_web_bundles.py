"""
ETL 04 — Generación de paquetes web ligeros para la aplicación HTML única
(Compatibles 100% con apertura local file:// sin errores CORS ni servidor)

Genera:
  - data/resultados/web/core_bundle.js          (España, CCAA, Provincias, Senado, Radar CERA, TopoJSON ES)
  - data/resultados/web/prov_mun/prov_XX.js     (52 paquetes bajo demanda: TopoJSON municipal + 8.132 municipios)
"""

from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "mir_29N"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
GEO_DIR = ROOT_DIR / "data" / "resultados" / "geo"
WEB_DIR = ROOT_DIR / "data" / "resultados" / "web"
DB_PATH = PROC_DIR / "elecciones_29N.duckdb"


def clean_val(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if hasattr(v, "item"):
        return clean_val(v.item())
    return v


def clean_dict(d: dict[str, Any]) -> dict[str, Any]:
    return {k: clean_val(v) for k, v in d.items()}


def main() -> None:
    WEB_DIR.mkdir(parents=True, exist_ok=True)
    prov_mun_dir = WEB_DIR / "prov_mun"
    prov_mun_dir.mkdir(parents=True, exist_ok=True)

    meta = json.loads((RAW_DIR / "metadata.json").read_text(encoding="utf-8"))
    val_rep = json.loads((PROC_DIR / "validation_report.json").read_text(encoding="utf-8"))
    es_cong_raw = json.loads((RAW_DIR / "espana_congreso.json").read_text(encoding="utf-8"))
    es_sen_raw = json.loads((RAW_DIR / "espana_senado.json").read_text(encoding="utf-8"))

    con = duckdb.connect(str(DB_PATH), read_only=True)
    df_partidos = con.execute("SELECT * FROM partidos").df()
    df_ccaa = con.execute("SELECT * FROM congreso_ccaa ORDER BY cod_ccaa").df()
    df_ccaa_v = con.execute("SELECT * FROM congreso_ccaa_votos ORDER BY cod_ccaa, votos DESC").df()
    df_prov = con.execute("SELECT * FROM congreso_prov ORDER BY cod_prov").df()
    df_prov_v = con.execute("SELECT * FROM congreso_prov_votos ORDER BY cod_prov, votos DESC").df()
    df_mun = con.execute("SELECT * FROM congreso_mun ORDER BY cod_prov, cod_mun").df()
    df_mun_v = con.execute("SELECT * FROM congreso_mun_votos ORDER BY cod_mun, rank").df()
    df_radar = con.execute("SELECT * FROM cera_radar_prov").df()
    con.close()

    partido_lookup = df_partidos.set_index("cod_partido").to_dict("index")

    # Catálogo específico de partidos del Senado (eleccion == 3)
    partidos_raw = json.loads((RAW_DIR / "partidos.json").read_text(encoding="utf-8"))
    elec3_cat = next((e for e in partidos_raw["elecciones"] if e["eleccion"] == 3), None)
    senado_cat = elec3_cat["convocatoria"].get("11-26", {}).get("partidos", {}) if elec3_cat else {}

    # Resumen nacional Congreso
    esc_es = es_cong_raw["scope"]["escrutinio"]
    es_partidos = []
    for p in esc_es.get("partidos", []):
        cod = str(p["codigo"])
        if cod == "00":
            continue
        pm = partido_lookup.get(cod, {})
        enf = (p.get("partidosEnfrentamiento") or [{}])[0]
        if p["cargos"]["pro"] > 0 or p["porcentaje"]["pro"] >= 0.35:
            es_partidos.append(
                {
                    "cod": cod,
                    "siglas": pm.get("siglas_agrupacion") or pm.get("siglas") or cod,
                    "siglas_local": pm.get("siglas") or cod,
                    "nombre": pm.get("nombre") or cod,
                    "color": pm.get("color") or "#64748b",
                    "votos": int(p["votos"]["pro"]),
                    "porc": float(p["porcentaje"]["pro"]),
                    "escanos": int(p["cargos"]["pro"]),
                    "delta_escanos": clean_val(enf.get("delta", {}).get("cargos", {}).get("pro")),
                    "delta_porc": clean_val(enf.get("delta", {}).get("votosPorc", {}).get("pro")),
                }
            )

    # Resumen nacional Senado (top fuerzas con escaños)
    esc_sen = es_sen_raw["scope"]["escrutinio"]
    sen_partidos = []
    for p in esc_sen.get("partidos", []):
        if p["cargos"]["pro"] > 0:
            cod = str(p["codigo"])
            sm = senado_cat.get(cod) or {}
            agrup = str(sm.get("agrupacion") or cod)
            sm_ag = senado_cat.get(agrup) or sm
            siglas = sm_ag.get("siglas") or sm.get("siglas") or partido_lookup.get(cod, {}).get("siglas") or cod
            # Acortar siglas excesivamente largas de coaliciones del Senado para chips
            siglas_short = siglas.split(" (")[0] if len(siglas) > 22 else siglas
            color = sm.get("color") or sm_ag.get("color") or partido_lookup.get(cod, {}).get("color") or "#64748b"
            sen_partidos.append(
                {
                    "cod": cod,
                    "siglas": siglas_short,
                    "nombre": sm.get("nombre") or siglas,
                    "color": color,
                    "escanos": int(p["cargos"]["pro"]),
                }
            )

    espana_summary = {
        "censo_ine": es_cong_raw["scope"]["censoINE"],
        "censo_noche": es_cong_raw["scope"]["censoNoche"],
        "censo_escrutado": esc_es["censoNocheEscrutado"]["pro"],
        "censo_pendiente": max(0, es_cong_raw["scope"]["censoNoche"] - esc_es["censoNocheEscrutado"]["pro"]),
        "mesas_total": es_cong_raw["scope"]["numMesas"],
        "mesas_escrutadas": esc_es["mesasEscrutadas"]["pro"],
        "porc_escrutado": esc_es["porcMesasEscrutadas"]["pro"],
        "votos_totales": esc_es["votosTotales"]["pro"],
        "votos_validos": esc_es["votosValidos"]["pro"],
        "votos_partidos": esc_es["votosPartidos"]["pro"],
        "votos_blancos": esc_es["votosBlancos"]["pro"],
        "votos_nulos": esc_es["votosNulos"]["pro"],
        "abstencion": esc_es["abstencion"]["pro"],
        "participacion": esc_es["participacion"]["pro"],
        "abstencion_porc": esc_es["porcAbstencion"]["pro"],
        "cargos_congreso": 350,
        "cargos_senado": int(sum(x["escanos"] for x in sen_partidos)),
        "congreso": es_partidos,
        "senado": sen_partidos,
    }

    # CCAA dict indexado por scope_id y por cod_ccaa
    ccaas_out = {}
    for _, row in df_ccaa.iterrows():
        co = row["cod_ccaa"]
        pv = df_ccaa_v[(df_ccaa_v["cod_ccaa"] == co) & (df_ccaa_v["cod_partido"] != "00")].head(12)
        partidos_list = [
            {
                "cod": r["cod_partido"],
                "siglas": r["siglas_agrupacion"] or r["siglas"],
                "siglas_local": r["siglas"],
                "nombre": partido_lookup.get(str(r["cod_partido"]), {}).get("nombre") or r["siglas"],
                "color": r["color"],
                "votos": int(r["votos"]),
                "porc": float(r["porcentaje"]),
                "escanos": int(r["escanos"]),
                "delta_escanos": clean_val(r["delta_escanos"]),
                "delta_porc": clean_val(r["delta_porc"]),
            }
            for _, r in pv.iterrows()
        ]
        c_row = clean_dict(row.to_dict())
        c_row["votos_partidos"] = int((c_row["votos_validos"] or 0) - (c_row["votos_blancos"] or 0))
        c_row["censo_escrutado"] = int((c_row["votos_totales"] or 0) + (c_row["abstencion"] or 0))
        c_row["censo_pendiente"] = max(0, int((c_row["censo_noche"] or 0) - c_row["censo_escrutado"]))
        ccaas_out[co] = {
            **c_row,
            "ganador": partidos_list[0] if partidos_list else None,
            "partidos": partidos_list,
        }

    # Provincias dict indexado por cod_prov
    radar_by_prov = {r["cod_prov"]: clean_dict(r) for r in df_radar.to_dict("records")}
    provs_out = {}
    for _, row in df_prov.iterrows():
        co = row["cod_prov"]
        pv = df_prov_v[(df_prov_v["cod_prov"] == co) & (df_prov_v["cod_partido"] != "00")].head(15)
        partidos_list = [
            {
                "cod": r["cod_partido"],
                "siglas": r["siglas_agrupacion"] or r["siglas"],
                "siglas_local": r["siglas"],
                "nombre": partido_lookup.get(str(r["cod_partido"]), {}).get("nombre") or r["siglas"],
                "color": r["color"],
                "votos": int(r["votos"]),
                "porc": float(r["porcentaje"]),
                "escanos": int(r["escanos"]),
                "delta_escanos": clean_val(r["delta_escanos"]),
                "delta_porc": clean_val(r["delta_porc"]),
                "votos_23j_pro": clean_val(r["votos_23j_pro"]),
                "votos_23j_def": clean_val(r["votos_23j_def"]),
            }
            for _, r in pv.iterrows()
        ]
        p_row = clean_dict(row.to_dict())
        p_row["votos_partidos"] = int((p_row["votos_validos"] or 0) - (p_row["votos_blancos"] or 0))
        p_row["censo_escrutado"] = int((p_row["votos_totales"] or 0) + (p_row["abstencion"] or 0))
        p_row["censo_pendiente"] = max(0, int((p_row["censo_noche"] or 0) - p_row["censo_escrutado"]))
        provs_out[co] = {
            **p_row,
            "ganador": partidos_list[0] if partidos_list else None,
            "partidos": partidos_list,
            "cera": radar_by_prov.get(co),
        }

    # TopoJSON nacionales
    topo_ccaa = json.loads((GEO_DIR / "espana_ccaa.topojson").read_text(encoding="utf-8"))
    topo_prov = json.loads((GEO_DIR / "espana_provincias.topojson").read_text(encoding="utf-8"))

    core_payload = {
        "metadata": meta,
        "validation": val_rep,
        "espana": espana_summary,
        "ccaas": ccaas_out,
        "provincias": provs_out,
        "radar_cera": [clean_dict(r) for r in df_radar.to_dict("records")],
        "topo": {
            "ccaa": topo_ccaa,
            "prov": topo_prov,
        },
    }

    core_js = "window.ELEC29N_CORE = " + json.dumps(core_payload, ensure_ascii=False, separators=(",", ":")) + ";\n"
    core_path = WEB_DIR / "core_bundle.js"
    core_path.write_text(core_js, encoding="utf-8")

    # Generar 52 archivos prov_XX.js para drill-down municipal bajo demanda
    mun_v_grouped = df_mun_v.groupby("cod_mun")
    mun_files = 0
    for cod_prov, mdf in df_mun.groupby("cod_prov"):
        topo_path = GEO_DIR / "municipios_por_prov" / f"prov_{cod_prov}.topojson"
        topo_obj = json.loads(topo_path.read_text(encoding="utf-8")) if topo_path.exists() else None

        muns_dict = {}
        for _, mrow in mdf.iterrows():
            cm = mrow["cod_mun"]
            sid = mrow["scope_id"]
            plist = []
            if cm in mun_v_grouped.groups:
                sub = mun_v_grouped.get_group(cm)
                sub = sub[sub["cod_partido"] != "00"].head(8)
                for _, vr in sub.iterrows():
                    plist.append(
                        {
                            "siglas": vr["siglas_agrupacion"] or vr["siglas"],
                            "siglas_local": vr["siglas"],
                            "nombre": partido_lookup.get(str(vr["cod_partido"]), {}).get("nombre") or vr["siglas"],
                            "color": vr["color"],
                            "votos": int(vr["votos"]),
                            "porc": float(vr["porcentaje"]),
                        }
                    )
            c_noche = clean_val(mrow.get("censo_noche"))
            c_escr = clean_val(mrow.get("censo_escrutado"))
            c_pend = max(0, int(c_noche - c_escr)) if (c_noche is not None and c_escr is not None) else 0
            muns_dict[sid] = {
                "cod_mun": cm,
                "nombre": mrow["nombre"],
                "votos_sum": int(mrow["votos_partidos_sum"]),
                "censo_ine": clean_val(mrow.get("censo_ine")),
                "censo_noche": c_noche,
                "censo_escrutado": c_escr,
                "censo_pendiente": c_pend,
                "votos_totales": clean_val(mrow.get("votos_totales")),
                "votos_validos": clean_val(mrow.get("votos_validos")),
                "votos_partidos": clean_val(mrow.get("votos_partidos")),
                "votos_blancos": clean_val(mrow.get("votos_blancos")),
                "votos_nulos": clean_val(mrow.get("votos_nulos")),
                "abstencion": clean_val(mrow.get("abstencion")),
                "participacion": clean_val(mrow.get("participacion")),
                "porc_escrutado": clean_val(mrow.get("porc_escrutado")),
                "ganador": mrow["ganador_siglas"],
                "color": mrow["ganador_color"],
                "ganador_porc": float(mrow["ganador_porc"]),
                "partidos": plist,
            }

        payload = {"cod_prov": cod_prov, "topo": topo_obj, "municipios": muns_dict}
        js_txt = (
            f"window.__registerProvMun({json.dumps(cod_prov)}, "
            + json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
            + ");\n"
        )
        (prov_mun_dir / f"prov_{cod_prov}.js").write_text(js_txt, encoding="utf-8")
        mun_files += 1

    print(
        f"Paquetes web generados: core_bundle.js ({core_path.stat().st_size / 1e3:.1f} KB) + "
        f"{mun_files} módulos municipales en data/resultados/web/prov_mun/"
    )


if __name__ == "__main__":
    main()
