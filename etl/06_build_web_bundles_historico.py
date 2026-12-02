"""
ETL 06 — Generación de Cartografía Compartida y Paquetes Web Históricos (1977–2026)
(Compatibles 100% con file:// y GitHub Pages mediante carga dinámica <script>)

Genera:
  1. data/resultados/web/geo/
       - geo_es.js               (TopoJSON compartido CCAA + Provincias con properties.cod)
       - prov_{XX}.js            (52 TopoJSON municipales compartidos con properties.cod = cod_mun INE 5 dígitos)
  2. data/resultados/web/manifest.js
       - Catálogo maestro de las 17 convocatorias ordenadas de 2026-11 a 1977-06
  3. data/resultados/web/elecciones/{YYYY-MM}/
       - core.js                 (España, CCAA, Provincias, Radar CERA/Último Escaño, metadatos)
       - mun/prov_{XX}.js        (52 paquetes municipales compactos por convocatoria)
"""

from __future__ import annotations

import json
import math
import time
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_29N_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "mir_29N"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
GEO_SRC_DIR = ROOT_DIR / "data" / "resultados" / "geo"
WEB_DIR = ROOT_DIR / "data" / "resultados" / "web"
DB_29N_PATH = PROC_DIR / "elecciones_29N.duckdb"
DB_HIST_PATH = PROC_DIR / "elecciones_historico.duckdb"

# Fusiones históricas relevantes de municipios (código INE antiguo -> código INE 2026)
# Permite que el polígono del municipio actual muestre el agregado histórico sin huecos en el mapa.
HISTORICAL_MERGE_TO_2026: dict[str, str] = {
    # Galicia
    "15026": "15902",  # Cesuras -> Oza-Cesuras (2013)
    "15063": "15902",  # Oza dos Ríos -> Oza-Cesuras (2013)
    "36011": "36902",  # Cerdedo -> Cerdedo-Cotobade (2016)
    "36012": "36902",  # Cotobade -> Cerdedo-Cotobade (2016)
    # Álava / País Vasco
    "01012": "01043",  # Barriobusto -> Oyón-Oion
    "01015": "01902",  # Bergüenda -> Lantarón
    "01048": "01902",  # Salcedo -> Lantarón
    "01026": "01901",  # Iruña -> Iruña Oka
    "01029": "01043",  # Labraza -> Oyón-Oion
    "01045": "01030",  # Pipaón -> Lagrán
    # Almería
    "04025": "04029",  # Benínar -> Berja
    "04039": "04010",  # Darrícal -> Alcolea
    "04040": "04901",  # Doña María Ocaña -> Las Tres Villas
    "04042": "04901",  # Escúllar -> Las Tres Villas
    # Barcelona
    "08173": "08901",  # Pruit -> Rupit i Pruit
}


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


def export_shared_geo(con_29n: duckdb.DuckDBPyConnection) -> set[str]:
    """Exporta cartografía compartida en data/resultados/web/geo/ indexada por códigos INE."""
    geo_out = WEB_DIR / "geo"
    geo_out.mkdir(parents=True, exist_ok=True)

    # Mapas scope_id -> código estándar (cod_ccaa, cod_prov, cod_mun)
    ccaa_map = dict(con_29n.execute("SELECT scope_id, cod_ccaa FROM congreso_ccaa").fetchall())
    prov_map = dict(con_29n.execute("SELECT scope_id, cod_prov FROM congreso_prov").fetchall())
    mun_map = dict(con_29n.execute("SELECT scope_id, cod_mun FROM congreso_mun").fetchall())

    def rekey_topo(topo_obj: dict[str, Any], id_map: dict[str, str]) -> dict[str, Any]:
        geoms = topo_obj.get("objects", {}).get("collection", {}).get("geometries", [])
        for g in geoms:
            props = g.get("properties") or {}
            sid = props.get("name")
            if sid in id_map:
                props["cod"] = id_map[sid]
                del props["name"]
            g["properties"] = props
        return topo_obj

    topo_ccaa = rekey_topo(json.loads((GEO_SRC_DIR / "espana_ccaa.topojson").read_text(encoding="utf-8")), ccaa_map)
    topo_prov = rekey_topo(json.loads((GEO_SRC_DIR / "espana_provincias.topojson").read_text(encoding="utf-8")), prov_map)

    geo_es_js = (
        "window.__registerGeoEs("
        + json.dumps({"ccaa": topo_ccaa, "prov": topo_prov}, ensure_ascii=False, separators=(",", ":"))
        + ");\n"
    )
    (geo_out / "geo_es.js").write_text(geo_es_js, encoding="utf-8")

    mun_codes_2026: set[str] = set(mun_map.values())
    prov_files = 0
    for ppath in sorted((GEO_SRC_DIR / "municipios_por_prov").glob("prov_*.topojson")):
        cod_prov = ppath.stem.replace("prov_", "")
        topo_m = rekey_topo(json.loads(ppath.read_text(encoding="utf-8")), mun_map)
        js_txt = (
            f"window.__registerGeoProv({json.dumps(cod_prov)},"
            + json.dumps(topo_m, ensure_ascii=False, separators=(",", ":"))
            + ");\n"
        )
        (geo_out / f"prov_{cod_prov}.js").write_text(js_txt, encoding="utf-8")
        prov_files += 1

    total_kb = sum(f.stat().st_size for f in geo_out.glob("*.js")) / 1024
    print(f"[GEO] Cartografía compartida exportada en web/geo/: geo_es.js + {prov_files} provincias ({total_kb/1024:.2f} MB)")
    return mun_codes_2026


def load_senado_29n(df_partidos_26: pd.DataFrame) -> list[dict[str, Any]]:
    """Carga el resumen del Senado 29-N 2026 (única convocatoria con snapshot de Senado)."""
    es_sen_path = RAW_29N_DIR / "espana_senado.json"
    partidos_path = RAW_29N_DIR / "partidos.json"
    if not es_sen_path.exists() or not partidos_path.exists():
        return []
    es_sen_raw = json.loads(es_sen_path.read_text(encoding="utf-8"))
    partidos_raw = json.loads(partidos_path.read_text(encoding="utf-8"))
    elec3_cat = next((e for e in partidos_raw["elecciones"] if e["eleccion"] == 3), None)
    senado_cat = elec3_cat["convocatoria"].get("11-26", {}).get("partidos", {}) if elec3_cat else {}
    partido_lookup = df_partidos_26.set_index("cod_partido").to_dict("index")

    esc_sen = es_sen_raw["scope"]["escrutinio"]
    sen_partidos = []
    for p in esc_sen.get("partidos", []):
        if p["cargos"]["pro"] > 0:
            cod = str(p["codigo"])
            sm = senado_cat.get(cod) or {}
            agrup = str(sm.get("agrupacion") or cod)
            sm_ag = senado_cat.get(agrup) or sm
            siglas = sm_ag.get("siglas") or sm.get("siglas") or partido_lookup.get(cod, {}).get("siglas") or cod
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
    return sen_partidos


def main() -> None:
    t0 = time.time()
    WEB_DIR.mkdir(parents=True, exist_ok=True)
    elec_root = WEB_DIR / "elecciones"
    elec_root.mkdir(parents=True, exist_ok=True)

    con_29n = duckdb.connect(str(DB_29N_PATH), read_only=True)
    mun_codes_2026 = export_shared_geo(con_29n)
    con_29n.close()

    meta_29n = json.loads((RAW_29N_DIR / "metadata.json").read_text(encoding="utf-8"))

    con = duckdb.connect(str(DB_HIST_PATH), read_only=True)
    df_convs = con.execute("SELECT * FROM convocatorias ORDER BY convocatoria DESC").df()

    manifest_list = []
    total_web_bytes = 0

    for _, crow in df_convs.iterrows():
        conv = crow["convocatoria"]
        is_prov = bool(crow["provisional"])
        conv_dir = elec_root / conv
        mun_dir = conv_dir / "mun"
        mun_dir.mkdir(parents=True, exist_ok=True)

        df_part = con.execute("SELECT * FROM partidos WHERE convocatoria = ?", [conv]).df()
        df_es = con.execute("SELECT * FROM congreso_espana WHERE convocatoria = ?", [conv]).df()
        df_es_v = con.execute(
            "SELECT * FROM congreso_espana_votos WHERE convocatoria = ? ORDER BY escanos DESC, votos DESC", [conv]
        ).df()
        df_ccaa = con.execute("SELECT * FROM congreso_ccaa WHERE convocatoria = ? ORDER BY cod_ccaa", [conv]).df()
        df_ccaa_v = con.execute(
            "SELECT * FROM congreso_ccaa_votos WHERE convocatoria = ? ORDER BY cod_ccaa, votos DESC", [conv]
        ).df()
        df_prov = con.execute("SELECT * FROM congreso_prov WHERE convocatoria = ? ORDER BY cod_prov", [conv]).df()
        df_prov_v = con.execute(
            "SELECT * FROM congreso_prov_votos WHERE convocatoria = ? ORDER BY cod_prov, votos DESC", [conv]
        ).df()
        df_mun = con.execute("SELECT * FROM congreso_mun WHERE convocatoria = ? ORDER BY cod_prov, cod_mun", [conv]).df()
        df_mun_v = con.execute(
            "SELECT * FROM congreso_mun_votos WHERE convocatoria = ? ORDER BY cod_mun, rank", [conv]
        ).df()
        df_radar = con.execute(
            "SELECT * FROM cera_radar_prov WHERE convocatoria = ? ORDER BY ratio_sobre_cera_23j NULLS LAST, votos_faltantes",
            [conv],
        ).df()

        partido_lookup = df_part.set_index("cod_partido").to_dict("index")

        # Resumen nacional
        es_row = clean_dict(df_es.iloc[0].to_dict())
        es_partidos = []
        for _, r in df_es_v.iterrows():
            if int(r["escanos"]) > 0 or float(r["porcentaje"]) >= 0.35:
                es_partidos.append(
                    {
                        "cod": str(r["cod_partido"]),
                        "siglas": r["siglas_agrupacion"] or r["siglas"],
                        "siglas_local": r["siglas"],
                        "nombre": r["nombre"] or r["siglas"],
                        "color": r["color"] or "#64748b",
                        "votos": int(r["votos"]),
                        "porc": float(r["porcentaje"]),
                        "escanos": int(r["escanos"]),
                    }
                )

        sen_partidos = load_senado_29n(df_part) if conv == "2026-11" else []
        espana_summary = {
            **es_row,
            "cargos_senado": int(sum(x["escanos"] for x in sen_partidos)),
            "congreso": es_partidos,
            "senado": sen_partidos,
        }

        # CCAA
        ccaas_out = {}
        ccaa_v_grp = df_ccaa_v.groupby("cod_ccaa")
        for _, row in df_ccaa.iterrows():
            co = str(row["cod_ccaa"])
            plist = []
            if co in ccaa_v_grp.groups:
                sub = ccaa_v_grp.get_group(co).head(12)
                for _, r in sub.iterrows():
                    plist.append(
                        {
                            "cod": str(r["cod_partido"]),
                            "siglas": r["siglas_agrupacion"] or r["siglas"],
                            "siglas_local": r["siglas"],
                            "nombre": partido_lookup.get(str(r["cod_partido"]), {}).get("nombre") or r["siglas"],
                            "color": r["color"] or "#64748b",
                            "votos": int(r["votos"]),
                            "porc": float(r["porcentaje"]),
                            "escanos": int(r["escanos"]),
                        }
                    )
            c_row = clean_dict(row.to_dict())
            c_row.pop("convocatoria", None)
            ccaas_out[co] = {
                **c_row,
                "ganador": plist[0] if plist else None,
                "partidos": plist,
            }

        # Provincias
        radar_by_prov = {}
        radar_list = []
        for r in df_radar.to_dict("records"):
            cr = clean_dict(r)
            cr.pop("convocatoria", None)
            radar_by_prov[str(cr["cod_prov"])] = cr
            radar_list.append(cr)

        provs_out = {}
        prov_v_grp = df_prov_v.groupby("cod_prov")
        for _, row in df_prov.iterrows():
            co = str(row["cod_prov"])
            plist = []
            if co in prov_v_grp.groups:
                sub = prov_v_grp.get_group(co).head(15)
                for _, r in sub.iterrows():
                    plist.append(
                        {
                            "cod": str(r["cod_partido"]),
                            "siglas": r["siglas_agrupacion"] or r["siglas"],
                            "siglas_local": r["siglas"],
                            "nombre": partido_lookup.get(str(r["cod_partido"]), {}).get("nombre") or r["siglas"],
                            "color": r["color"] or "#64748b",
                            "votos": int(r["votos"]),
                            "porc": float(r["porcentaje"]),
                            "escanos": int(r["escanos"]),
                        }
                    )
            p_row = clean_dict(row.to_dict())
            p_row.pop("convocatoria", None)
            provs_out[co] = {
                **p_row,
                "ganador": plist[0] if plist else None,
                "partidos": plist,
                "cera": radar_by_prov.get(co),
            }

        # Metadata de convocatoria
        meta_obj = {
            "convocatoria": conv,
            "fecha": crow["fecha"],
            "label": crow["label"],
            "titulo": crow["titulo"],
            "provisional": is_prov,
            "fuente": crow["fuente"],
            "porc_escrutado": float(crow["porc_escrutado"]),
            "municipios_count": int(crow["municipios_count"]),
        }
        if conv == "2026-11":
            meta_obj["envio_congreso"] = meta_29n.get("envio_congreso")
            meta_obj["fecha_escrutinio_congreso"] = meta_29n.get("fecha_escrutinio_congreso")

        core_payload = {
            "metadata": meta_obj,
            "validation": {
                "total_provinces": len(provs_out),
                "dhondt_seat_mismatches": int(crow["dhondt_mismatches"]),
                "total_seats": int(crow["total_escanos"]),
            },
            "espana": espana_summary,
            "ccaas": ccaas_out,
            "provincias": provs_out,
            "radar_cera": radar_list,
        }

        core_js = (
            f"window.__registerElectionCore({json.dumps(conv)},"
            + json.dumps(core_payload, ensure_ascii=False, separators=(",", ":"))
            + ");\n"
        )
        core_path = conv_dir / "core.js"
        core_path.write_text(core_js, encoding="utf-8")
        conv_bytes = core_path.stat().st_size

        # Exportar 52 archivos municipales compactos
        # Estructura compacta:
        #   p: [[siglas_agrup, siglas_local, nombre, color], ...]
        #   m: { cod_mun: [nombre, censo_noche, v_tot, v_val, v_bl, v_nul, abst, part, escr, [[p_idx, votos, porc], ...], nota_opcional] }
        mun_v_by_cm: dict[str, list[tuple[str, str, str, str, int, float]]] = {}
        for r in df_mun_v.itertuples(index=False):
            if r.rank > 6:
                continue
            cod_p = str(r.cod_partido)
            pm = partido_lookup.get(cod_p, {})
            mun_v_by_cm.setdefault(str(r.cod_mun), []).append(
                (
                    r.siglas_agrupacion or r.siglas,
                    r.siglas,
                    pm.get("nombre") or r.siglas,
                    r.color or "#64748b",
                    int(r.votos),
                    round(float(r.porcentaje), 2),
                )
            )

        for cod_prov, mdf in df_mun.groupby("cod_prov"):
            cod_prov_s = str(cod_prov)
            party_table: list[list[str]] = []
            party_idx_map: dict[tuple[str, str, str], int] = {}

            def get_pidx(sig_ag: str, sig_loc: str, nom: str, col: str) -> int:
                key = (sig_ag, sig_loc, col)
                idx = party_idx_map.get(key)
                if idx is None:
                    idx = len(party_table)
                    party_idx_map[key] = idx
                    party_table.append([sig_ag, sig_loc, nom, col])
                return idx

            # Agrupar posibles fusiones históricas hacia código INE 2026
            merged_buckets: dict[str, list[dict[str, Any]]] = {}
            muns_compact: dict[str, list[Any]] = {}

            for r in mdf.itertuples(index=False):
                cm = str(r.cod_mun).zfill(5)
                target_cm = cm if cm in mun_codes_2026 else HISTORICAL_MERGE_TO_2026.get(cm)
                if target_cm is None:
                    continue  # Municipio antiguo absorbido sin polígono propio (se conserva íntegro en DuckDB)

                if target_cm != cm:
                    merged_buckets.setdefault(target_cm, []).append(
                        {
                            "cm": cm,
                            "nombre": r.nombre,
                            "censo_noche": int(r.censo_noche),
                            "v_tot": int(r.votos_totales),
                            "v_val": int(r.votos_validos),
                            "v_bl": int(r.votos_blancos),
                            "v_nul": int(r.votos_nulos),
                            "abst": int(r.abstencion),
                            "votes": mun_v_by_cm.get(cm, []),
                        }
                    )
                    continue

                vlist = mun_v_by_cm.get(cm, [])
                p_arr = [[get_pidx(sa, sl, nm, cl), vt, pc] for (sa, sl, nm, cl, vt, pc) in vlist]
                muns_compact[cm] = [
                    r.nombre,
                    int(r.censo_noche),
                    int(r.votos_totales),
                    int(r.votos_validos),
                    int(r.votos_blancos),
                    int(r.votos_nulos),
                    int(r.abstencion),
                    round(float(r.participacion), 2),
                    round(float(r.porc_escrutado), 2),
                    p_arr,
                ]

            # Procesar fusiones históricas (ej. Cesuras + Oza dos Ríos -> Oza-Cesuras)
            for target_cm, items in merged_buckets.items():
                if target_cm in muns_compact:
                    continue
                c_noche = sum(x["censo_noche"] for x in items)
                v_tot = sum(x["v_tot"] for x in items)
                v_val = sum(x["v_val"] for x in items)
                v_bl = sum(x["v_bl"] for x in items)
                v_nul = sum(x["v_nul"] for x in items)
                abst = sum(x["abst"] for x in items)
                part_pct = round((v_tot / c_noche) * 100, 2) if c_noche > 0 else 0.0
                agg_v: dict[tuple[str, str, str, str], int] = {}
                for x in items:
                    for sa, sl, nm, cl, vt, _ in x["votes"]:
                        agg_v[(sa, sl, nm, cl)] = agg_v.get((sa, sl, nm, cl), 0) + vt
                sorted_v = sorted(agg_v.items(), key=lambda kv: kv[1], reverse=True)[:6]
                p_arr = [
                    [get_pidx(sa, sl, nm, cl), vt, round((vt / v_val) * 100, 2) if v_val > 0 else 0.0]
                    for ((sa, sl, nm, cl), vt) in sorted_v
                ]
                nombres_ant = " + ".join(x["nombre"] for x in items)
                muns_compact[target_cm] = [
                    nombres_ant,
                    c_noche,
                    v_tot,
                    v_val,
                    v_bl,
                    v_nul,
                    abst,
                    part_pct,
                    100.0,
                    p_arr,
                    f"Fusión histórica ({nombres_ant})",
                ]

            payload_m = {"p": party_table, "m": muns_compact}
            js_m = (
                f"window.__registerElectionMun({json.dumps(conv)},{json.dumps(cod_prov_s)},"
                + json.dumps(payload_m, ensure_ascii=False, separators=(",", ":"))
                + ");\n"
            )
            mpath = mun_dir / f"prov_{cod_prov_s}.js"
            mpath.write_text(js_m, encoding="utf-8")
            conv_bytes += mpath.stat().st_size

        total_web_bytes += conv_bytes
        manifest_list.append(
            {
                "id": conv,
                "fecha": crow["fecha"],
                "label": crow["label"],
                "titulo": crow["titulo"],
                "provisional": is_prov,
                "porc_escrutado": float(crow["porc_escrutado"]),
                "participacion": float(crow["participacion"]),
                "censo_escrutado": int(crow["censo_escrutado"]),
                "ganador_siglas": crow["ganador_siglas"],
                "ganador_color": crow["ganador_color"],
                "municipios_count": int(crow["municipios_count"]),
            }
        )
        print(f"  OK {conv} ({crow['label']:>9}) | {conv_bytes/1e6:.2f} MB (core + 52 mun)")

    con.close()

    manifest_js = (
        "window.ELEC_MANIFEST = "
        + json.dumps({"elecciones": manifest_list}, ensure_ascii=False, separators=(",", ":"))
        + ";\n"
    )
    (WEB_DIR / "manifest.js").write_text(manifest_js, encoding="utf-8")

    geo_bytes = sum(f.stat().st_size for f in (WEB_DIR / "geo").glob("*.js"))
    print(
        f"\nCompletado en {time.time() - t0:.1f}s | "
        f"Geo compartida: {geo_bytes/1e6:.2f} MB | "
        f"17 Convocatorias: {total_web_bytes/1e6:.2f} MB | "
        f"TOTAL web/: {(geo_bytes + total_web_bytes)/1e6:.2f} MB"
    )


if __name__ == "__main__":
    main()
