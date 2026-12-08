"""
ETL 08 — Análisis Exacto CER (Urna) vs. CERA (Exterior) + Orígenes por País INE

1. Para las 13 convocatorias con desglose limpio en Infoelectoral (1986–2023):
   - Extrae exactamente por provincia, CCAA y España:
       Total definitivo (ficheros 07/08) = Urna CER (suma 05/06) + Exterior CERA (diferencia exacta).
   - Recalcula D'Hondt sobre votos Solo Urna (CER) y lo compara con los escaños definitivos (CER+CERA)
     para detectar TODOS los vuelcos reales de escaños provocados por el voto CERA.
2. Para las 8 convocatorias con cobertura mensual INE (2008–2026):
   - Cruza el corte mensual INE de `cera_prov_pais` más cercano al censo electoral oficial
     y extrae los países de origen por España, CCAA y cada una de las 52 provincias (con suma exacta = 100%).
3. Guarda las nuevas tablas en `elecciones_historico.duckdb` y actualiza únicamente los 17 `core.js`
   en `data/resultados/web/elecciones/{YYYY-MM}/core.js` (sin tocar los 884 archivos municipales ni geo/).
"""

from __future__ import annotations

import json
import math
import time
import zipfile
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
INFO_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "infoelectoral"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
WEB_DIR = ROOT_DIR / "data" / "resultados" / "web"
DB_HIST_PATH = PROC_DIR / "elecciones_historico.duckdb"
DB_INE_PATH = PROC_DIR / "ine_cera_pere.duckdb"

# Convocatorias donde Infoelectoral 07/08 (CER+CERA) - 05/06 (CER) separa limpiamente el voto CERA
CERA_SPLIT_CONVS = {
    "2023-07", "2019-11", "2019-04", "2016-06", "2015-12",
    "2011-11", "2008-03", "2004-03", "2000-03", "1996-03",
    "1993-06", "1989-10", "1986-06",
}

# Corte mensual INE (cera_prov_pais) más cercano al cierre censal oficial de cada convocatoria (2008–2026)
INE_CUT_BY_CONV: dict[str, str] = {
    "2026-11": "2026-11-01",
    "2023-07": "2023-06-01",
    "2019-11": "2019-10-01",
    "2019-04": "2019-03-01",
    "2016-06": "2016-05-01",
    "2015-12": "2015-11-01",
    "2011-11": "2011-10-01",
    "2008-03": "2008-02-01",
}


def dhondt_seats(votes_by_party: dict[str, int], seats: int, valid_votes: int, thr_pct: float = 3.0) -> dict[str, int]:
    min_v = valid_votes * (thr_pct / 100.0)
    elig = [(cod, v) for cod, v in votes_by_party.items() if v >= min_v and v > 0]
    if not elig:
        elig = [(cod, v) for cod, v in votes_by_party.items() if v > 0]
    quots = []
    for cod, v in elig:
        for d in range(1, seats + 1):
            quots.append((v / d, v, cod))
    quots.sort(key=lambda x: (x[0], x[1]), reverse=True)
    out = {cod: 0 for cod in votes_by_party}
    for _, _, cod in quots[:seats]:
        out[cod] = out.get(cod, 0) + 1
    return out


def extract_cer_cera_for_conv(conv: str, con_h: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Calcula la descomposición exacta Total = CER (Urna) + CERA (Exterior) para una convocatoria 1986–2023."""
    yyyy, mm = conv.split("-")
    zpath = INFO_DIR / f"02{yyyy}{mm}_MUNI.zip"

    # Cargar catálogo de partidos ya normalizado en DuckDB (colores + agrupaciones)
    df_part = con_h.execute("SELECT * FROM partidos WHERE convocatoria = ?", [conv]).df()
    p_lookup = df_part.set_index("cod_partido").to_dict("index")

    with zipfile.ZipFile(zpath) as z:
        names = z.namelist()
        f05 = next(n for n in names if n.startswith("05") and n.endswith(".DAT"))
        f06 = next(n for n in names if n.startswith("06") and n.endswith(".DAT"))
        f07 = next(n for n in names if n.startswith("07") and n.endswith(".DAT"))
        f08 = next(n for n in names if n.startswith("08") and n.endswith(".DAT"))
        lines05 = z.read(f05).decode("latin-1").splitlines()
        lines06 = z.read(f06).decode("latin-1").splitlines()
        lines07 = z.read(f07).decode("latin-1").splitlines()
        lines08 = z.read(f08).decode("latin-1").splitlines()

    # 1. Sumar CER (Urna) por provincia desde 05 (solo distrito == '99')
    cer_prov: dict[str, dict[str, int]] = {}
    for l in lines05:
        if len(l) < 213 or l[16:18] != "99":
            continue
        prov = l[11:13]
        c_escr = int(l[149:157].strip() or 0)
        c_ine = int(l[141:149].strip() or 0)
        censo = c_escr if c_escr > 0 else c_ine
        bl = int(l[189:197].strip() or 0)
        nul = int(l[197:205].strip() or 0)
        cand = int(l[205:213].strip() or 0)
        d = cer_prov.setdefault(prov, {"censo": 0, "bl": 0, "nul": 0, "cand": 0})
        d["censo"] += censo
        d["bl"] += bl
        d["nul"] += nul
        d["cand"] += cand

    # 2. Sumar votos CER (Urna) por provincia y partido desde 06 (solo distrito == '99')
    cer_prov_v: dict[str, dict[str, int]] = {}
    for l in lines06:
        if len(l) < 30 or l[14:16] != "99":
            continue
        v = int(l[22:30].strip() or 0)
        if v <= 0:
            continue
        prov = l[9:11]
        cod = l[16:22]
        pv = cer_prov_v.setdefault(prov, {})
        pv[cod] = pv.get(cod, 0) + v

    # 3. Leer Totales definitivos provinciales desde 07 y 08
    tot_prov: dict[str, dict[str, Any]] = {}
    ccaa_names: dict[str, str] = {}
    for l in lines07:
        if len(l) < 155:
            continue
        ccaa = l[9:11]
        prov = l[11:13]
        if prov == "99" and ccaa != "99":
            ccaa_names[ccaa] = l[14:64].strip()

    for l in lines07:
        if len(l) < 155:
            continue
        ccaa = l[9:11]
        prov = l[11:13]
        if prov == "99":
            continue
        c_escr = int(l[85:93].strip() or 0)
        c_ine = int(l[77:85].strip() or 0)
        censo = c_escr if c_escr > 0 else c_ine
        bl = int(l[125:133].strip() or 0)
        nul = int(l[133:141].strip() or 0)
        cand = int(l[141:149].strip() or 0)
        cargos = int(l[149:155].strip() or 0)
        tot_prov[prov] = {
            "cod_prov": prov,
            "nombre": l[14:64].strip(),
            "cod_ccaa": ccaa,
            "nombre_ccaa": ccaa_names.get(ccaa, ""),
            "cargos": cargos,
            "censo": censo,
            "bl": bl,
            "nul": nul,
            "cand": cand,
        }

    tot_prov_v: dict[str, dict[str, tuple[int, int]]] = {}
    for l in lines08:
        if len(l) < 33:
            continue
        prov = l[11:13]
        if prov == "99":
            continue
        cod = l[14:20]
        v = int(l[20:28].strip() or 0)
        esc = int(l[28:33].strip() or 0)
        if v == 0 and esc == 0:
            continue
        tot_prov_v.setdefault(prov, {})[cod] = (v, esc)

    # 4. Construir desglose provincial exacto + detección de vuelcos reales por CERA
    prov_summary_rows = []
    prov_party_rows = []
    flips = []
    prov_web_map: dict[str, dict[str, Any]] = {}

    # Acumuladores CCAA y España (sumados desde provincias para encaje aritmético 100% exacto)
    ccaa_agg: dict[str, dict[str, Any]] = {}
    es_agg = {
        "censo_cer": 0, "censo_cera": 0, "censo_total": 0,
        "vtot_cer": 0, "vtot_cera": 0, "vtot_total": 0,
        "vval_cer": 0, "vval_cera": 0, "vval_total": 0,
        "vbl_cer": 0, "vbl_cera": 0, "vbl_total": 0,
        "vnul_cer": 0, "vnul_cera": 0, "vnul_total": 0,
        "vcand_cer": 0, "vcand_cera": 0, "vcand_total": 0,
        "parties": {},  # siglas_agrup -> {siglas, nombre, color, v_cer, v_cera, v_tot, esc_cer, esc_tot}
    }

    for prov in sorted(tot_prov.keys()):
        tp = tot_prov[prov]
        cp = cer_prov.get(prov, {"censo": 0, "bl": 0, "nul": 0, "cand": 0})

        c_tot, c_cer = tp["censo"], cp["censo"]
        c_cera = c_tot - c_cer

        bl_tot, bl_cer = tp["bl"], cp["bl"]
        bl_cera = bl_tot - bl_cer
        nul_tot, nul_cer = tp["nul"], cp["nul"]
        nul_cera = nul_tot - nul_cer
        cand_tot, cand_cer = tp["cand"], cp["cand"]
        cand_cera = cand_tot - cand_cer

        vval_tot = cand_tot + bl_tot
        vval_cer = cand_cer + bl_cer
        vval_cera = cand_cera + bl_cera

        vtot_tot = vval_tot + nul_tot
        vtot_cer = vval_cer + nul_cer
        vtot_cera = vval_cera + nul_cera

        part_cer = round((vtot_cer / c_cer) * 100, 2) if c_cer > 0 else 0.0
        part_cera = round((vtot_cera / c_cera) * 100, 2) if c_cera > 0 else 0.0
        part_tot = round((vtot_tot / c_tot) * 100, 2) if c_tot > 0 else 0.0
        peso_cera_censo = round((c_cera / c_tot) * 100, 2) if c_tot > 0 else 0.0
        peso_cera_voto = round((vtot_cera / vtot_tot) * 100, 2) if vtot_tot > 0 else 0.0

        # Votos por partido (Total vs CER vs CERA) y D'Hondt Solo Urna
        pv_tot = tot_prov_v.get(prov, {})
        pv_cer = cer_prov_v.get(prov, {})
        all_cods = set(pv_tot.keys()) | set(pv_cer.keys())

        cer_votes_for_dhondt = {cod: pv_cer.get(cod, 0) for cod in all_cods}
        esc_cer_map = dhondt_seats(cer_votes_for_dhondt, tp["cargos"], vval_cer, thr_pct=3.0)

        p_items = []
        gained = []
        lost = []
        for cod in all_cods:
            vt, esct = pv_tot.get(cod, (0, 0))
            vc = pv_cer.get(cod, 0)
            vcera = vt - vc
            escc = esc_cer_map.get(cod, 0)
            pm = p_lookup.get(cod, {"siglas": cod, "siglas_agrupacion": cod, "nombre": cod, "color": "#64748b"})
            sig_ag = pm.get("siglas_agrupacion") or pm.get("siglas") or cod
            sig_loc = pm.get("siglas") or cod
            nom = pm.get("nombre") or sig_loc
            col = pm.get("color") or "#64748b"

            if esct > escc:
                gained.append((sig_ag, col, esct - escc, escc, esct, vcera))
            elif esct < escc:
                lost.append((sig_ag, col, escc - esct, escc, esct, vcera))

            p_items.append(
                {
                    "cod": cod,
                    "siglas": sig_ag,
                    "siglas_local": sig_loc,
                    "nombre": nom,
                    "color": col,
                    "v_cer": vc,
                    "v_cera": vcera,
                    "v_tot": vt,
                    "porc_cer": round((vc / vval_cer) * 100, 2) if vval_cer > 0 else 0.0,
                    "porc_cera": round((vcera / vval_cera) * 100, 2) if vval_cera > 0 else 0.0,
                    "porc_tot": round((vt / vval_tot) * 100, 2) if vval_tot > 0 else 0.0,
                    "esc_cer": escc,
                    "esc_tot": esct,
                    "delta_esc_cera": esct - escc,
                }
            )
            prov_party_rows.append({"convocatoria": conv, "cod_prov": prov, **p_items[-1]})

            # Acumular en CCAA y España por agrupación estatal
            for target_dict in (ccaa_agg.setdefault(tp["cod_ccaa"], {"parties": {}, "censo_cer": 0, "censo_cera": 0, "censo_total": 0, "vtot_cer": 0, "vtot_cera": 0, "vtot_total": 0, "vval_cer": 0, "vval_cera": 0, "vval_total": 0, "vbl_cer": 0, "vbl_cera": 0, "vbl_total": 0, "vnul_cer": 0, "vnul_cera": 0, "vnul_total": 0, "vcand_cer": 0, "vcand_cera": 0, "vcand_total": 0})["parties"], es_agg["parties"]):
                ep = target_dict.get(sig_ag)
                if not ep:
                    ep = {"siglas": sig_ag, "nombre": nom, "color": col, "v_cer": 0, "v_cera": 0, "v_tot": 0, "esc_cer": 0, "esc_tot": 0}
                    target_dict[sig_ag] = ep
                ep["v_cer"] += vc
                ep["v_cera"] += vcera
                ep["v_tot"] += vt
                ep["esc_cer"] += escc
                ep["esc_tot"] += esct

        # Registrar vuelcos reales
        hubo_vuelco = len(gained) > 0 and len(lost) > 0
        if hubo_vuelco:
            for g, l_item in zip(gained, lost):
                flips.append(
                    {
                        "cod_prov": prov,
                        "nombre": tp["nombre"],
                        "cod_ccaa": tp["cod_ccaa"],
                        "nombre_ccaa": tp["nombre_ccaa"],
                        "pierde_siglas": l_item[0],
                        "pierde_color": l_item[1],
                        "gana_siglas": g[0],
                        "gana_color": g[1],
                        "escanos_volcados": min(g[2], l_item[2]),
                        "votos_cera_ganador": g[5],
                        "votos_cera_perdedor": l_item[5],
                        "votos_cera_total": vtot_cera,
                    }
                )

        p_items.sort(key=lambda x: x["v_tot"], reverse=True)
        p_cera_sorted = sorted(p_items, key=lambda x: x["v_cera"], reverse=True)
        p_cer_sorted = sorted(p_items, key=lambda x: x["v_cer"], reverse=True)

        # Acumular totales CCAA y España
        for agg in (ccaa_agg[tp["cod_ccaa"]], es_agg):
            agg["censo_cer"] += c_cer
            agg["censo_cera"] += c_cera
            agg["censo_total"] += c_tot
            agg["vtot_cer"] += vtot_cer
            agg["vtot_cera"] += vtot_cera
            agg["vtot_total"] += vtot_tot
            agg["vval_cer"] += vval_cer
            agg["vval_cera"] += vval_cera
            agg["vval_total"] += vval_tot
            agg["vbl_cer"] += bl_cer
            agg["vbl_cera"] += bl_cera
            agg["vbl_total"] += bl_tot
            agg["vnul_cer"] += nul_cer
            agg["vnul_cera"] += nul_cera
            agg["vnul_total"] += nul_tot
            agg["vcand_cer"] += cand_cer
            agg["vcand_cera"] += cand_cera
            agg["vcand_total"] += cand_tot

        prov_rec = {
            "convocatoria": conv,
            "cod_prov": prov,
            "nombre": tp["nombre"],
            "cod_ccaa": tp["cod_ccaa"],
            "nombre_ccaa": tp["nombre_ccaa"],
            "cargos": tp["cargos"],
            "censo_cer": c_cer,
            "censo_cera": c_cera,
            "censo_total": c_tot,
            "peso_cera_censo": peso_cera_censo,
            "vtot_cer": vtot_cer,
            "vtot_cera": vtot_cera,
            "vtot_total": vtot_tot,
            "peso_cera_voto": peso_cera_voto,
            "vval_cer": vval_cer,
            "vval_cera": vval_cera,
            "vval_total": vval_tot,
            "vbl_cer": bl_cer,
            "vbl_cera": bl_cera,
            "vbl_total": bl_tot,
            "vnul_cer": nul_cer,
            "vnul_cera": nul_cera,
            "vnul_total": nul_tot,
            "vcand_cer": cand_cer,
            "vcand_cera": cand_cera,
            "vcand_total": cand_tot,
            "part_cer": part_cer,
            "part_cera": part_cera,
            "part_total": part_tot,
            "ganador_cer": p_cer_sorted[0]["siglas"] if p_cer_sorted else None,
            "ganador_cer_color": p_cer_sorted[0]["color"] if p_cer_sorted else "#64748b",
            "ganador_cer_porc": p_cer_sorted[0]["porc_cer"] if p_cer_sorted else 0.0,
            "ganador_cera": p_cera_sorted[0]["siglas"] if p_cera_sorted else None,
            "ganador_cera_color": p_cera_sorted[0]["color"] if p_cera_sorted else "#64748b",
            "ganador_cera_porc": p_cera_sorted[0]["porc_cera"] if p_cera_sorted else 0.0,
            "hubo_vuelco_cera": hubo_vuelco,
        }
        prov_summary_rows.append(prov_rec)

        prov_web_map[prov] = {
            **{k: v for k, v in prov_rec.items() if k != "convocatoria"},
            "partidos": p_items[:12],
        }

    def finalize_agg(a: dict[str, Any]) -> dict[str, Any]:
        c_cer, c_cera, c_tot = a["censo_cer"], a["censo_cera"], a["censo_total"]
        vt_cer, vt_cera, vt_tot = a["vtot_cer"], a["vtot_cera"], a["vtot_total"]
        vv_cer, vv_cera, vv_tot = a["vval_cer"], a["vval_cera"], a["vval_total"]
        plist = []
        for p in a["parties"].values():
            p_cer = round((p["v_cer"] / vv_cer) * 100, 2) if vv_cer > 0 else 0.0
            p_cera = round((p["v_cera"] / vv_cera) * 100, 2) if vv_cera > 0 else 0.0
            p_tot = round((p["v_tot"] / vv_tot) * 100, 2) if vv_tot > 0 else 0.0
            plist.append(
                {
                    **p,
                    "porc_cer": p_cer,
                    "porc_cera": p_cera,
                    "porc_tot": p_tot,
                    "sesgo_cera_pp": round(p_cera - p_cer, 2),
                    "delta_esc_cera": p["esc_tot"] - p["esc_cer"],
                }
            )
        plist.sort(key=lambda x: (x["esc_tot"], x["v_tot"]), reverse=True)
        p_cera_top = sorted(plist, key=lambda x: x["v_cera"], reverse=True)
        p_cer_top = sorted(plist, key=lambda x: x["v_cer"], reverse=True)
        return {
            "censo_cer": c_cer, "censo_cera": c_cera, "censo_total": c_tot,
            "peso_cera_censo": round((c_cera / c_tot) * 100, 2) if c_tot > 0 else 0.0,
            "vtot_cer": vt_cer, "vtot_cera": vt_cera, "vtot_total": vt_tot,
            "peso_cera_voto": round((vt_cera / vt_tot) * 100, 2) if vt_tot > 0 else 0.0,
            "vval_cer": vv_cer, "vval_cera": vv_cera, "vval_total": vv_tot,
            "vbl_cer": a["vbl_cer"], "vbl_cera": a["vbl_cera"], "vbl_total": a["vbl_total"],
            "vnul_cer": a["vnul_cer"], "vnul_cera": a["vnul_cera"], "vnul_total": a["vnul_total"],
            "vcand_cer": a["vcand_cer"], "vcand_cera": a["vcand_cera"], "vcand_total": a["vcand_total"],
            "part_cer": round((vt_cer / c_cer) * 100, 2) if c_cer > 0 else 0.0,
            "part_cera": round((vt_cera / c_cera) * 100, 2) if c_cera > 0 else 0.0,
            "part_total": round((vt_tot / c_tot) * 100, 2) if c_tot > 0 else 0.0,
            "ganador_cer": p_cer_top[0]["siglas"] if p_cer_top else None,
            "ganador_cer_color": p_cer_top[0]["color"] if p_cer_top else "#64748b",
            "ganador_cer_porc": p_cer_top[0]["porc_cer"] if p_cer_top else 0.0,
            "ganador_cera": p_cera_top[0]["siglas"] if p_cera_top else None,
            "ganador_cera_color": p_cera_top[0]["color"] if p_cera_top else "#64748b",
            "ganador_cera_porc": p_cera_top[0]["porc_cera"] if p_cera_top else 0.0,
            "partidos": [x for x in plist if x["esc_tot"] > 0 or x["porc_tot"] >= 0.35 or x["porc_cera"] >= 0.8][:15],
        }

    es_web = finalize_agg(es_agg)
    ccaa_web = {co: finalize_agg(a) for co, a in ccaa_agg.items()}

    return {
        "prov_summary_rows": prov_summary_rows,
        "prov_party_rows": prov_party_rows,
        "flips": flips,
        "web": {
            "disponible": True,
            "estado": "DEFINITIVO_DESGLOSADO",
            "espana": es_web,
            "ccaas": ccaa_web,
            "provincias": prov_web_map,
            "vuelcos": flips,
        },
    }


def load_ine_countries_for_cut(
    con_i: duckdb.DuckDBPyConnection,
    fecha_corte: str,
    prov_to_ccaa: dict[str, str],
) -> dict[str, Any]:
    """Extrae el Top países + Resto (encaje 100% exacto) para España, cada CCAA y cada provincia."""
    df = con_i.execute(
        "SELECT cod_prov, pais, CAST(SUM(electores) AS BIGINT) AS electores "
        "FROM cera_prov_pais WHERE fecha = ? GROUP BY cod_prov, pais",
        [fecha_corte],
    ).df()
    if df.empty:
        return {"disponible": False}

    def pack_top(sub_series: pd.Series, top_n: int = 10) -> dict[str, Any]:
        s = sub_series.sort_values(ascending=False)
        total = int(s.sum())
        top = s.head(top_n)
        resto = int(s.iloc[top_n:].sum()) if len(s) > top_n else 0
        items = [
            {"pais": str(k), "electores": int(v), "pct": round((int(v) / total) * 100, 2) if total > 0 else 0.0}
            for k, v in top.items()
        ]
        if resto > 0:
            items.append(
                {
                    "pais": f"RESTO ({len(s) - top_n} países)",
                    "electores": resto,
                    "pct": round((resto / total) * 100, 2) if total > 0 else 0.0,
                    "is_resto": True,
                }
            )
        return {"total": total, "num_paises": int(len(s)), "paises": items}

    es_pack = pack_top(df.groupby("pais")["electores"].sum(), top_n=12)

    df["cod_ccaa"] = df["cod_prov"].map(prov_to_ccaa)
    ccaa_packs = {}
    for cc, grp in df.groupby("cod_ccaa"):
        ccaa_packs[str(cc)] = pack_top(grp.groupby("pais")["electores"].sum(), top_n=10)

    prov_packs = {}
    for cp, grp in df.groupby("cod_prov"):
        prov_packs[str(cp)] = pack_top(grp.groupby("pais")["electores"].sum(), top_n=8)

    return {
        "disponible": True,
        "fecha_corte": fecha_corte,
        "fuente": "INE / Oficina del Censo Electoral (CERA cerrado)",
        "espana": es_pack,
        "ccaas": ccaa_packs,
        "provincias": prov_packs,
    }


def main() -> None:
    t0 = time.time()
    con_h = duckdb.connect(str(DB_HIST_PATH))
    con_i = duckdb.connect(str(DB_INE_PATH), read_only=True)

    df_convs = con_h.execute("SELECT convocatoria, label, provisional FROM convocatorias ORDER BY convocatoria DESC").df()
    prov_to_ccaa = dict(
        con_h.execute("SELECT DISTINCT cod_prov, cod_ccaa FROM congreso_prov WHERE convocatoria = '2026-11'").fetchall()
    )

    all_prov_rows = []
    all_party_rows = []
    all_flips = []

    print("[1/2] Calculando desglose CER vs CERA (1986–2023) y países INE (2008–2026)...")
    for _, crow in df_convs.iterrows():
        conv = crow["convocatoria"]
        lbl = crow["label"]
        is_prov = bool(crow["provisional"])

        # 1. Desglose voto CER vs CERA
        if conv in CERA_SPLIT_CONVS:
            res = extract_cer_cera_for_conv(conv, con_h)
            all_prov_rows.extend(res["prov_summary_rows"])
            all_party_rows.extend(res["prov_party_rows"])
            for fl in res["flips"]:
                all_flips.append({"convocatoria": conv, "label": lbl, **fl})
            cera_web = res["web"]
            es_c = cera_web["espana"]
            print(
                f"  OK {conv} ({lbl:>9}) | CERA censo={es_c['censo_cera']:>9,} | "
                f"votos={es_c['vtot_cera']:>7,} ({es_c['part_cera']:5.2f}%) | "
                f"vuelcos={len(res['flips'])}"
            )
        elif is_prov:
            cera_web = {
                "disponible": False,
                "estado": "PENDIENTE_ESCRUTINIO_CERA",
                "mensaje": (
                    f"Los votos CERA de {lbl} todavía están pendientes de escrutinio definitivo. "
                    "Se muestra el censo oficial CERA por país de origen (INE) y el radar predictivo de escaños en disputa."
                ),
                "vuelcos": [],
            }
            print(f"  .. {conv} ({lbl:>9}) | Votos CERA pendientes (provisional) + países INE 2026-11-01")
        else:
            cera_web = {
                "disponible": False,
                "estado": "NO_DESGLOSABLE_PRE_LOREG",
                "mensaje": f"En {lbl} (anterior a la LOREG de 1985), las actas oficiales de Infoelectoral no separan CER y CERA.",
                "vuelcos": [],
            }
            print(f"  -- {conv} ({lbl:>9}) | Pre-LOREG (sin desglose CER/CERA)")

        # 2. Países de origen INE (2008–2026)
        cut_date = INE_CUT_BY_CONV.get(conv)
        if cut_date:
            cera_web["origen_paises"] = load_ine_countries_for_cut(con_i, cut_date, prov_to_ccaa)
        else:
            cera_web["origen_paises"] = {
                "disponible": False,
                "mensaje": "El INE publica la serie digital CERA por provincia × país a partir de enero de 2006 (cobertura electoral desde 2008).",
            }

        # 3. Inyectar `cera_analisis` en data/resultados/web/elecciones/{conv}/core.js
        core_path = WEB_DIR / "elecciones" / conv / "core.js"
        txt = core_path.read_text(encoding="utf-8")
        prefix = f"window.__registerElectionCore({json.dumps(conv)},"
        assert txt.startswith(prefix), f"Formato inesperado en {core_path}"
        json_str = txt[len(prefix):].rstrip(";\n ")
        if json_str.endswith(")"):
            json_str = json_str[:-1]
        payload = json.loads(json_str)
        payload["cera_analisis"] = cera_web
        new_js = prefix + json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + ");\n"
        core_path.write_text(new_js, encoding="utf-8")

    # Guardar tablas analíticas en elecciones_historico.duckdb
    print("[2/2] Guardando tablas CER vs CERA en elecciones_historico.duckdb...")
    df_cera_prov = pd.DataFrame(all_prov_rows)
    df_cera_party = pd.DataFrame(all_party_rows)
    df_flips = pd.DataFrame(all_flips)

    con_h.execute("CREATE OR REPLACE TABLE congreso_cera_prov AS SELECT * FROM df_cera_prov")
    con_h.execute("CREATE OR REPLACE TABLE congreso_cera_prov_votos AS SELECT * FROM df_cera_party")
    con_h.execute("CREATE OR REPLACE TABLE congreso_cera_vuelcos AS SELECT * FROM df_flips")
    con_h.close()
    con_i.close()

    print(f"\n=== VUELCOS REALES DE ESCAÑOS POR VOTO CERA DETECTADOS (1986–2023): {len(df_flips)} ===")
    if not df_flips.empty:
        print(df_flips[["convocatoria", "nombre", "pierde_siglas", "gana_siglas", "votos_cera_total"]].to_string(index=False))

    web_mb = sum(p.stat().st_size for p in WEB_DIR.rglob("*") if p.is_file()) / 1e6
    print(f"\nCompletado en {time.time() - t0:.1f}s | Tamaño total data/resultados/web/: {web_mb:.2f} MB")


if __name__ == "__main__":
    main()
