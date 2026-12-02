"""
ETL 05 — Ingesta Histórica Oficial de Elecciones Generales (1977–2026) en DuckDB
Fuentes:
  - 1977–2023 (16 convocatorias definitivas): ZIPs oficiales .DAT de Infoelectoral (MIR)
    en data/resultados/raw/infoelectoral/02{YYYY}{MM}_MUNI.zip
  - 2026-11 (29-N 2026 provisional sin CERA): data/resultados/processed/elecciones_29N.duckdb
    y data/resultados/raw/mir_29N/

Genera:
  - data/resultados/processed/elecciones_historico.duckdb
    con todas las tablas unificadas mediante la columna `convocatoria` ('2026-11' .. '1977-06'):
      convocatorias, partidos, congreso_espana, congreso_espana_votos,
      congreso_ccaa, congreso_ccaa_votos, congreso_prov, congreso_prov_votos,
      congreso_mun, congreso_mun_votos, cera_radar_prov
"""

from __future__ import annotations

import hashlib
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
RAW_29N_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "mir_29N"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
DB_29N_PATH = PROC_DIR / "elecciones_29N.duckdb"
DB_HIST_PATH = PROC_DIR / "elecciones_historico.duckdb"

# Metadatos de las 17 convocatorias generales de la democracia española
CONVOCATORIAS_META: dict[str, dict[str, Any]] = {
    "2026-11": {"fecha": "2026-11-29", "label": "29-N 2026", "titulo": "Elecciones Generales 29 de noviembre de 2026", "provisional": True},
    "2023-07": {"fecha": "2023-07-23", "label": "23-J 2023", "titulo": "Elecciones Generales 23 de julio de 2023", "provisional": False},
    "2019-11": {"fecha": "2019-11-10", "label": "10-N 2019", "titulo": "Elecciones Generales 10 de noviembre de 2019", "provisional": False},
    "2019-04": {"fecha": "2019-04-28", "label": "28-A 2019", "titulo": "Elecciones Generales 28 de abril de 2019", "provisional": False},
    "2016-06": {"fecha": "2016-06-26", "label": "26-J 2016", "titulo": "Elecciones Generales 26 de junio de 2016", "provisional": False},
    "2015-12": {"fecha": "2015-12-20", "label": "20-D 2015", "titulo": "Elecciones Generales 20 de diciembre de 2015", "provisional": False},
    "2011-11": {"fecha": "2011-11-20", "label": "20-N 2011", "titulo": "Elecciones Generales 20 de noviembre de 2011", "provisional": False},
    "2008-03": {"fecha": "2008-03-09", "label": "9-M 2008", "titulo": "Elecciones Generales 9 de marzo de 2008", "provisional": False},
    "2004-03": {"fecha": "2004-03-14", "label": "14-M 2004", "titulo": "Elecciones Generales 14 de marzo de 2004", "provisional": False},
    "2000-03": {"fecha": "2000-03-12", "label": "12-M 2000", "titulo": "Elecciones Generales 12 de marzo de 2000", "provisional": False},
    "1996-03": {"fecha": "1996-03-03", "label": "3-M 1996", "titulo": "Elecciones Generales 3 de marzo de 1996", "provisional": False},
    "1993-06": {"fecha": "1993-06-06", "label": "6-J 1993", "titulo": "Elecciones Generales 6 de junio de 1993", "provisional": False},
    "1989-10": {"fecha": "1989-10-29", "label": "29-O 1989", "titulo": "Elecciones Generales 29 de octubre de 1989", "provisional": False},
    "1986-06": {"fecha": "1986-06-22", "label": "22-J 1986", "titulo": "Elecciones Generales 22 de junio de 1986", "provisional": False},
    "1982-10": {"fecha": "1982-10-28", "label": "28-O 1982", "titulo": "Elecciones Generales 28 de octubre de 1982", "provisional": False},
    "1979-03": {"fecha": "1979-03-01", "label": "1-M 1979", "titulo": "Elecciones Generales 1 de marzo de 1979", "provisional": False},
    "1977-06": {"fecha": "1977-06-15", "label": "15-J 1977", "titulo": "Elecciones Generales 15 de junio de 1977", "provisional": False},
}

# Paleta histórica coherente para fuerzas políticas de la democracia (1977–2026)
EXACT_COLORS: dict[str, str] = {
    "PP": "#0055a5",
    "AP": "#0055a5",
    "AP-PDP": "#0055a5",
    "AP-PDP-PL": "#0055a5",
    "CP": "#0055a5",
    "CD": "#0055a5",
    "UPN-PP": "#0055a5",
    "PP-PAR": "#0055a5",
    "PP-FORO": "#0055a5",
    "PP-EU": "#0055a5",
    "PSOE": "#e30613",
    "PSC-PSOE": "#e30613",
    "PSC": "#e30613",
    "PSE-PSOE": "#e30613",
    "PSE-EE": "#e30613",
    "PSE-EE (PSOE)": "#e30613",
    "PSdeG-PSOE": "#e30613",
    "PSOE-A": "#e30613",
    "PSOE-PROGR.": "#e30613",
    "UCD": "#16a34a",
    "CC-UCD": "#16a34a",
    "CDS": "#65a30d",
    "VOX": "#63be21",
    "SUMAR": "#e51c55",
    "FA": "#e51c55",
    "PODEMOS": "#6d28d9",
    "UP": "#6d28d9",
    "UNIDAS PODEMOS": "#6d28d9",
    "UNIDOS PODEMOS": "#6d28d9",
    "PODEMOS-IU": "#6d28d9",
    "PODEMOS-IU-EQUO": "#6d28d9",
    "ECP": "#6d28d9",
    "EN COMÚ PODEM": "#6d28d9",
    "EN MAREA": "#6d28d9",
    "PODEMOS-EU": "#6d28d9",
    "IU": "#b91c1c",
    "IU-LV": "#b91c1c",
    "IU-UPeC": "#b91c1c",
    "PCE": "#b91c1c",
    "PSUC": "#b91c1c",
    "PCE-PSUC": "#b91c1c",
    "Cs": "#f97316",
    "C's": "#f97316",
    "CIUDADANOS": "#f97316",
    "CIU": "#1e40af",
    "CiU": "#1e40af",
    "PDC": "#1e40af",
    "CDC": "#1e40af",
    "DL": "#1e40af",
    "JXCAT": "#00c3b2",
    "JxCAT-JUNTS": "#00c3b2",
    "JUNTS": "#00c3b2",
    "ERC": "#ffb232",
    "ERC-CATSÍ": "#ffb232",
    "ERC-SOBIRANISTES": "#ffb232",
    "EAJ-PNV": "#008000",
    "PNV": "#008000",
    "EH BILDU": "#b5cf18",
    "EH Bildu": "#b5cf18",
    "AMAIUR": "#b5cf18",
    "HB": "#84cc16",
    "HERRI BATASUNA": "#84cc16",
    "EA": "#65a30d",
    "EE": "#10b981",
    "BNG": "#4a90e2",
    "BNG-NÓS": "#4a90e2",
    "CG": "#0ea5e9",
    "PA": "#15803d",
    "PSA": "#15803d",
    "PSA-PA": "#15803d",
    "CC": "#eab308",
    "CCa": "#eab308",
    "CC-NC": "#eab308",
    "CCa-PNC": "#eab308",
    "CC-PNC": "#eab308",
    "AIC": "#eab308",
    "NCa": "#84cc16",
    "PAR": "#d97706",
    "CHA": "#ca8a04",
    "TERUEL EXISTE": "#14b8a6",
    "¡TERUEL EXISTE!": "#14b8a6",
    "UV": "#fb923c",
    "COMPROMÍS": "#fb923c",
    "MÉS COMPROMÍS": "#fb923c",
    "UPyD": "#ec4899",
    "UPYD": "#ec4899",
    "MÁS PAÍS": "#0d9488",
    "MÁS PAÍS-EQUO": "#0d9488",
    "CUP-PR": "#fde047",
    "CUP": "#fde047",
    "UPN": "#0284c7",
    "NA+": "#0284c7",
    "FAC": "#0369a1",
    "FORO": "#0369a1",
    "PRC": "#22c55e",
    "PSP-US": "#dc2626",
    "PSP": "#dc2626",
    "UN": "#475569",
    "FN": "#475569",
    "PACMA": "#84cc16",
    "EC-FED": "#1e40af",
    "UDC-IDCC": "#1e40af",
    "PDPC": "#1e40af",
    "P.D.C.": "#1e40af",
    "E.C.": "#b91c1c",
    "CAIC": "#d97706",
}


def resolve_party_color(siglas: str, nombre: str, known_29n_colors: dict[str, str]) -> str:
    s = (siglas or "").strip()
    su = s.upper()
    su_nodot = su.replace(".", "").strip()
    nu = (nombre or "").upper()

    if s in EXACT_COLORS:
        return EXACT_COLORS[s]
    if su in EXACT_COLORS:
        return EXACT_COLORS[su]
    if su_nodot in EXACT_COLORS:
        return EXACT_COLORS[su_nodot]
    if su in known_29n_colors:
        return known_29n_colors[su]
    if su_nodot in known_29n_colors:
        return known_29n_colors[su_nodot]

    # Coincidencias por prefijo / palabras clave
    if "PSOE" in su or "PARTIDO SOCIALISTA" in nu or su.startswith("PSC") or su.startswith("PSE-") or su.startswith("PSDEG"):
        return "#e30613"
    if su.startswith("PP-") or su.endswith("-PP") or "PARTIDO POPULAR" in nu or "ALIANZA POPULAR" in nu or su.startswith("AP-"):
        return "#0055a5"
    if "UNIÓN DE CENTRO DEMOCRÁTICO" in nu or "UNION DE CENTRO DEMOCRATICO" in nu or su == "UCD":
        return "#16a34a"
    if "SUMAR" in su or "SUMAR" in nu:
        return "#e51c55"
    if "PODEMOS" in su or "PODEMOS" in nu or "EN COMÚ" in su or "EN COMU" in su or "EN MAREA" in su:
        return "#6d28d9"
    if "IZQUIERDA UNIDA" in nu or "PARTIDO COMUNISTA" in nu or su.startswith("IU-") or su.startswith("IU ") or su.startswith("PCE"):
        return "#b91c1c"
    if "VOX" == su:
        return "#63be21"
    if "CIUDADANOS" in nu or su in ("CS", "C'S"):
        return "#f97316"
    if "CONVERGÈNCIA" in nu or "CONVERGENCIA" in nu or su.startswith("CIU"):
        return "#1e40af"
    if "JUNTS" in su or "JXCAT" in su:
        return "#00c3b2"
    if "ESQUERRA REPUBLICANA" in nu or su.startswith("ERC"):
        return "#ffb232"
    if "PNV" in su or "PARTIDO NACIONALISTA VASCO" in nu:
        return "#008000"
    if "BILDU" in su or "AMAIUR" in su or "HERRI BATASUNA" in nu:
        return "#b5cf18"
    if "BLOQUE NACIONALISTA GALEGO" in nu or su.startswith("BNG"):
        return "#4a90e2"
    if "COALICIÓN CANARIA" in nu or "COALICION CANARIA" in nu or su.startswith("CC"):
        return "#eab308"
    if "COMPROMÍS" in su or "COMPROMIS" in su:
        return "#fb923c"
    if "MÁS PAÍS" in su or "MAS PAIS" in su:
        return "#0d9488"
    if "UPN" in su or "NAVARRA SUMA" in nu:
        return "#0284c7"
    if "TERUEL EXISTE" in su:
        return "#14b8a6"
    if "ANDALUCISTA" in nu:
        return "#15803d"
    if "ARAGONÉS" in nu or "ARAGONES" in nu:
        return "#d97706"

    # Fallback determinista legible sobre fondo oscuro
    h = int(hashlib.md5((su or nu or "X").encode("utf-8")).hexdigest()[:6], 16)
    palette = ["#64748b", "#0ea5e9", "#8b5cf6", "#ec4899", "#14b8a6", "#f59e0b", "#6366f1", "#10b981", "#f43f5e", "#06b6d4"]
    return palette[h % len(palette)]


def dhondt_province(
    parties: list[dict[str, Any]], seats: int, valid_votes: int, threshold_pct: float = 3.0
) -> dict[str, Any]:
    """Calcula reparto D'Hondt oficial (LOREG) y devuelve defensor + aspirante del último escaño."""
    min_votes = valid_votes * (threshold_pct / 100.0)
    eligible = [p for p in parties if p["votos"] >= min_votes and p["votos"] > 0]
    if not eligible:
        # Salvaguarda extrema si nadie superara el umbral
        eligible = [p for p in parties if p["votos"] > 0]

    quotients = []
    for p in eligible:
        for d in range(1, seats + 1):
            quotients.append((p["votos"] / d, p["votos"], d, p["cod_partido"]))

    quotients.sort(key=lambda x: (x[0], x[1]), reverse=True)
    winners = quotients[:seats]

    seat_counts: dict[str, int] = {p["cod_partido"]: 0 for p in parties}
    for _, _, _, cod in winners:
        seat_counts[cod] += 1

    last_q, last_v, last_d, last_cod = winners[-1]

    best_challenger = None
    for p in parties:
        cod = p["cod_partido"]
        if cod == last_cod:
            continue
        cur_seats = seat_counts[cod]
        next_d = cur_seats + 1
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


def parse_infoelectoral_zip(
    zpath: Path,
    known_29n_colors: dict[str, str],
    cera_ref_23j: dict[str, int],
) -> dict[str, Any]:
    """Parsea un ZIP oficial 02YYYYMM_MUNI.zip de Infoelectoral."""
    stem = zpath.stem  # e.g. 02202307_MUNI
    yyyy = stem[2:6]
    mm = stem[6:8]
    conv = f"{yyyy}-{mm}"
    meta_c = CONVOCATORIAS_META[conv]

    with zipfile.ZipFile(zpath) as z:
        names = z.namelist()
        f03 = next(n for n in names if n.startswith("03") and n.endswith(".DAT"))
        f05 = next(n for n in names if n.startswith("05") and n.endswith(".DAT"))
        f06 = next(n for n in names if n.startswith("06") and n.endswith(".DAT"))
        f07 = next(n for n in names if n.startswith("07") and n.endswith(".DAT"))
        f08 = next(n for n in names if n.startswith("08") and n.endswith(".DAT"))

        lines03 = z.read(f03).decode("latin-1").splitlines()
        lines05 = z.read(f05).decode("latin-1").splitlines()
        lines06 = z.read(f06).decode("latin-1").splitlines()
        lines07 = z.read(f07).decode("latin-1").splitlines()
        lines08 = z.read(f08).decode("latin-1").splitlines()

    # 1. Candidaturas (03)
    raw_cand: dict[str, dict[str, str]] = {}
    for l in lines03:
        if len(l) < 232:
            continue
        cod = l[8:14]
        siglas = l[14:64].strip()
        nombre = l[64:214].strip()
        agrup_nac = l[226:232]
        raw_cand[cod] = {
            "cod_partido": cod,
            "siglas": siglas or cod,
            "nombre": nombre or siglas or cod,
            "cod_agrupacion": agrup_nac if agrup_nac != "000000" else cod,
        }

    partidos_rows = []
    partido_lookup: dict[str, dict[str, str]] = {}
    for cod, info in raw_cand.items():
        agrup = info["cod_agrupacion"]
        ag_info = raw_cand.get(agrup, info)
        sig_ag = ag_info["siglas"]
        color = resolve_party_color(sig_ag, ag_info["nombre"], known_29n_colors)
        rec = {
            "convocatoria": conv,
            "cod_partido": cod,
            "nombre": info["nombre"],
            "siglas": info["siglas"],
            "cod_agrupacion": agrup,
            "siglas_agrupacion": sig_ag,
            "color": color,
        }
        partidos_rows.append(rec)
        partido_lookup[cod] = rec

    # 2. Ámbitos superiores (07): España (99,99), CCAA (XX,99), Provincias (XX,PP)
    ccaa_names: dict[str, str] = {}
    espana_row = None
    ccaa_rows = []
    prov_rows = []
    prov_validos: dict[str, int] = {}
    ccaa_validos: dict[str, int] = {}

    # Primera pasada para nombres de CCAA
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
        nom = l[14:64].strip()
        mesas = int(l[72:77])
        censo_ine = int(l[77:85])
        censo_escr = int(l[85:93])
        blancos = int(l[125:133])
        nulos = int(l[133:141])
        v_cand = int(l[141:149])
        cargos = int(l[149:155])

        v_validos = v_cand + blancos
        v_totales = v_validos + nulos
        censo_base = censo_escr if censo_escr > 0 else censo_ine
        abstencion = max(0, censo_base - v_totales)
        part_pct = round((v_totales / censo_base) * 100, 2) if censo_base > 0 else 0.0

        if ccaa == "99" and prov == "99":
            espana_row = {
                "convocatoria": conv,
                "censo_ine": censo_ine,
                "censo_noche": censo_base,
                "censo_escrutado": censo_base,
                "censo_pendiente": 0,
                "mesas_total": mesas,
                "mesas_escrutadas": mesas,
                "porc_escrutado": 100.0,
                "votos_totales": v_totales,
                "votos_validos": v_validos,
                "votos_partidos": v_cand,
                "votos_blancos": blancos,
                "votos_nulos": nulos,
                "abstencion": abstencion,
                "participacion": part_pct,
                "abstencion_porc": round(100.0 - part_pct, 2),
                "cargos_congreso": cargos,
            }
        elif prov == "99":
            ccaa_validos[ccaa] = v_validos
            ccaa_rows.append(
                {
                    "convocatoria": conv,
                    "cod_ccaa": ccaa,
                    "nombre": nom,
                    "cargos": cargos,
                    "censo_ine": censo_ine,
                    "censo_noche": censo_base,
                    "censo_escrutado": censo_base,
                    "censo_pendiente": 0,
                    "mesas_total": mesas,
                    "mesas_escrutadas": mesas,
                    "porc_escrutado": 100.0,
                    "votos_totales": v_totales,
                    "votos_validos": v_validos,
                    "votos_partidos": v_cand,
                    "votos_blancos": blancos,
                    "votos_nulos": nulos,
                    "abstencion": abstencion,
                    "participacion": part_pct,
                }
            )
        else:
            prov_validos[prov] = v_validos
            prov_rows.append(
                {
                    "convocatoria": conv,
                    "cod_prov": prov,
                    "nombre": nom,
                    "cod_ccaa": ccaa,
                    "nombre_ccaa": ccaa_names.get(ccaa, ""),
                    "cargos": cargos,
                    "censo_ine": censo_ine,
                    "censo_noche": censo_base,
                    "censo_escrutado": censo_base,
                    "censo_pendiente": 0,
                    "mesas_total": mesas,
                    "mesas_escrutadas": mesas,
                    "porc_escrutado": 100.0,
                    "votos_totales": v_totales,
                    "votos_validos": v_validos,
                    "votos_partidos": v_cand,
                    "votos_blancos": blancos,
                    "votos_nulos": nulos,
                    "abstencion": abstencion,
                    "participacion": part_pct,
                    "cera_neto_ref": cera_ref_23j.get(prov),
                }
            )

    # 3. Votos ámbitos superiores (08)
    es_votos_rows = []
    ccaa_votos_rows = []
    prov_votos_rows = []
    es_val_tot = espana_row["votos_validos"] if espana_row else 1

    for l in lines08:
        if len(l) < 33:
            continue
        ccaa = l[9:11]
        prov = l[11:13]
        cod = l[14:20]
        votos = int(l[20:28].strip() or 0)
        escanos = int(l[28:33].strip() or 0)
        if votos == 0 and escanos == 0:
            continue
        pm = partido_lookup.get(cod, {"siglas": cod, "siglas_agrupacion": cod, "cod_agrupacion": cod, "nombre": cod, "color": "#64748b"})

        if ccaa == "99" and prov == "99":
            es_votos_rows.append(
                {
                    "convocatoria": conv,
                    "cod_partido": cod,
                    "siglas": pm["siglas"],
                    "cod_agrupacion": pm["cod_agrupacion"],
                    "siglas_agrupacion": pm["siglas_agrupacion"],
                    "nombre": pm["nombre"],
                    "color": pm["color"],
                    "votos": votos,
                    "porcentaje": round((votos / es_val_tot) * 100, 2) if es_val_tot > 0 else 0.0,
                    "escanos": escanos,
                }
            )
        elif prov == "99":
            cv = ccaa_validos.get(ccaa, 1)
            ccaa_votos_rows.append(
                {
                    "convocatoria": conv,
                    "cod_ccaa": ccaa,
                    "cod_partido": cod,
                    "siglas": pm["siglas"],
                    "cod_agrupacion": pm["cod_agrupacion"],
                    "siglas_agrupacion": pm["siglas_agrupacion"],
                    "color": pm["color"],
                    "votos": votos,
                    "porcentaje": round((votos / cv) * 100, 2) if cv > 0 else 0.0,
                    "escanos": escanos,
                }
            )
        else:
            pv = prov_validos.get(prov, 1)
            prov_votos_rows.append(
                {
                    "convocatoria": conv,
                    "cod_prov": prov,
                    "cod_ccaa": ccaa,
                    "cod_partido": cod,
                    "siglas": pm["siglas"],
                    "cod_agrupacion": pm["cod_agrupacion"],
                    "siglas_agrupacion": pm["siglas_agrupacion"],
                    "color": pm["color"],
                    "votos": votos,
                    "porcentaje": round((votos / pv) * 100, 2) if pv > 0 else 0.0,
                    "escanos": escanos,
                }
            )

    # 4. Validación D'Hondt + Radar Último Escaño para las 52 provincias
    prov_v_by_prov: dict[str, list[dict[str, Any]]] = {}
    for r in prov_votos_rows:
        prov_v_by_prov.setdefault(r["cod_prov"], []).append(r)

    radar_rows = []
    seat_mismatches = 0
    for prow in prov_rows:
        cp = prow["cod_prov"]
        pv_list = sorted(prov_v_by_prov.get(cp, []), key=lambda x: x["votos"], reverse=True)
        res = dhondt_province(pv_list, int(prow["cargos"]), int(prow["votos_validos"]), threshold_pct=3.0)
        for p in pv_list:
            if res["seat_counts"].get(p["cod_partido"], 0) != int(p["escanos"]):
                seat_mismatches += 1
        defensor = res["defensor"]
        aspirante = res["aspirante"]
        vf = aspirante["votos_faltantes"] if aspirante else None
        pct_val = round((vf / prow["votos_validos"]) * 100, 3) if (vf and prow["votos_validos"] > 0) else None
        cera_ref = prow.get("cera_neto_ref")
        ratio_cera = round(vf / cera_ref, 3) if (vf and cera_ref and cera_ref > 0) else None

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
            riesgo = "MODERADO" if (pct_val and pct_val < 0.6) else "BAJO"

        radar_rows.append(
            {
                "convocatoria": conv,
                "cod_prov": cp,
                "nombre": prow["nombre"],
                "cod_ccaa": prow["cod_ccaa"],
                "nombre_ccaa": prow["nombre_ccaa"],
                "cargos": int(prow["cargos"]),
                "votos_validos": int(prow["votos_validos"]),
                "porc_escrutado": 100.0,
                "cera_neto_23j": cera_ref,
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
                "mir_votos_faltantes": vf,
                "pct_validos_faltante": pct_val,
                "ratio_sobre_cera_23j": ratio_cera,
                "riesgo_cera": riesgo,
            }
        )

    # 5. Votos municipales (06) — solo distrito == '99' (municipio completo)
    mun_votes_map: dict[str, list[tuple[str, int]]] = {}
    for l in lines06:
        if len(l) < 30 or l[14:16] != "99":
            continue
        votos = int(l[22:30])
        if votos <= 0:
            continue
        cm = l[9:14]
        cod = l[16:22]
        mun_votes_map.setdefault(cm, []).append((cod, votos))

    # 6. Municipios (05) — solo distrito == '99'
    mun_rows = []
    mun_votos_rows = []
    for l in lines05:
        if len(l) < 213 or l[16:18] != "99":
            continue
        ccaa = l[9:11]
        prov = l[11:13]
        cm = l[11:16]
        nom = l[18:118].strip()
        censo_ine = int(l[141:149])
        censo_escr = int(l[149:157])
        blancos = int(l[189:197])
        nulos = int(l[197:205])
        v_cand = int(l[205:213])

        v_validos = v_cand + blancos
        v_totales = v_validos + nulos
        censo_base = censo_escr if censo_escr > 0 else censo_ine
        abstencion = max(0, censo_base - v_totales)
        part_pct = round((v_totales / censo_base) * 100, 2) if censo_base > 0 else 0.0

        vlist = mun_votes_map.get(cm, [])
        vlist.sort(key=lambda x: x[1], reverse=True)

        if vlist:
            g_cod, g_votos = vlist[0]
            g_pm = partido_lookup.get(g_cod, {"siglas": g_cod, "siglas_agrupacion": g_cod, "color": "#64748b"})
            g_siglas = g_pm["siglas_agrupacion"] or g_pm["siglas"]
            g_color = g_pm["color"]
            g_porc = round((g_votos / v_validos) * 100, 2) if v_validos > 0 else 0.0
        else:
            g_cod, g_votos, g_siglas, g_color, g_porc = None, 0, None, "#64748b", 0.0

        mun_rows.append(
            {
                "convocatoria": conv,
                "cod_mun": cm,
                "nombre": nom,
                "cod_prov": prov,
                "cod_ccaa": ccaa,
                "censo_ine": censo_ine,
                "censo_noche": censo_base,
                "censo_escrutado": censo_base,
                "censo_pendiente": 0,
                "votos_totales": v_totales,
                "votos_validos": v_validos,
                "votos_partidos": v_cand,
                "votos_blancos": blancos,
                "votos_nulos": nulos,
                "abstencion": abstencion,
                "participacion": part_pct,
                "porc_escrutado": 100.0,
                "ganador_cod": g_cod,
                "ganador_siglas": g_siglas,
                "ganador_color": g_color,
                "ganador_votos": g_votos,
                "ganador_porc": g_porc,
            }
        )

        # Guardar top 10 fuerzas por municipio (suficiente para análisis + compacto)
        for rank, (mc, mv) in enumerate(vlist[:10], start=1):
            mpm = partido_lookup.get(mc, {"siglas": mc, "siglas_agrupacion": mc, "color": "#64748b"})
            mun_votos_rows.append(
                {
                    "convocatoria": conv,
                    "cod_mun": cm,
                    "cod_prov": prov,
                    "cod_ccaa": ccaa,
                    "rank": rank,
                    "cod_partido": mc,
                    "siglas": mpm["siglas"],
                    "siglas_agrupacion": mpm["siglas_agrupacion"],
                    "color": mpm["color"],
                    "votos": mv,
                    "porcentaje": round((mv / v_validos) * 100, 2) if v_validos > 0 else 0.0,
                }
            )

    # Ganador nacional para catálogo
    es_v_sorted = sorted(es_votos_rows, key=lambda x: (x["escanos"], x["votos"]), reverse=True)
    top_es = es_v_sorted[0] if es_v_sorted else {"siglas_agrupacion": "—", "color": "#64748b"}

    conv_row = {
        "convocatoria": conv,
        "fecha": meta_c["fecha"],
        "label": meta_c["label"],
        "titulo": meta_c["titulo"],
        "provisional": False,
        "fuente": f"Infoelectoral MIR ({zpath.name})",
        "porc_escrutado": 100.0,
        "censo_ine": espana_row["censo_ine"],
        "censo_escrutado": espana_row["censo_escrutado"],
        "votos_totales": espana_row["votos_totales"],
        "participacion": espana_row["participacion"],
        "total_escanos": sum(r["escanos"] for r in prov_votos_rows),
        "dhondt_mismatches": seat_mismatches,
        "municipios_count": len(mun_rows),
        "ganador_siglas": top_es["siglas_agrupacion"],
        "ganador_color": top_es["color"],
    }

    return {
        "conv_row": conv_row,
        "partidos": partidos_rows,
        "espana": espana_row,
        "espana_votos": es_votos_rows,
        "ccaa": ccaa_rows,
        "ccaa_votos": ccaa_votos_rows,
        "prov": prov_rows,
        "prov_votos": prov_votos_rows,
        "mun": mun_rows,
        "mun_votos": mun_votos_rows,
        "radar": radar_rows,
    }


def load_29n_2026() -> tuple[dict[str, Any], dict[str, str], dict[str, int]]:
    """Carga la convocatoria 2026-11 desde elecciones_29N.duckdb + raw mir_29N."""
    conv = "2026-11"
    meta_c = CONVOCATORIAS_META[conv]
    meta_raw = json.loads((RAW_29N_DIR / "metadata.json").read_text(encoding="utf-8"))
    es_cong_raw = json.loads((RAW_29N_DIR / "espana_congreso.json").read_text(encoding="utf-8"))
    val_rep = json.loads((PROC_DIR / "validation_report.json").read_text(encoding="utf-8"))

    con = duckdb.connect(str(DB_29N_PATH), read_only=True)
    df_part = con.execute("SELECT * FROM partidos").df()
    df_ccaa = con.execute("SELECT * FROM congreso_ccaa").df()
    df_ccaa_v = con.execute("SELECT * FROM congreso_ccaa_votos").df()
    df_prov = con.execute("SELECT * FROM congreso_prov").df()
    df_prov_v = con.execute("SELECT * FROM congreso_prov_votos").df()
    df_mun = con.execute("SELECT * FROM congreso_mun").df()
    df_mun_v = con.execute("SELECT * FROM congreso_mun_votos").df()
    df_radar = con.execute("SELECT * FROM cera_radar_prov").df()
    con.close()

    # Mapa de colores 29-N para reutilizar en histórico
    known_colors: dict[str, str] = {}
    for _, r in df_part.iterrows():
        if pd.notna(r["color"]):
            if pd.notna(r["siglas"]):
                known_colors[str(r["siglas"]).strip().upper()] = str(r["color"])
            if pd.notna(r["siglas_agrupacion"]):
                known_colors[str(r["siglas_agrupacion"]).strip().upper()] = str(r["color"])

    cera_ref_23j: dict[str, int] = {}
    for _, r in df_prov.iterrows():
        if pd.notna(r.get("cera_neto_23j")) and r["cera_neto_23j"] > 0:
            cera_ref_23j[str(r["cod_prov"])] = int(r["cera_neto_23j"])

    partido_lookup = df_part.set_index("cod_partido").to_dict("index")

    # España 2026-11
    esc_es = es_cong_raw["scope"]["escrutinio"]
    espana_row = {
        "convocatoria": conv,
        "censo_ine": int(es_cong_raw["scope"]["censoINE"]),
        "censo_noche": int(es_cong_raw["scope"]["censoNoche"]),
        "censo_escrutado": int(esc_es["censoNocheEscrutado"]["pro"]),
        "censo_pendiente": max(0, int(es_cong_raw["scope"]["censoNoche"] - esc_es["censoNocheEscrutado"]["pro"])),
        "mesas_total": int(es_cong_raw["scope"]["numMesas"]),
        "mesas_escrutadas": int(esc_es["mesasEscrutadas"]["pro"]),
        "porc_escrutado": float(esc_es["porcMesasEscrutadas"]["pro"]),
        "votos_totales": int(esc_es["votosTotales"]["pro"]),
        "votos_validos": int(esc_es["votosValidos"]["pro"]),
        "votos_partidos": int(esc_es["votosPartidos"]["pro"]),
        "votos_blancos": int(esc_es["votosBlancos"]["pro"]),
        "votos_nulos": int(esc_es["votosNulos"]["pro"]),
        "abstencion": int(esc_es["abstencion"]["pro"]),
        "participacion": float(esc_es["participacion"]["pro"]),
        "abstencion_porc": float(esc_es["porcAbstencion"]["pro"]),
        "cargos_congreso": 350,
    }

    es_votos_rows = []
    for p in esc_es.get("partidos", []):
        cod = str(p["codigo"])
        if cod == "00":
            continue
        pm = partido_lookup.get(cod, {})
        es_votos_rows.append(
            {
                "convocatoria": conv,
                "cod_partido": cod,
                "siglas": pm.get("siglas") or cod,
                "cod_agrupacion": pm.get("cod_agrupacion") or cod,
                "siglas_agrupacion": pm.get("siglas_agrupacion") or pm.get("siglas") or cod,
                "nombre": pm.get("nombre") or cod,
                "color": pm.get("color") or "#64748b",
                "votos": int(p["votos"]["pro"]),
                "porcentaje": float(p["porcentaje"]["pro"]),
                "escanos": int(p["cargos"]["pro"]),
            }
        )

    # Normalizar columnas de 29-N al esquema unificado
    df_part.insert(0, "convocatoria", conv)

    ccaa_rows = []
    for _, r in df_ccaa.iterrows():
        c_escr = int((r["votos_totales"] or 0) + (r["abstencion"] or 0))
        c_noche = int(r["censo_noche"] or c_escr)
        ccaa_rows.append(
            {
                "convocatoria": conv,
                "cod_ccaa": str(r["cod_ccaa"]),
                "nombre": r["nombre"],
                "cargos": int(r["cargos"]),
                "censo_ine": int(r["censo_ine"]),
                "censo_noche": c_noche,
                "censo_escrutado": c_escr,
                "censo_pendiente": max(0, c_noche - c_escr),
                "mesas_total": int(r["mesas_total"]),
                "mesas_escrutadas": int(r["mesas_escrutadas"]),
                "porc_escrutado": float(r["porc_escrutado"]),
                "votos_totales": int(r["votos_totales"]),
                "votos_validos": int(r["votos_validos"]),
                "votos_partidos": int(r["votos_validos"] - r["votos_blancos"]),
                "votos_blancos": int(r["votos_blancos"]),
                "votos_nulos": int(r["votos_nulos"]),
                "abstencion": int(r["abstencion"]),
                "participacion": float(r["participacion"]),
            }
        )

    ccaa_v_rows = df_ccaa_v[df_ccaa_v["cod_partido"] != "00"][
        ["cod_ccaa", "cod_partido", "siglas", "cod_agrupacion", "siglas_agrupacion", "color", "votos", "porcentaje", "escanos"]
    ].copy()
    ccaa_v_rows.insert(0, "convocatoria", conv)

    prov_rows = []
    for _, r in df_prov.iterrows():
        c_escr = int((r["votos_totales"] or 0) + (r["abstencion"] or 0))
        c_noche = int(r["censo_noche"] or c_escr)
        prov_rows.append(
            {
                "convocatoria": conv,
                "cod_prov": str(r["cod_prov"]),
                "nombre": r["nombre"],
                "cod_ccaa": str(r["cod_ccaa"]),
                "nombre_ccaa": r["nombre_ccaa"],
                "cargos": int(r["cargos"]),
                "censo_ine": int(r["censo_ine"]),
                "censo_noche": c_noche,
                "censo_escrutado": c_escr,
                "censo_pendiente": max(0, c_noche - c_escr),
                "mesas_total": int(r["mesas_total"]),
                "mesas_escrutadas": int(r["mesas_escrutadas"]),
                "porc_escrutado": float(r["porc_escrutado"]),
                "votos_totales": int(r["votos_totales"]),
                "votos_validos": int(r["votos_validos"]),
                "votos_partidos": int(r["votos_validos"] - r["votos_blancos"]),
                "votos_blancos": int(r["votos_blancos"]),
                "votos_nulos": int(r["votos_nulos"]),
                "abstencion": int(r["abstencion"]),
                "participacion": float(r["participacion"]),
                "cera_neto_ref": int(r["cera_neto_23j"]) if pd.notna(r.get("cera_neto_23j")) else None,
            }
        )

    prov_v_rows = df_prov_v[df_prov_v["cod_partido"] != "00"][
        ["cod_prov", "cod_ccaa", "cod_partido", "siglas", "cod_agrupacion", "siglas_agrupacion", "color", "votos", "porcentaje", "escanos"]
    ].copy()
    prov_v_rows.insert(0, "convocatoria", conv)

    mun_rows = []
    for _, r in df_mun.iterrows():
        c_noche = int(r["censo_noche"]) if pd.notna(r.get("censo_noche")) else 0
        c_escr = int(r["censo_escrutado"]) if pd.notna(r.get("censo_escrutado")) else c_noche
        mun_rows.append(
            {
                "convocatoria": conv,
                "cod_mun": str(r["cod_mun"]).zfill(5),
                "nombre": r["nombre"],
                "cod_prov": str(r["cod_prov"]),
                "cod_ccaa": str(r["cod_ccaa"]),
                "censo_ine": int(r["censo_ine"]) if pd.notna(r.get("censo_ine")) else c_noche,
                "censo_noche": c_noche,
                "censo_escrutado": c_escr,
                "censo_pendiente": max(0, c_noche - c_escr),
                "votos_totales": int(r["votos_totales"]) if pd.notna(r.get("votos_totales")) else 0,
                "votos_validos": int(r["votos_validos"]) if pd.notna(r.get("votos_validos")) else 0,
                "votos_partidos": int(r["votos_partidos"]) if pd.notna(r.get("votos_partidos")) else int(r["votos_partidos_sum"]),
                "votos_blancos": int(r["votos_blancos"]) if pd.notna(r.get("votos_blancos")) else 0,
                "votos_nulos": int(r["votos_nulos"]) if pd.notna(r.get("votos_nulos")) else 0,
                "abstencion": int(r["abstencion"]) if pd.notna(r.get("abstencion")) else 0,
                "participacion": float(r["participacion"]) if pd.notna(r.get("participacion")) else 0.0,
                "porc_escrutado": float(r["porc_escrutado"]) if pd.notna(r.get("porc_escrutado")) else 100.0,
                "ganador_cod": str(r["ganador_cod"]) if pd.notna(r.get("ganador_cod")) else None,
                "ganador_siglas": r["ganador_siglas"],
                "ganador_color": r["ganador_color"],
                "ganador_votos": int(r["ganador_votos"]),
                "ganador_porc": float(r["ganador_porc"]),
            }
        )

    mun_v_rows = df_mun_v[df_mun_v["cod_partido"] != "00"][
        ["cod_mun", "cod_prov", "cod_ccaa", "rank", "cod_partido", "siglas", "siglas_agrupacion", "color", "votos", "porcentaje"]
    ].copy()
    mun_v_rows.insert(0, "convocatoria", conv)

    df_radar.insert(0, "convocatoria", conv)

    es_v_sorted = sorted(es_votos_rows, key=lambda x: (x["escanos"], x["votos"]), reverse=True)
    top_es = es_v_sorted[0] if es_v_sorted else {"siglas_agrupacion": "—", "color": "#64748b"}

    conv_row = {
        "convocatoria": conv,
        "fecha": meta_c["fecha"],
        "label": meta_c["label"],
        "titulo": meta_c["titulo"],
        "provisional": True,
        "fuente": f"MIR backend-difu (envío #{meta_raw.get('envio_congreso')})",
        "porc_escrutado": float(espana_row["porc_escrutado"]),
        "censo_ine": espana_row["censo_ine"],
        "censo_escrutado": espana_row["censo_escrutado"],
        "votos_totales": espana_row["votos_totales"],
        "participacion": espana_row["participacion"],
        "total_escanos": int(val_rep.get("total_seats", 350)),
        "dhondt_mismatches": int(val_rep.get("dhondt_seat_mismatches", 0)),
        "municipios_count": len(mun_rows),
        "ganador_siglas": top_es["siglas_agrupacion"],
        "ganador_color": top_es["color"],
    }

    pack = {
        "conv_row": conv_row,
        "partidos": df_part.to_dict("records"),
        "espana": espana_row,
        "espana_votos": es_votos_rows,
        "ccaa": ccaa_rows,
        "ccaa_votos": ccaa_v_rows.to_dict("records"),
        "prov": prov_rows,
        "prov_votos": prov_v_rows.to_dict("records"),
        "mun": mun_rows,
        "mun_votos": mun_v_rows.to_dict("records"),
        "radar": df_radar.to_dict("records"),
    }
    return pack, known_colors, cera_ref_23j


def main() -> None:
    t0 = time.time()
    print("[1/3] Cargando convocatoria 2026-11 (provisional MIR)...")
    pack_26, known_colors, cera_ref_23j = load_29n_2026()

    all_packs = [pack_26]

    zips = sorted(INFO_DIR.glob("02*_MUNI.zip"), reverse=True)
    print(f"[2/3] Parseando {len(zips)} ZIPs oficiales de Infoelectoral (2023 -> 1977)...")
    for zp in zips:
        p = parse_infoelectoral_zip(zp, known_colors, cera_ref_23j)
        all_packs.append(p)
        cr = p["conv_row"]
        print(
            f"  OK {cr['convocatoria']} ({cr['label']:>9}) | "
            f"Censo: {cr['censo_escrutado']:>10,} | Part: {cr['participacion']:5.2f}% | "
            f"Esc: {cr['total_escanos']} | D'Hondt diff: {cr['dhondt_mismatches']} | "
            f"Mun: {cr['municipios_count']:,} | Ganador: {cr['ganador_siglas']}"
        )

    print(f"[3/3] Consolidando {len(all_packs)} convocatorias en {DB_HIST_PATH.name}...")
    df_conv = pd.DataFrame([p["conv_row"] for p in all_packs])
    df_part = pd.DataFrame([r for p in all_packs for r in p["partidos"]])
    df_es = pd.DataFrame([p["espana"] for p in all_packs])
    df_es_v = pd.DataFrame([r for p in all_packs for r in p["espana_votos"]])
    df_ccaa = pd.DataFrame([r for p in all_packs for r in p["ccaa"]])
    df_ccaa_v = pd.DataFrame([r for p in all_packs for r in p["ccaa_votos"]])
    df_prov = pd.DataFrame([r for p in all_packs for r in p["prov"]])
    df_prov_v = pd.DataFrame([r for p in all_packs for r in p["prov_votos"]])
    df_mun = pd.DataFrame([r for p in all_packs for r in p["mun"]])
    df_mun_v = pd.DataFrame([r for p in all_packs for r in p["mun_votos"]])
    df_radar = pd.DataFrame([r for p in all_packs for r in p["radar"]])

    con = duckdb.connect(str(DB_HIST_PATH))
    tables = {
        "convocatorias": df_conv,
        "partidos": df_part,
        "congreso_espana": df_es,
        "congreso_espana_votos": df_es_v,
        "congreso_ccaa": df_ccaa,
        "congreso_ccaa_votos": df_ccaa_v,
        "congreso_prov": df_prov,
        "congreso_prov_votos": df_prov_v,
        "congreso_mun": df_mun,
        "congreso_mun_votos": df_mun_v,
        "cera_radar_prov": df_radar,
    }
    for name, df in tables.items():
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM df")
    con.close()

    total_mismatches = int(df_conv["dhondt_mismatches"].sum())
    print(
        f"\nCompletado en {time.time() - t0:.1f}s | "
        f"{len(df_conv)} convocatorias | "
        f"{len(df_mun):,} filas municipales | "
        f"{len(df_mun_v):,} filas voto municipal | "
        f"Discrepancias D'Hondt totales (17x52=884 prov): {total_mismatches}"
    )


if __name__ == "__main__":
    main()
