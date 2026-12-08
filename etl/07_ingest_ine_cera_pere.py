"""
ETL 07 — Descarga y Estructuración Oficial de Datos CERA y PERE del INE (2002–2026)

Fuentes oficiales (www.ine.es):
  1. Oficina del Censo Electoral (OCE) — Censo cerrado mensual:
     - cerapropais_06.xls .. cerapropais_26.xlsx (2006–2026): CERA por provincia × país de residencia
     - paisconsu_02.xls   .. paisconsu_26.xlsx   (2002–2026): CERA por país × oficina consular
     - ceramun_02.xls     .. ceramun_26.xlsx     (2002–2026): CERA por municipio de inscripción
  2. PERE (Padrón de Españoles Residentes en el Extranjero, 2009–2026, CSV jaxiT3):
     - 71117.csv: País de residencia (≥1000) × Provincia × Sexo × Edad (grandes grupos)
     - 71121.csv: País de residencia (≥1000) × Provincia × Sexo × Lugar de nacimiento
     - 71116.csv: País de residencia (todos) × Sexo × Edad quinquenal

Genera:
  - data/resultados/raw/ine_cera/                (caché de ficheros originales INE)
  - data/resultados/processed/ine_cera_pere.duckdb
  - data/resultados/processed/parquet_ine/*.parquet
"""

from __future__ import annotations

import re
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

ROOT_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT_DIR / "data" / "resultados" / "raw" / "ine_cera"
PROC_DIR = ROOT_DIR / "data" / "resultados" / "processed"
PARQUET_DIR = PROC_DIR / "parquet_ine"
DB_PATH = PROC_DIR / "ine_cera_pere.duckdb"

MESES_ES = {
    "ene": 1, "feb": 2, "mar": 3, "abr": 4, "may": 5, "jun": 6,
    "jul": 7, "ago": 8, "sep": 9, "set": 9, "oct": 10, "nov": 11, "dic": 12,
    "enero": 1, "febrero": 2, "marzo": 3, "abril": 4, "mayo": 5, "junio": 6,
    "julio": 7, "agosto": 8, "septiembre": 9, "octubre": 10, "noviembre": 11, "diciembre": 12,
}


def download_file(url: str, dest: Path) -> tuple[str, bool, int]:
    if dest.exists() and dest.stat().st_size > 1000:
        return dest.name, True, dest.stat().st_size
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".tmp")
    cmd = ["curl.exe", "-sL", "--fail", "--retry", "2", url, "-o", str(tmp)]
    r = subprocess.run(cmd, capture_output=True)
    if r.returncode == 0 and tmp.exists() and tmp.stat().st_size > 1000:
        tmp.replace(dest)
        return dest.name, True, dest.stat().st_size
    if tmp.exists():
        tmp.unlink()
    return dest.name, False, 0


def parse_ine_date_header(text: str) -> tuple[int, int] | None:
    """Extrae (anio, mes) de cabeceras como 'Censo cerrado a 1-nov-2026', 'a 1-12-2006', '01/05/2014'."""
    if not text:
        return None
    s = str(text).lower().strip()
    # Patrón dd-mmm-yyyy o d-mmm-yyyy (ej. 1-nov-2026)
    m = re.search(r"(\d{1,2})[-/\s]([a-záéíóú]{3,10})[-/\s](\d{4})", s)
    if m:
        mes_str = m.group(2)
        yr = int(m.group(3))
        mes = MESES_ES.get(mes_str) or MESES_ES.get(mes_str[:3])
        if mes:
            return yr, mes
    # Patrón dd-mm-yyyy o d/m/yyyy
    m2 = re.search(r"(\d{1,2})[-/](\d{1,2})[-/](\d{4})", s)
    if m2:
        mes = int(m2.group(2))
        yr = int(m2.group(3))
        if 1 <= mes <= 12:
            return yr, mes
    # Patrón yyyy-mm-dd
    m3 = re.search(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", s)
    if m3:
        yr = int(m3.group(1))
        mes = int(m3.group(2))
        if 1 <= mes <= 12:
            return yr, mes
    return None


def find_date_columns(df: pd.DataFrame, max_header_rows: int = 10) -> tuple[int, dict[int, tuple[int, int]]]:
    """Detecta la fila donde terminan las cabeceras y mapea {col_idx: (anio, mes)}."""
    date_cols: dict[int, tuple[int, int]] = {}
    last_hdr_row = 0
    nrows = min(max_header_rows, len(df))
    for col in range(df.shape[1]):
        # Probar celda individual o concatenación de filas 3..7
        found = None
        for r in range(nrows):
            val = df.iat[r, col]
            if pd.notna(val):
                dt = parse_ine_date_header(str(val))
                if dt:
                    found = dt
                    last_hdr_row = max(last_hdr_row, r)
                    break
        if not found:
            joined = " ".join(str(df.iat[r, col]) for r in range(nrows) if pd.notna(df.iat[r, col]))
            dt = parse_ine_date_header(joined)
            if dt:
                found = dt
                last_hdr_row = max(last_hdr_row, 5)
        if found:
            date_cols[col] = found
    return last_hdr_row, date_cols


def to_int_or_none(v: Any) -> int | None:
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    if isinstance(v, (int, float)):
        return int(round(v))
    s = str(v).strip().replace(".", "").replace(" ", "")
    if not s or s in ("-", "..", "nan"):
        return None
    try:
        return int(float(s.replace(",", ".")))
    except ValueError:
        return None


def parse_cerapropais(path: Path) -> list[dict[str, Any]]:
    xl = pd.ExcelFile(path)
    df = xl.parse(xl.sheet_names[0], header=None)
    hdr_row, date_cols = find_date_columns(df)
    if not date_cols:
        return []
    first_date_col = min(date_cols.keys())
    rows = []

    for r in range(hdr_row + 1, len(df)):
        c0 = df.iat[r, 0]
        if pd.isna(c0):
            continue
        s0 = str(c0).strip()
        # Solo filas cuyo primer campo sea un código de provincia (1..52)
        if not re.fullmatch(r"\d{1,2}(\.0)?", s0):
            continue
        cod_prov = str(int(float(s0))).zfill(2)

        if first_date_col == 2:
            # Formato .xls antiguo: col 1 = "102 AUSTRIA"
            c1 = str(df.iat[r, 1]).strip() if pd.notna(df.iat[r, 1]) else ""
            m = re.match(r"^(\d{3})\s+(.+)$", c1)
            if m:
                cod_pais, pais = m.group(1), m.group(2).strip()
            else:
                cod_pais, pais = "", c1
        else:
            # Formato .xlsx moderno: col 1 = cod_pais, col 2 = nombre_pais
            c1 = df.iat[r, 1]
            c2 = df.iat[r, 2]
            cod_pais = str(int(float(c1))).zfill(3) if pd.notna(c1) and re.fullmatch(r"\d+(\.0)?", str(c1).strip()) else ""
            pais = str(c2).strip() if pd.notna(c2) else ""

        if not pais:
            continue

        for col_idx, (yr, mes) in date_cols.items():
            val = to_int_or_none(df.iat[r, col_idx])
            if val is not None:
                rows.append(
                    {
                        "fecha": f"{yr:04d}-{mes:02d}-01",
                        "anio": yr,
                        "mes": mes,
                        "cod_prov": cod_prov,
                        "cod_pais": cod_pais,
                        "pais": pais.upper(),
                        "electores": val,
                    }
                )
    return rows


def parse_paisconsu(path: Path) -> list[dict[str, Any]]:
    xl = pd.ExcelFile(path)
    df = xl.parse(xl.sheet_names[0], header=None)
    hdr_row, date_cols = find_date_columns(df)
    if not date_cols:
        return []
    rows = []

    for r in range(hdr_row + 1, len(df)):
        c0 = df.iat[r, 0]
        if pd.isna(c0):
            continue
        s0 = str(c0).strip()
        if not re.fullmatch(r"\d{1,3}(\.0)?", s0):
            continue
        cod_pais = str(int(float(s0))).zfill(3)
        pais = str(df.iat[r, 1]).strip() if pd.notna(df.iat[r, 1]) else ""
        c2 = df.iat[r, 2]
        cod_cons = str(int(float(c2))).zfill(3) if pd.notna(c2) and re.fullmatch(r"\d+(\.0)?", str(c2).strip()) else ""
        cons = str(df.iat[r, 3]).strip() if pd.notna(df.iat[r, 3]) else ""
        if not pais or not cons:
            continue

        for col_idx, (yr, mes) in date_cols.items():
            val = to_int_or_none(df.iat[r, col_idx])
            if val is not None:
                rows.append(
                    {
                        "fecha": f"{yr:04d}-{mes:02d}-01",
                        "anio": yr,
                        "mes": mes,
                        "cod_pais": cod_pais,
                        "pais": pais.upper(),
                        "cod_consulado": cod_cons,
                        "consulado": cons.upper(),
                        "electores": val,
                    }
                )
    return rows


def parse_ceramun(path: Path) -> list[dict[str, Any]]:
    xl = pd.ExcelFile(path)
    df = xl.parse(xl.sheet_names[0], header=None)
    hdr_row, date_cols = find_date_columns(df)
    if not date_cols:
        return []
    first_date_col = min(date_cols.keys())
    rows = []

    for r in range(hdr_row + 1, len(df)):
        c0 = df.iat[r, 0]
        if pd.isna(c0):
            continue
        s0 = str(c0).strip()
        if not re.fullmatch(r"\d{1,2}(\.0)?", s0):
            continue
        cod_prov = str(int(float(s0))).zfill(2)

        if first_date_col == 2:
            c1 = str(df.iat[r, 1]).strip() if pd.notna(df.iat[r, 1]) else ""
            m = re.match(r"^(\d{1,3})\s+(.+)$", c1)
            if not m:
                continue
            cod_mun = cod_prov + m.group(1).zfill(3)
            mun = m.group(2).strip()
        else:
            c1 = df.iat[r, 1]
            c2 = df.iat[r, 2]
            if pd.isna(c1) or not re.fullmatch(r"\d{1,3}(\.0)?", str(c1).strip()):
                continue
            cod_mun = cod_prov + str(int(float(c1))).zfill(3)
            mun = str(c2).strip() if pd.notna(c2) else ""

        if not mun:
            continue

        # Para ceramun (8.132 municipios x 25 años x 12 meses sería muy grande), guardamos:
        # - El cierre de enero (o diciembre) de cada año Y el cierre de meses electorales
        # Mejor aún: en DuckDB/Parquet caben perfectamente los 12 meses? 8132 * 300 = 2.4M filas (~15 MB Parquet).
        # Guardemos TODOS los meses disponibles sin perder resolución!
        for col_idx, (yr, mes) in date_cols.items():
            val = to_int_or_none(df.iat[r, col_idx])
            if val is not None:
                rows.append(
                    {
                        "fecha": f"{yr:04d}-{mes:02d}-01",
                        "anio": yr,
                        "mes": mes,
                        "cod_prov": cod_prov,
                        "cod_mun": cod_mun,
                        "municipio": mun,
                        "electores": val,
                    }
                )
    return rows


def main() -> None:
    t0 = time.time()
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    PARQUET_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Lista de descargas
    jobs: list[tuple[str, Path]] = []
    # cerapropais: 2006–2026
    for yr in range(6, 27):
        ext = "xls" if yr <= 14 else "xlsx"
        fn = f"cerapropais_{yr:02d}.{ext}"
        jobs.append((f"https://www.ine.es/oficina_censo/censo_cerrado/{fn}", RAW_DIR / fn))
    # paisconsu: 2002–2026
    for yr in range(2, 27):
        ext = "xls" if yr <= 14 else "xlsx"
        fn = f"paisconsu_{yr:02d}.{ext}"
        jobs.append((f"https://www.ine.es/oficina_censo/censo_cerrado/{fn}", RAW_DIR / fn))
    # ceramun: 2002–2026
    for yr in range(2, 27):
        ext = "xls" if yr <= 14 else "xlsx"
        fn = f"ceramun_{yr:02d}.{ext}"
        jobs.append((f"https://www.ine.es/oficina_censo/censo_cerrado/{fn}", RAW_DIR / fn))
    # PERE CSVs (2009–2026)
    for tid, alias in [(71117, "pere_71117_prov_pais_edad.csv"), (71121, "pere_71121_prov_pais_nac.csv"), (71116, "pere_71116_pais_edad.csv")]:
        jobs.append((f"https://www.ine.es/jaxiT3/files/t/es/csv_bdsc/{tid}.csv", RAW_DIR / alias))

    print(f"[1/4] Descargando {len(jobs)} ficheros oficiales del INE (con caché local)...")
    ok_cnt = 0
    fail_list = []
    with ThreadPoolExecutor(max_workers=6) as ex:
        futs = [ex.submit(download_file, u, d) for u, d in jobs]
        for f in as_completed(futs):
            name, ok, sz = f.result()
            if ok:
                ok_cnt += 1
            else:
                fail_list.append(name)
    print(f"  Descargados/cacheados OK: {ok_cnt}/{len(jobs)} | Fallidos: {fail_list}")

    # 2. Parsear OCE: cerapropais, paisconsu, ceramun
    print("[2/4] Parseando series mensuales OCE (CERA provincia×país, país×consulado, municipio)...")
    pp_rows = []
    for p in sorted(RAW_DIR.glob("cerapropais_*.*")):
        if p.suffix in (".xls", ".xlsx"):
            pp_rows.extend(parse_cerapropais(p))
    df_pp = pd.DataFrame(pp_rows).drop_duplicates(subset=["fecha", "cod_prov", "cod_pais", "pais"])

    pc_rows = []
    for p in sorted(RAW_DIR.glob("paisconsu_*.*")):
        if p.suffix in (".xls", ".xlsx"):
            pc_rows.extend(parse_paisconsu(p))
    df_pc = pd.DataFrame(pc_rows).drop_duplicates(subset=["fecha", "cod_pais", "cod_consulado", "consulado"])

    cm_rows = []
    for p in sorted(RAW_DIR.glob("ceramun_*.*")):
        if p.suffix in (".xls", ".xlsx"):
            cm_rows.extend(parse_ceramun(p))
    df_cm = pd.DataFrame(cm_rows).drop_duplicates(subset=["fecha", "cod_mun"])

    print(
        f"  cera_prov_pais: {len(df_pp):,} filas ({df_pp['fecha'].min()} -> {df_pp['fecha'].max()}) | "
        f"cera_pais_consulado: {len(df_pc):,} filas ({df_pc['fecha'].min()} -> {df_pc['fecha'].max()}) | "
        f"cera_municipio: {len(df_cm):,} filas ({df_cm['fecha'].min()} -> {df_cm['fecha'].max()})"
    )

    # 3. Parsear PERE CSVs
    print("[3/4] Estructurando tablas PERE (2009–2026)...")
    def load_pere_csv(path: Path) -> pd.DataFrame:
        df = pd.read_csv(path, sep=";", encoding="utf-8-sig", dtype=str)
        # Normalizar columna Total a int
        if "Total" in df.columns:
            df["poblacion"] = (
                df["Total"].str.replace(".", "", regex=False).str.replace(",", ".", regex=False).str.strip()
            )
            df["poblacion"] = pd.to_numeric(df["poblacion"], errors="coerce")
            df = df.dropna(subset=["poblacion"]).copy()
            df["poblacion"] = df["poblacion"].round().astype("int64")
            df = df.drop(columns=["Total"])
        if "Periodo" in df.columns:
            df["anio"] = pd.to_numeric(df["Periodo"].str.extract(r"(\d{4})")[0], errors="coerce").astype("Int64")
        return df

    df_pere_71117 = load_pere_csv(RAW_DIR / "pere_71117_prov_pais_edad.csv")
    df_pere_71121 = load_pere_csv(RAW_DIR / "pere_71121_prov_pais_nac.csv")
    df_pere_71116 = load_pere_csv(RAW_DIR / "pere_71116_pais_edad.csv")

    # 4. Guardar en DuckDB y Parquet
    print(f"[4/4] Guardando en {DB_PATH.name} y {PARQUET_DIR.name}/...")
    con = duckdb.connect(str(DB_PATH))
    tables = {
        "cera_prov_pais": df_pp,
        "cera_pais_consulado": df_pc,
        "cera_municipio": df_cm,
        "pere_prov_pais_edad": df_pere_71117,
        "pere_prov_pais_nacimiento": df_pere_71121,
        "pere_pais_edad": df_pere_71116,
    }
    for name, df in tables.items():
        con.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM df")
        df.to_parquet(PARQUET_DIR / f"{name}.parquet", index=False)

    # Auditoría resumida
    print("\n=== RESUMEN DE COBERTURA INE CERA & PERE ===")
    for name in tables:
        n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        print(f"  {name:<28}: {n:>10,} filas")

    print("\n--- Evolución anual CERA (corte diciembre / último mes de cada año) ---")
    q_yr = """
    WITH last_m AS (
      SELECT anio, MAX(fecha) AS fecha FROM cera_prov_pais GROUP BY anio
    )
    SELECT p.anio, p.fecha, COUNT(DISTINCT p.cod_prov) AS provs, COUNT(DISTINCT p.pais) AS paises, SUM(p.electores) AS total_cera
    FROM cera_prov_pais p
    JOIN last_m m ON p.fecha = m.fecha
    GROUP BY p.anio, p.fecha
    ORDER BY p.anio
    """
    print(con.execute(q_yr).df().to_string(index=False))

    print("\n--- Top 10 países CERA en Galicia (último corte 2026-11-01) ---")
    q_gal = """
    SELECT pais, SUM(electores) AS electores_galicia,
           ROUND(SUM(electores) * 100.0 / (SELECT SUM(electores) FROM cera_prov_pais WHERE fecha = '2026-11-01' AND cod_prov IN ('15','27','32','36')), 2) AS pct
    FROM cera_prov_pais
    WHERE fecha = '2026-11-01' AND cod_prov IN ('15','27','32','36')
    GROUP BY pais
    ORDER BY electores_galicia DESC
    LIMIT 10
    """
    print(con.execute(q_gal).df().to_string(index=False))

    con.close()
    print(f"\nCompletado en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
