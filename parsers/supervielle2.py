import io
import re
import pandas as pd
import pdfplumber

DATETIME_RE = re.compile(r"^\d{4}/\d{2}/\d{2}\s+\d{2}:\d{2}$")
MONEY_RE = re.compile(r"^[−-]?\$?\s?\d{1,3}(?:\.\d{3})*,\d{2}-?$")


def _clean_cell(x) -> str:
    if x is None:
        return ""
    s = str(x).replace("\n", " ")
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _to_float(tok: str) -> float:
    if not tok:
        return 0.0
    t = tok.strip().replace("−", "-").replace("$", "").replace(" ", "")
    neg = False
    if t.endswith("-"):
        neg, t = True, t[:-1]
    if t.startswith("-"):
        neg, t = True, t[1:]
    t = t.replace(".", "").replace(",", ".")
    try:
        v = float(t)
    except Exception:
        v = 0.0
    return -v if neg else v


def _is_header_row(cells) -> bool:
    txt = " | ".join(cells).upper()
    return (
        "FECHA" in txt
        and "CONCEPTO" in txt
        and "DETALLE" in txt
        and "SALDO" in txt
    )


def _join_desc(concepto: str, detalle: str) -> str:
    concepto = (concepto or "").strip()
    detalle = (detalle or "").strip()
    if concepto and detalle:
        return f"{concepto} - {detalle}"
    return concepto or detalle


def _normalize_row(raw_row):
    cells = [_clean_cell(c) for c in (raw_row or [])]
    if not any(cells):
        return None

    while len(cells) < 6:
        cells.append("")
    cells = cells[:6]

    return {
        "fecha_raw": cells[0],
        "concepto": cells[1],
        "detalle": cells[2],
        "deb_raw": cells[3],
        "cred_raw": cells[4],
        "saldo_raw": cells[5],
    }


def _has_datetime(row: dict) -> bool:
    return bool(DATETIME_RE.match((row.get("fecha_raw") or "").strip()))


def _has_amounts(row: dict) -> bool:
    return bool(
        (row.get("deb_raw") or "").strip()
        or (row.get("cred_raw") or "").strip()
        or (row.get("saldo_raw") or "").strip()
    )


def _append_text(base: str, extra: str) -> str:
    base = (base or "").strip()
    extra = (extra or "").strip()
    if not extra:
        return base
    if not base:
        return extra
    return f"{base} {extra}".strip()


def _parse_pdf_tabla_lineas(file_bytes: bytes) -> pd.DataFrame:
    """Versión anterior: tabla con líneas y fecha 'AAAA/MM/DD HH:MM'."""
    rows = []

    # Movimiento actualmente abierto
    current = None

    # Prefijos que quedaron cortados al final de una hoja
    pending_next_concept = ""
    pending_next_detail = ""

    table_settings = {
        "vertical_strategy": "lines",
        "horizontal_strategy": "lines",
        "intersection_tolerance": 5,
        "snap_tolerance": 3,
        "join_tolerance": 3,
        "edge_min_length": 20,
        "min_words_vertical": 1,
        "min_words_horizontal": 1,
    }

    with pdfplumber.open(io.BytesIO(file_bytes)) as pdf:
        for page in pdf.pages:
            tables = page.extract_tables(table_settings=table_settings) or []

            for table in tables:
                for raw_row in table:
                    row = _normalize_row(raw_row)
                    if row is None:
                        continue

                    cells = [
                        row["fecha_raw"],
                        row["concepto"],
                        row["detalle"],
                        row["deb_raw"],
                        row["cred_raw"],
                        row["saldo_raw"],
                    ]

                    if _is_header_row(cells):
                        continue

                    has_dt = _has_datetime(row)
                    has_amt = _has_amounts(row)

                    # -----------------------------
                    # 1) Nueva fila real con fecha
                    # -----------------------------
                    if has_dt:
                        if current is not None:
                            rows.append(current)

                        concepto = row["concepto"]
                        detalle = row["detalle"]

                        if pending_next_concept:
                            concepto = _append_text(pending_next_concept, concepto)
                            pending_next_concept = ""

                        if pending_next_detail:
                            detalle = _append_text(pending_next_detail, detalle)
                            pending_next_detail = ""

                        current = {
                            "fecha_raw": row["fecha_raw"],
                            "concepto": concepto,
                            "detalle": detalle,
                            "deb_raw": row["deb_raw"],
                            "cred_raw": row["cred_raw"],
                            "saldo_raw": row["saldo_raw"],
                        }
                        continue

                    # --------------------------------------------------
                    # 2) Fila sin fecha ni importes, con solo concepto:
                    #    normalmente es prefijo del PRÓXIMO movimiento
                    #    (ej. "COMIS." o "Impuesto Débitos y")
                    # --------------------------------------------------
                    if row["concepto"] and not row["detalle"] and not has_amt:
                        pending_next_concept = _append_text(pending_next_concept, row["concepto"])
                        continue

                    # --------------------------------------------------
                    # 3) Fila sin fecha, sin concepto, con solo detalle:
                    #    puede ser continuación del detalle del ANTERIOR
                    #    o prefijo del SIGUIENTE si el actual era un
                    #    impuesto sin detalle
                    # --------------------------------------------------
                    if (not row["concepto"]) and row["detalle"] and not has_amt:
                        if (
                            current is not None
                            and not current.get("detalle")
                            and "IMPUESTO DÉBITOS Y CRÉDITOS" in (current.get("concepto", "").upper())
                        ):
                            pending_next_detail = _append_text(pending_next_detail, row["detalle"])
                        elif current is not None:
                            current["detalle"] = _append_text(current.get("detalle", ""), row["detalle"])
                        else:
                            pending_next_detail = _append_text(pending_next_detail, row["detalle"])
                        continue

                    # --------------------------------------------------
                    # 4) Fila sin fecha, con concepto y detalle, sin importes:
                    #    suele ser continuación textual del movimiento actual
                    # --------------------------------------------------
                    if row["concepto"] and row["detalle"] and not has_amt:
                        txt = _append_text(row["concepto"], row["detalle"])
                        if current is not None:
                            current["detalle"] = _append_text(current.get("detalle", ""), txt)
                        else:
                            pending_next_detail = _append_text(pending_next_detail, txt)
                        continue

                    # --------------------------------------------------
                    # 5) Fila sin fecha pero con importes:
                    #    si falta algo en el actual, completar
                    # --------------------------------------------------
                    if has_amt and not has_dt:
                        if current is not None:
                            if row["deb_raw"] and not current["deb_raw"]:
                                current["deb_raw"] = row["deb_raw"]
                            if row["cred_raw"] and not current["cred_raw"]:
                                current["cred_raw"] = row["cred_raw"]
                            if row["saldo_raw"] and not current["saldo_raw"]:
                                current["saldo_raw"] = row["saldo_raw"]
                        continue

        if current is not None:
            rows.append(current)

    # El PDF viene de más reciente a más antiguo.
    # Se invierte TODO el documento completo.
    rows = list(reversed(rows))

    out = []
    for r in rows:
        fecha = pd.to_datetime(r["fecha_raw"], format="%Y/%m/%d %H:%M", errors="coerce")
        descripcion = _join_desc(r["concepto"], r["detalle"])
        out.append([
            fecha,
            descripcion,
            _to_float(r["deb_raw"]),
            _to_float(r["cred_raw"]),
            _to_float(r["saldo_raw"]),
        ])

    return pd.DataFrame(out, columns=["Fecha", "Descripción", "Débito", "Crédito", "Saldo"])


# =====================================================================
# Formato "Movimientos de cuenta" (openhtmltopdf), sin líneas de tabla:
#   FechaHoraConcepto Detalle Débito Crédito Saldo
#   30/10   23:  Impuesto Débitos y          0,89  0,00  253.861,39
#   /2026   04   Créditos/DB
# - Fecha "dd/mm" + "/aaaa" y hora "hh:" + "mm" en dos renglones.
# - Cada fila es un bloque con fondo (rectángulos): se usan sus límites
#   para separar los movimientos y las columnas.
# - Una fila puede seguir en la hoja siguiente (sin fecha al inicio).
# - Viene del más reciente al más antiguo: se invierte.
# =====================================================================
COLS2 = ["fecha", "hora", "concepto", "detalle", "deb", "cred", "saldo"]
MONEY2_RE = re.compile(r"^-?\d{1,3}(?:\.\d{3})*,\d{2}$")
DDMM_RE = re.compile(r"(\d{2})/(\d{2})")
YEAR_RE = re.compile(r"/(\d{4})")


def _layout_from_rects(page):
    """Límites de filas y columnas a partir de los fondos de las celdas."""
    rects = [r for r in page.rects if r["height"] > 8]
    first_col = [r for r in rects if 40 <= r["x0"] <= 46 and 60 <= r["x1"] <= 72]
    bands = sorted({(round(r["top"], 1), round(r["bottom"], 1)) for r in first_col})
    if not bands:
        return None, None
    # columnas: rectángulos que comparten la primera banda
    t0, b0 = bands[0]
    cols = sorted({(round(r["x0"]), round(r["x1"])) for r in rects
                   if abs(r["top"] - t0) < 1 and abs(r["bottom"] - b0) < 1})
    if len(cols) < 7:
        return bands, None
    return bands, [c[0] for c in cols[:7]] + [cols[6][1]]


def _txt(ws):
    ws = sorted(ws, key=lambda w: (round(w["top"]), w["x0"]))
    return re.sub(r"\s+", " ", " ".join(w["text"] for w in ws)).strip()


def _parse_pdf_movimientos(file_bytes: bytes) -> pd.DataFrame:
    filas = []
    bounds = None

    with pdfplumber.open(io.BytesIO(file_bytes)) as pdf:
        for page in pdf.pages:
            bands, b = _layout_from_rects(page)
            bounds = b or bounds
            if not bands or not bounds:
                continue
            words = page.extract_words()
            for top, bottom in bands:
                band = [w for w in words if top - 1 <= (w["top"] + w["bottom"]) / 2 <= bottom + 1]
                if not band:
                    continue
                cells = {c: [] for c in COLS2}
                for w in band:
                    xc = (w["x0"] + w["x1"]) / 2
                    for i in range(7):
                        if bounds[i] - 2 <= xc < bounds[i + 1] + 2:
                            cells[COLS2[i]].append(w)
                            break
                t = {c: _txt(cells[c]) for c in COLS2}
                if "FECHAHORA" in (t["fecha"] + t["hora"] + t["concepto"]).upper().replace(" ", ""):
                    continue   # encabezado de la tabla

                if DDMM_RE.match(t["fecha"]):
                    filas.append(t)
                elif filas:
                    # continuación de la fila anterior (cortada entre hojas)
                    prev = filas[-1]
                    for c in COLS2:
                        if t[c]:
                            if c in ("deb", "cred", "saldo") and prev[c]:
                                continue
                            prev[c] = f"{prev[c]} {t[c]}".strip()

    out = []
    for f in reversed(filas):
        md = DDMM_RE.match(f["fecha"])
        my = YEAR_RE.search(f["fecha"])
        if not md or not my:
            continue
        hh = re.findall(r"\d{1,2}", f["hora"])
        hora = f"{int(hh[0]):02d}:{int(hh[1]):02d}" if len(hh) >= 2 else "00:00"
        fecha = pd.to_datetime(f"{my.group(1)}/{md.group(2)}/{md.group(1)} {hora}",
                               format="%Y/%m/%d %H:%M", errors="coerce")
        deb = _to_float(f["deb"]) if MONEY2_RE.match(f["deb"]) else 0.0
        cred = _to_float(f["cred"]) if MONEY2_RE.match(f["cred"]) else 0.0
        saldo = _to_float(f["saldo"]) if MONEY2_RE.match(f["saldo"]) else 0.0
        out.append([fecha, _join_desc(f["concepto"], f["detalle"]), deb, cred, saldo])

    df = pd.DataFrame(out, columns=["Fecha", "Descripción", "Débito", "Crédito", "Saldo"])

    # Control: saldo anterior - débito + crédito = saldo
    prev = None
    for i in range(len(df)):
        if prev is not None:
            esperado = round(prev - df.at[i, "Débito"] + df.at[i, "Crédito"], 2)
            if abs(esperado - df.at[i, "Saldo"]) > 0.01:
                df.at[i, "Descripción"] = f"{df.at[i, 'Descripción']} [REVISAR: no cierra con el saldo anterior]"
        prev = df.at[i, "Saldo"]
    return df


def parse_pdf(file_bytes: bytes) -> pd.DataFrame:
    """Supervielle formato 2. Prueba primero el formato 'Movimientos de cuenta'
    (sin líneas) y, si no aplica, el formato de tabla con líneas."""
    try:
        df = _parse_pdf_movimientos(file_bytes)
    except Exception:
        df = pd.DataFrame()
    if df is not None and not df.empty:
        return df
    return _parse_pdf_tabla_lineas(file_bytes)
