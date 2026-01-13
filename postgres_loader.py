#!/usr/bin/env python3
"""
CSV → PostgreSQL Loader (GUI)

What’s included
---------------
- .env setup wizard:
  • If no .env exists next to the script, user can browse for one (copied here),
    or create a new one via a form (saved here).
- Connects via .env (PG_HOST, PG_PORT, PG_DATABASE, PG_USER, PG_PASSWORD[, PG_SSLMODE, PG_SCHEMA])
- GUI:
  • Schema/table pickers
  • CSV → table column mapping (auto-maps by name)
  • CSV preview dialog (button visible by default)
  • Progress bar with ETA
  • Connection status dot (red/yellow/green)
- Data hygiene & types:
  • Two-row layout (no horizontal scrolling needed)
  • Treat empty → NULL
  • Treat common placeholders as NULL (+ custom list)
  • Drop rows with NULLs in NOT NULL cols
  • Write reports for bad rows / dropped rows
  • Auto-convert dates with format preference (Auto / YYYYMMDD / YYYY-MM-DD / MM/DD/YYYY)
- Performance:
  • Turbo mode (COPY) that emits canonical CSV (sep=",", quote='"')
  • Optional staging (UNLOGGED)
  • Optional synchronous_commit=off
  • NEW: “Bypass constraints during load (unsafe)” uses
         SET LOCAL session_replication_role='replica' (skips FK/trigger checks)
- Create Table…:
  • Build from CSV headers or start custom
  • Inline editing: double-click Column name (Entry) and Type (dropdown)
  • Add/Remove columns (including new columns not in CSV)
- RxNorm support:
  • “Load RxNorm .RRF directory…” button
  • Uses PostgreSQL COPY directly for RXN*.RRF files
  • Matches the official MySQL load scripts (DELIMITER '|', ESCAPE 'ä', LINES '\n', empty → NULL)

Requires
--------
pandas, sqlalchemy, psycopg2, python-dotenv
"""

import os
import re
import io
import csv
import time
import shutil
import threading
import traceback
from datetime import datetime

import pandas as pd
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError
from dotenv import load_dotenv

import tkinter as tk
from tkinter import ttk, filedialog, messagebox


# -------------------------------
# .env helpers
# -------------------------------

def script_dir() -> str:
    return os.path.dirname(os.path.abspath(__file__))

def env_path_in_script_dir() -> str:
    return os.path.join(script_dir(), ".env")

def load_env_from_script_dir() -> None:
    p = env_path_in_script_dir()
    if os.path.exists(p):
        load_dotenv(p)


# -------------------------------
# Build SQLAlchemy engine from .env
# -------------------------------

def build_engine_from_env() -> Engine:
    # Always (re)load from the script directory .env
    load_env_from_script_dir()

    host = os.getenv("PG_HOST", "").strip()
    port = os.getenv("PG_PORT", "5432").strip()
    db   = os.getenv("PG_DATABASE", os.getenv("PG_DB", "")).strip()
    user = os.getenv("PG_USER", "").strip()
    pwd  = os.getenv("PG_PASSWORD", "").strip()
    sslmode = os.getenv("PG_SSLMODE", "").strip()

    if not (host and db and user):
        raise RuntimeError("Missing required DB env vars. Set PG_HOST, PG_DATABASE, PG_USER, PG_PASSWORD in .env")

    url = f"postgresql+psycopg2://{user}:{pwd}@{host}:{port}/{db}"
    if sslmode:
        url += f"?sslmode={sslmode}"
    return create_engine(url, pool_pre_ping=True)


# -------------------------------
# DB introspection helpers
# -------------------------------

def get_schemas(engine: Engine) -> list[str]:
    try:
        with engine.connect() as conn:
            res = conn.execute(text("SELECT schema_name FROM information_schema.schemata ORDER BY schema_name;"))
            return [r[0] for r in res]
    except SQLAlchemyError:
        return []

def get_tables(engine: Engine, schema: str | None) -> list[str]:
    insp = inspect(engine)
    try:
        return insp.get_table_names(schema=schema)
    except Exception:
        return []

def get_table_columns(engine: Engine, schema: str | None, table: str) -> list[dict]:
    insp = inspect(engine)
    try:
        return insp.get_columns(table_name=table, schema=schema)
    except Exception:
        return []


# -------------------------------
# CSV helpers
# -------------------------------

def detect_delimiter(csv_path: str) -> str:
    try:
        with open(csv_path, "r", encoding="utf-8", errors="ignore", newline="") as f:
            sample = f.read(65536)
        import csv as _csv
        try:
            dialect = _csv.Sniffer().sniff(sample, delimiters=[",", "\t", "|", ";"])
            return dialect.delimiter
        except Exception:
            counts = {",": sample.count(","), "\t": sample.count("\t"), "|": sample.count("|"), ";": sample.count(";")}
            best = max(counts, key=counts.get)
            return best if counts[best] > 0 else ","
    except Exception:
        return ","

def count_csv_rows(csv_path: str) -> int:
    with open(csv_path, "rb") as f:
        return max(0, sum(1 for _ in f) - 1)

def read_csv_header(csv_path: str, **read_kwargs):
    rk = dict(read_kwargs)
    rk["nrows"] = 0
    rk.setdefault("keep_default_na", False)

    # First: UTF-8 with tolerant error handling
    try:
        return pd.read_csv(
            csv_path,
            dtype_backend="numpy_nullable",
            encoding="utf-8",
            encoding_errors="ignore",
            **rk,
        )
    except UnicodeDecodeError:
        # Fallback: Latin-1
        return pd.read_csv(csv_path, encoding="latin1", **rk)
    except Exception:
        # Final fallback
        return pd.read_csv(csv_path, **rk)

def chunk_iterable_csv(csv_path: str, chunksize: int, **read_kwargs):
    """
    Yield DataFrame chunks from a CSV/TSV file, with encoding fallbacks.

    Strategy:
      1) Try UTF-8 with tolerant error handling.
      2) On UnicodeDecodeError, retry with latin1.
    """
    base = dict(read_kwargs)
    base["chunksize"] = chunksize
    base.setdefault("keep_default_na", False)

    # First attempt: UTF-8, ignoring bad bytes
    rk_utf8 = dict(base)
    rk_utf8.setdefault("encoding", "utf-8")
    rk_utf8.setdefault("encoding_errors", "ignore")

    try:
        for chunk in pd.read_csv(csv_path, dtype_backend="numpy_nullable", **rk_utf8):
            yield chunk
        return
    except UnicodeDecodeError:
        # fall through to latin1
        pass
    except Exception:
        # If it's some other error, let the latin1 attempt try as well.
        pass

    # Second attempt: latin1 (common for Windows-originated text files)
    rk_latin1 = dict(base)
    rk_latin1["encoding"] = "latin1"
    rk_latin1.pop("encoding_errors", None)

    try:
        for chunk in pd.read_csv(csv_path, dtype_backend="numpy_nullable", **rk_latin1):
            yield chunk
        return
    except Exception:
        # Last resort: no dtype_backend, let pandas decide
        rk_fallback = dict(base)
        rk_fallback["encoding"] = rk_latin1["encoding"]
        rk_fallback.pop("dtype_backend", None)
        for chunk in pd.read_csv(csv_path, **rk_fallback):
            yield chunk

def apply_mapping(df: pd.DataFrame, mapping: dict[str, str], table_columns_order: list[str]) -> pd.DataFrame:
    rename_map = {csv_col: table_col for table_col, csv_col in mapping.items() if csv_col}
    selected_csv_cols = [csv for csv in mapping.values() if csv]
    df2 = df.copy()
    selected_csv_cols = [c for c in selected_csv_cols if c in df2.columns]
    if not selected_csv_cols:
        return pd.DataFrame(columns=[c for c in table_columns_order if c in rename_map.values()])
    df2 = df2[selected_csv_cols].rename(columns=rename_map)
    ordered_cols = [c for c in table_columns_order if c in df2.columns]
    return df2[ordered_cols]

def ensure_schema_exists(engine: Engine, schema: str | None):
    if not schema:
        return
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))


# -------------------------------
# Date coercion
# -------------------------------

DATE_FORMATS = {
    "Auto": None,
    "YYYYMMDD": "%Y%m%d",
    "YYYY-MM-DD": "%Y-%m-%d",
    "MM/DD/YYYY": "%m/%d/%Y",
}

def is_date_col(coldef: dict) -> bool:
    t = str(coldef.get("type", "")).lower()
    return "date" in t and "timestamp" not in t

def is_timestamp_col(coldef: dict) -> bool:
    t = str(coldef.get("type", "")).lower()
    return "timestamp" in t

def coerce_dates(df: pd.DataFrame, col_defs: list[dict], date_pref: str) -> pd.DataFrame:
    if df.empty:
        return df
    import pandas as _pd
    import re as _re
    fmt = DATE_FORMATS.get(date_pref, None)
    yyyymmdd_re = _re.compile(r"^\s*\d{8}\s*$")
    for cd in col_defs:
        name = cd["name"]
        if name not in df.columns:
            continue
        target_is_date = is_date_col(cd)
        target_is_ts = is_timestamp_col(cd)
        if not (target_is_date or target_is_ts):
            continue
        s = df[name]
        def _parse(series, fmt_str=None):
            try:
                if fmt_str:
                    return _pd.to_datetime(series, format=fmt_str, errors="coerce")
                return _pd.to_datetime(series, errors="coerce")
            except Exception:
                return _pd.to_datetime(series, errors="coerce")
        if fmt:
            parsed = _parse(s, fmt)
        else:
            s2 = s.astype("string")
            mask_8 = s2.fillna("").str.match(yyyymmdd_re)
            parsed = _pd.to_datetime(s2.where(~mask_8, None), errors="coerce")
            if mask_8.any():
                parsed_8 = _pd.to_datetime(s2[mask_8].str.strip(), format="%Y%m%d", errors="coerce")
                parsed.loc[mask_8] = parsed_8
            rem = parsed.isna()
            if rem.any():
                p = _pd.to_datetime(s2[rem], format="%Y-%m-%d", errors="ignore")
                p = _pd.to_datetime(p, errors="coerce")
                parsed.loc[rem] = p
            rem = parsed.isna()
            if rem.any():
                p = _pd.to_datetime(s2[rem], format="%m/%d/%Y", errors="coerce")
                parsed.loc[rem] = p
        df[name] = parsed.dt.date if target_is_date else parsed
    return df

def fmt_hms(sec: float) -> str:
    if sec is None or sec != sec or sec == float('inf') or sec < 0:
        return "--:--"
    sec = int(sec)
    h = sec // 3600
    m = (sec % 3600) // 60
    s = sec % 60
    return f"{h:02d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


# -------------------------------
# RxNorm RRF specs
# -------------------------------

RXNORM_SPECS = {
    # filename : (table_name, [columns in file order])
    "RXNATOMARCHIVE.RRF": (
        "rxnatomarchive",
        [
            "rxaui",
            "aui",
            "str",
            "archive_timestamp",
            "created_timestamp",
            "updated_timestamp",
            "code",
            "is_brand",
            "lat",
            "last_released",
            "saui",
            "vsab",
            "rxcui",
            "sab",
            "tty",
            "merged_to_rxcui",
        ],
    ),
    "RXNCONSO.RRF": (
        "rxnconso",
        [
            "rxcui",
            "lat",
            "ts",
            "lui",
            "stt",
            "sui",
            "ispref",
            "rxaui",
            "saui",
            "scui",
            "sdui",
            "sab",
            "tty",
            "code",
            "str",
            "srl",
            "suppress",
            "cvf",
        ],
    ),
    "RXNREL.RRF": (
        "rxnrel",
        [
            "rxcui1",
            "rxaui1",
            "stype1",
            "rel",
            "rxcui2",
            "rxaui2",
            "stype2",
            "rela",
            "rui",
            "srui",
            "sab",
            "sl",
            "rg",
            "dir",
            "suppress",
            "cvf",
        ],
    ),
    "RXNSAB.RRF": (
        "rxnsab",
        [
            "vcui",
            "rcui",
            "vsab",
            "rsab",
            "son",
            "sf",
            "sver",
            "vstart",
            "vend",
            "imeta",
            "rmeta",
            "slc",
            "scc",
            "srl",
            "tfr",
            "cfr",
            "cxty",
            "ttyl",
            "atnl",
            "lat",
            "cenc",
            "curver",
            "sabin",
            "ssn",
            "scit",
        ],
    ),
    "RXNSAT.RRF": (
        "rxnsat",
        [
            "rxcui",
            "lui",
            "sui",
            "rxaui",
            "stype",
            "code",
            "atui",
            "satui",
            "atn",
            "sab",
            "atv",
            "suppress",
            "cvf",
        ],
    ),
    "RXNSTY.RRF": (
        "rxnsty",
        [
            "rxcui",
            "tui",
            "stn",
            "sty",
            "atui",
            "cvf",
        ],
    ),
    "RXNDOC.RRF": (
        "rxndoc",
        [
            "dockey",
            "value",
            "type",
            "expl",
        ],
    ),
    "RXNCUICHANGES.RRF": (
        "rxncuichanges",
        [
            "rxaui",
            "code",
            "sab",
            "tty",
            "str",
            "old_rxcui",
            "new_rxcui",
        ],
    ),
    "RXNCUI.RRF": (
        "rxncui",
        [
            "cui1",
            "ver_start",
            "ver_end",
            "cardinality",
            "cui2",
        ],
    ),
}


# -------------------------------
# COPY (Turbo) helpers
# -------------------------------

def copy_buffer_for_df(df: pd.DataFrame, *, sep=",", quotechar='"', escapechar="\\", quoting=csv.QUOTE_MINIMAL) -> io.StringIO:
    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, sep=sep, quotechar=quotechar,
              escapechar=escapechar, quoting=quoting, lineterminator="\n", na_rep="")
    buf.seek(0)
    return buf

def copy_chunks_via_copy(
    engine: Engine,
    df_iter,
    schema: str | None,
    table: str,
    col_order: list[str],
    on_progress=None,
    total_rows=0,
    sep=",",
    quotechar='"',
    escapechar="\\",
    quoting=csv.QUOTE_MINIMAL,
    use_staging=False,
    unlogged=True,
    sync_commit_off=True,
    bypass_constraints=False,   # NEW
):
    schema_sql = f'"{schema}"' if schema else "public"
    target_sql = f'{schema_sql}."{table}"'
    inserted = 0

    conn_fairy = engine.raw_connection()
    dbapi_conn = conn_fairy.connection
    cur = None
    try:
        cur = dbapi_conn.cursor()

        staging_table = None
        load_table_sql = target_sql
        if use_staging:
            ts = datetime.now().strftime("%Y%m%d_%H%M%S")
            staging_table = f"__staging_{table}_{ts}"
            staging_sql = f'{schema_sql}."{staging_table}"'
            cur.execute(f'CREATE {"UNLOGGED " if unlogged else ""}TABLE {staging_sql} (LIKE {target_sql} INCLUDING ALL);')
            load_table_sql = staging_sql

        if sync_commit_off:
            cur.execute("SET LOCAL synchronous_commit = OFF;")

        # NEW: temporarily bypass FK/trigger checks in this transaction
        if bypass_constraints:
            cur.execute("SET LOCAL session_replication_role = 'replica';")

        cols_sql = ", ".join(f'"{c}"' for c in col_order)
        copy_sql = (f"COPY {load_table_sql} ({cols_sql}) FROM STDIN WITH (FORMAT CSV, "
                    f"DELIMITER '{sep}', QUOTE '{quotechar}', ESCAPE '{escapechar}')")

        for df in df_iter:
            if df.empty:
                continue
            df2 = df[col_order]
            buf = copy_buffer_for_df(df2, sep=sep, quotechar=quotechar, escapechar=escapechar, quoting=quoting)
            cur.copy_expert(copy_sql, buf)
            inserted += len(df2)
            if on_progress:
                on_progress(min(inserted, total_rows), total_rows)

        if staging_table:
            cur.execute(f'INSERT INTO {target_sql} ({cols_sql}) SELECT {cols_sql} FROM {load_table_sql};')
            cur.execute(f'DROP TABLE {load_table_sql};')

        dbapi_conn.commit()
    finally:
        try:
            if cur is not None:
                cur.close()
        finally:
            conn_fairy.close()


# -------------------------------
# Create Table dialog (inline editors)
# -------------------------------

PG_TYPE_CHOICES = [
    "INTEGER", "BIGINT", "DOUBLE PRECISION", "NUMERIC",
    "BOOLEAN", "DATE", "TIMESTAMP", "TEXT", "VARCHAR(255)"
]

def infer_pg_type(series: pd.Series) -> str:
    s = series.dropna()
    if s.empty:
        return "TEXT"
    if pd.api.types.is_bool_dtype(series):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(series):
        try:
            mn, mx = int(s.min()), int(s.max())
            return "INTEGER" if -2147483648 <= mn <= mx <= 2147483647 else "BIGINT"
        except Exception:
            return "BIGINT"
    if pd.api.types.is_float_dtype(series):
        return "DOUBLE PRECISION"
    if pd.api.types.is_datetime64_any_dtype(series):
        return "TIMESTAMP"
    if s.astype(str).str.match(r"^\d{4}-\d{2}-\d{2}$").mean() > 0.8:
        return "DATE"
    return "VARCHAR(255)" if s.astype(str).str.len().max() <= 255 else "TEXT"

def sanitize_identifier(name: str) -> str:
    n = re.sub(r"[^A-Za-z0-9_]", "_", name.strip())
    if not n:
        n = "col"
    if n[0].isdigit():
        n = "_" + n
    return n


class CreateTableDialog(tk.Toplevel):
    """Create table UI with in-place editors for Column name (Entry) and Type (Combobox)."""
    def __init__(self, master, engine: Engine, schema: str, csv_path: str, csv_read_kwargs: dict,
                 date_auto: bool, date_pref: str, csv_columns: list[str]):
        super().__init__(master)
        self.title("Create Table")
        self.transient(master); self.grab_set()
        self.engine = engine; self.schema = schema
        self.csv_path = csv_path; self.csv_read_kwargs = dict(csv_read_kwargs)
        self.date_auto = date_auto; self.date_pref = date_pref
        self.csv_columns = csv_columns or []
        self.table_name_var = tk.StringVar(value="new_table")
        self.use_headers_var = tk.StringVar(value="headers")
        self._type_editor: ttk.Combobox | None = None
        self._name_editor: tk.Entry | None = None

        self._build()
        self.sample_df = self._load_sample()
        self._populate_rows_from_headers()

    def _build(self):
        pad = {"padx": 8, "pady": 6}
        top = ttk.Frame(self); top.pack(fill="both", expand=True, **pad)

        name_row = ttk.Frame(top); name_row.pack(fill="x", **pad)
        ttk.Label(name_row, text="Table name:").pack(side="left")
        ttk.Entry(name_row, textvariable=self.table_name_var, width=40).pack(side="left", padx=6)

        mode_row = ttk.Frame(top); mode_row.pack(fill="x", **pad)
        ttk.Label(mode_row, text="Columns from:").pack(side="left")
        ttk.Radiobutton(mode_row, text="CSV headers", variable=self.use_headers_var, value="headers",
                        command=self._on_mode_change).pack(side="left", padx=6)
        ttk.Radiobutton(mode_row, text="Custom", variable=self.use_headers_var, value="custom",
                        command=self._on_mode_change).pack(side="left", padx=6)

        self.rows_frame = ttk.LabelFrame(top, text="Columns")
        self.rows_frame.pack(fill="both", expand=True, **pad)

        btn_row = ttk.Frame(top); btn_row.pack(fill="x", **pad)
        self.add_btn = ttk.Button(btn_row, text="Add Column", command=self._add_row)
        self.add_btn.pack(side="left")
        self.del_btn = ttk.Button(btn_row, text="Remove Selected", command=self._remove_selected)
        self.del_btn.pack(side="left", padx=6)

        self.tree = ttk.Treeview(self.rows_frame, columns=("name", "type"), show="headings", selectmode="extended")
        self.tree.heading("name", text="Column name (double-click to edit)")
        self.tree.heading("type", text="Type (double-click to edit)")
        self.tree.column("name", width=320, anchor="w")
        self.tree.column("type", width=200, anchor="w")
        self.tree.pack(fill="both", expand=True, padx=6, pady=6)
        self.tree.bind("<Double-1>", self._begin_edit_cell)
        self.tree.bind("<Button-1>", self._maybe_close_editors)

        bottom = ttk.Frame(self); bottom.pack(fill="x", **pad)
        ttk.Button(bottom, text="Create", command=self._on_create).pack(side="right", padx=6)
        ttk.Button(bottom, text="Cancel", command=self.destroy).pack(side="right")

    def _maybe_close_editors(self, _evt=None):
        self._commit_type_from_editor()
        self._commit_name_from_editor()

    def _begin_edit_cell(self, event):
        region = self.tree.identify_region(event.x, event.y)
        if region != "cell": return
        col_id = self.tree.identify_column(event.x)   # '#1' or '#2'
        row_id = self.tree.identify_row(event.y)
        if not row_id: return

        if col_id == "#2":   # Type
            self._begin_edit_type(row_id)
        elif col_id == "#1": # Name
            self._begin_edit_name(row_id)

    # Type editor (Combobox)
    def _begin_edit_type(self, row_id):
        self._commit_name_from_editor()
        x, y, w, h = self.tree.bbox(row_id, "type")
        if not (w and h): return
        current_type = self.tree.set(row_id, "type")
        self._commit_type_from_editor()
        cb = ttk.Combobox(self.tree, values=PG_TYPE_CHOICES, state="readonly")
        cb.place(x=x, y=y, width=w, height=h)
        cb.set(current_type if current_type in PG_TYPE_CHOICES else PG_TYPE_CHOICES[0])
        def _finish(*_): self._commit_type_from_editor()
        cb.bind("<<ComboboxSelected>>", _finish)
        cb.bind("<Return>", _finish)
        cb.bind("<Escape>", lambda *_: self._destroy_type_editor())
        cb.focus_set()
        self._type_editor = cb
        self._type_editor._row_id = row_id

    def _commit_type_from_editor(self):
        if not self._type_editor: return
        row_id = getattr(self._type_editor, "_row_id", "")
        val = self._type_editor.get()
        if row_id:
            self.tree.set(row_id, "type", val)
        self._destroy_type_editor()

    def _destroy_type_editor(self):
        if self._type_editor:
            try: self._type_editor.destroy()
            except Exception: pass
        self._type_editor = None

    # Name editor (Entry)
    def _begin_edit_name(self, row_id):
        self._commit_type_from_editor()
        x, y, w, h = self.tree.bbox(row_id, "name")
        if not (w and h): return
        current_name = self.tree.set(row_id, "name")
        self._commit_name_from_editor()
        entry = tk.Entry(self.tree)
        entry.place(x=x, y=y, width=w, height=h)
        entry.insert(0, current_name)
        def _finish(*_): self._commit_name_from_editor()
        entry.bind("<Return>", _finish)
        entry.bind("<Escape>", lambda *_: self._destroy_name_editor())
        entry.bind("<FocusOut>", _finish)
        entry.focus_set()
        self._name_editor = entry
        self._name_editor._row_id = row_id

    def _commit_name_from_editor(self):
        if not self._name_editor: return
        row_id = getattr(self._name_editor, "_row_id", "")
        val = sanitize_identifier(self._name_editor.get() or "")
        if not val:
            messagebox.showwarning("Invalid name", "Column name cannot be empty.")
        else:
            names = [self.tree.set(iid, "name") for iid in self.tree.get_children() if iid != row_id]
            if val in names:
                messagebox.showwarning("Duplicate", f"Column '{val}' already exists.")
            else:
                if row_id:
                    self.tree.set(row_id, "name", val)
        self._destroy_name_editor()

    def _destroy_name_editor(self):
        if self._name_editor:
            try: self._name_editor.destroy()
            except Exception: pass
        self._name_editor = None

    # Populate/adjust rows
    def _load_sample(self) -> pd.DataFrame:
        if not self.csv_path:
            return pd.DataFrame()

        rk = dict(self.csv_read_kwargs)

        # Primary attempt: UTF-8, forgiving on bad bytes
        try:
            df = pd.read_csv(
                self.csv_path,
                nrows=5000,
                dtype_backend="numpy_nullable",
                encoding="utf-8",
                encoding_errors="ignore",
                **rk,
            )
        except UnicodeDecodeError:
            # Fallback: Latin-1 (cp1252-compatible) if the file is not UTF-8
            df = pd.read_csv(
                self.csv_path,
                nrows=5000,
                dtype_backend="numpy_nullable",
                encoding="latin1",
                **rk,
            )
        except Exception:
            # Very last resort: let pandas decide everything
            df = pd.read_csv(self.csv_path, nrows=5000, **rk)

        if self.date_auto:
            fake_defs = [{"name": c, "type": "DATE"} for c in df.columns]
            df = coerce_dates(df, fake_defs, self.date_pref)
        return df

    def _populate_rows_from_headers(self):
        self.tree.delete(*self.tree.get_children())
        cols = self.csv_columns or list(self.sample_df.columns)
        for c in cols:
            s = self.sample_df[c] if c in self.sample_df.columns else pd.Series(dtype="object")
            inferred = infer_pg_type(s)
            self.tree.insert("", "end", values=(sanitize_identifier(c), inferred))

    def _on_mode_change(self):
        # Add/remove remains enabled to allow extra columns anytime.
        mode = self.use_headers_var.get()
        if mode == "headers":
            self._populate_rows_from_headers()
        else:
            if not self.tree.get_children():
                for i in range(3):
                    self.tree.insert("", "end", values=(f"col{i+1}", "TEXT"))

    def _add_row(self):
        self._maybe_close_editors()
        iid = self.tree.insert("", "end", values=("new_col", "TEXT"))
        self.after(10, lambda: self._begin_edit_name(iid))

    def _remove_selected(self):
        self._maybe_close_editors()
        for item in self.tree.selection():
            self.tree.delete(item)

    def _on_create(self):
        self._maybe_close_editors()
        name = sanitize_identifier(self.table_name_var.get())
        if not name:
            messagebox.showwarning("Missing name", "Please enter a table name.")
            return
        rows = []
        for iid in self.tree.get_children():
            col_name, col_type = self.tree.item(iid, "values")
            cn = sanitize_identifier(col_name)
            if not cn:
                messagebox.showwarning("Invalid column", "Column names cannot be empty.")
                return
            if col_type not in PG_TYPE_CHOICES:
                messagebox.showwarning("Invalid type", f"Choose a type for column '{cn}'.")
                return
            rows.append((cn, col_type))
        names_only = [r[0] for r in rows]
        if len(names_only) != len(set(names_only)):
            messagebox.showwarning("Duplicate columns", "Column names must be unique.")
            return
        if not rows:
            messagebox.showwarning("No columns", "Add at least one column.")
            return

        cols_sql = ", ".join([f'"{c}" {t}' for c, t in rows])
        full = f'"{self.schema}"."{name}"' if self.schema else f'"{name}"'
        sql = f"CREATE TABLE IF NOT EXISTS {full} ({cols_sql});"
        try:
            with self.engine.begin() as conn:
                conn.execute(text(sql))
            messagebox.showinfo("Success", f"Created table {(self.schema or 'public')}.{name}")
            self.result_table = name
            self.destroy()
        except Exception as e:
            messagebox.showerror("Create Table Error", f"{e}")


# -------------------------------
# .env setup wizard dialogs
# -------------------------------

class EnvSetupDialog(tk.Toplevel):
    """Prompt user to browse for an existing .env or create a new one in the script directory."""
    def __init__(self, master):
        super().__init__(master)
        self.title(".env Setup")
        self.transient(master)
        self.grab_set()
        self.result = False  # set True on success
        self._build()

    def _build(self):
        pad = {"padx": 10, "pady": 8}
        frm = ttk.Frame(self)
        frm.pack(fill="both", expand=True, **pad)

        ttk.Label(frm, text="No .env found next to the script. Choose an option:").pack(anchor="w", pady=(0,8))

        btns = ttk.Frame(frm); btns.pack(fill="x", pady=(0,4))
        ttk.Button(btns, text="Browse for .env…", command=self._browse_env).pack(side="left")
        ttk.Button(btns, text="Create .env…", command=self._create_env_form).pack(side="left", padx=8)
        ttk.Button(btns, text="Cancel", command=self.destroy).pack(side="right")

        self.status_var = tk.StringVar(value="")
        ttk.Label(frm, textvariable=self.status_var, foreground="#555").pack(anchor="w", pady=(8,0))

    def _browse_env(self):
        path = filedialog.askopenfilename(
            title="Select an existing .env",
            filetypes=[("Env files", ".env .env.txt .env.example .txt"), ("All files", "*.*")]
        )
        if not path:
            return
        try:
            dest = env_path_in_script_dir()
            shutil.copyfile(path, dest)
            self.status_var.set(f"Copied {os.path.basename(path)} → {dest}")
            self.result = True
            messagebox.showinfo("Saved", f"Copied to:\n{dest}")
            self.destroy()
        except Exception as e:
            messagebox.showerror("Copy Error", f"{e}")

    def _create_env_form(self):
        CreateEnvForm(self)


class CreateEnvForm(tk.Toplevel):
    """Form to create a .env in the script directory."""
    def __init__(self, master: EnvSetupDialog):
        super().__init__(master)
        self.title("Create .env")
        self.transient(master)
        self.grab_set()
        self.master_dialog = master
        self._build()

    def _build(self):
        pad = {"padx": 10, "pady": 6}
        f = ttk.Frame(self); f.pack(fill="both", expand=True, **pad)

        self.host = tk.StringVar()
        self.port = tk.StringVar(value="5432")
        self.db = tk.StringVar()
        self.user = tk.StringVar()
        self.pwd = tk.StringVar()
        self.ssl = tk.StringVar(value="")
        self.schema = tk.StringVar(value="public")

        row = 0
        def add_row(label, var, show=None):
            nonlocal row
            ttk.Label(f, text=label).grid(row=row, column=0, sticky="e", padx=(0,8), pady=4)
            e = ttk.Entry(f, textvariable=var, width=32, show=show)
            e.grid(row=row, column=1, sticky="w", pady=4)
            row += 1

        add_row("PG_HOST", self.host)
        add_row("PG_PORT", self.port)
        add_row("PG_DATABASE", self.db)
        add_row("PG_USER", self.user)
        add_row("PG_PASSWORD", self.pwd, show="*")
        add_row("PG_SSLMODE (optional)", self.ssl)
        add_row("PG_SCHEMA (optional)", self.schema)

        btns = ttk.Frame(f); btns.grid(row=row, column=0, columnspan=2, sticky="e", pady=(8,0))
        ttk.Button(btns, text="Save", command=self._save).pack(side="right", padx=6)
        ttk.Button(btns, text="Cancel", command=self.destroy).pack(side="right")

    def _save(self):
        if not (self.host.get().strip() and self.db.get().strip() and self.user.get().strip()):
            messagebox.showwarning("Missing fields", "Please fill at least PG_HOST, PG_DATABASE, PG_USER, and PG_PASSWORD.")
            return
        lines = [
            f"PG_HOST={self.host.get().strip()}",
            f"PG_PORT={self.port.get().strip() or '5432'}",
            f"PG_DATABASE={self.db.get().strip()}",
            f"PG_USER={self.user.get().strip()}",
            f"PG_PASSWORD={self.pwd.get()}",
        ]
        if self.ssl.get().strip():
            lines.append(f"PG_SSLMODE={self.ssl.get().strip()}")
        if self.schema.get().strip():
            lines.append(f"PG_SCHEMA={self.schema.get().strip()}")

        dest = env_path_in_script_dir()
        try:
            with open(dest, "w", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
            messagebox.showinfo("Saved", f".env created at:\n{dest}")
            self.master_dialog.result = True
            self.destroy()
            self.master_dialog.destroy()
        except Exception as e:
            messagebox.showerror("Save Error", f"{e}")


# -------------------------------
# Main GUI
# -------------------------------

class CSVLoaderGUI(tk.Tk):
    SEP_LABEL_TO_VAL = {"Auto": "AUTO", "Comma (,)": ",", "Tab (\\t)": "\t", "Pipe (|)": "|"}
    QUOTE_LABEL_TO_VAL = {"Auto": "AUTO", 'Double (")': '"', "Single (')": "'", "None": "NONE"}
    DEFAULT_PLACEHOLDERS = ["NA", "N/A", "#N/A", "NULL", "None"]

    def __init__(self):
        super().__init__()
        self.title("CSV → PostgreSQL Loader")
        self.geometry("1180x980")
        self.minsize(980, 860)

        self.engine: Engine | None = None
        self.csv_path: str | None = None
        self.csv_columns: list[str] = []

        self.schema_var = tk.StringVar(value=os.getenv("PG_SCHEMA", "public"))
        self.table_var = tk.StringVar()
        self.chunksize_var = tk.IntVar(value=50000)
        self.preview_rows_var = tk.IntVar(value=50)

        self.sep_var = tk.StringVar(value="Auto")
        self.quote_var = tk.StringVar(value="Auto")
        self.escape_var = tk.StringVar(value="")
        self.skip_bad_rows_var = tk.BooleanVar(value=False)
        self.write_bad_report_var = tk.BooleanVar(value=True)

        # Hygiene
        self.treat_empty_as_null_var = tk.BooleanVar(value=True)
        self.drop_nulls_in_required_var = tk.BooleanVar(value=True)
        self.write_nulls_report_var = tk.BooleanVar(value=True)
        self.placeholders_as_null_var = tk.BooleanVar(value=False)
        self.custom_placeholders_var = tk.StringVar(value="")

        # Dates
        self.auto_convert_dates_var = tk.BooleanVar(value=True)
        self.date_format_pref_var = tk.StringVar(value="Auto")

        # Perf
        self.turbo_copy_var = tk.BooleanVar(value=True)
        self.use_staging_var = tk.BooleanVar(value=False)
        self.unlogged_staging_var = tk.BooleanVar(value=True)
        self.sync_commit_off_var = tk.BooleanVar(value=True)
        self.bypass_constraints_var = tk.BooleanVar(value=False)  # NEW

        # buffers
        self.bad_lines_buffer = []
        self.bad_report_path = None
        self.nulls_buffer = []
        self.nulls_report_path = None

        self.mapping_widgets: dict[str, ttk.Combobox] = {}
        self.mapping_state: dict[str, str] = {}

        self._progress_start_time = None

        self._build_widgets()
        self._set_status("disconnected", "Disconnected")

    # Status dot
    def _draw_status_dot(self, color: str):
        self.status_dot.delete("all")
        pad = 2
        w = int(self.status_dot["width"])
        h = int(self.status_dot["height"])
        self.status_dot.create_oval(pad, pad, w - pad, h - pad, fill=color, outline="")

    def _set_status(self, state: str, text: str):
        color = {"connected": "#22c55e", "done": "#22c55e",
                 "connecting": "#eab308", "loading": "#eab308"}.get(state, "#ef4444")
        try:
            self._draw_status_dot(color)
            self.status_var.set(text)
        except Exception:
            pass

    # UI
    def _build_widgets(self):
        pad = {"padx": 8, "pady": 6}
        # Connection
        conn = ttk.LabelFrame(self, text="Database Connection")
        conn.pack(fill="x", **pad)
        ttk.Button(conn, text="Connect using .env", command=self.on_connect).pack(side="left", padx=6, pady=6)
        ttk.Label(conn, text="Schema:").pack(side="left", padx=4)
        self.schema_combo = ttk.Combobox(conn, textvariable=self.schema_var, state="readonly", width=22)
        self.schema_combo.pack(side="left", padx=6)
        self.schema_combo.bind("<<ComboboxSelected>>", lambda e: self.refresh_tables())
        ttk.Label(conn, text="Table:").pack(side="left")
        self.table_combo = ttk.Combobox(conn, textvariable=self.table_var, state="readonly", width=36)
        self.table_combo.pack(side="left", padx=6)
        self.table_combo.bind("<<ComboboxSelected>>", lambda e: self.refresh_mapping_area())
        ttk.Button(conn, text="Refresh Tables", command=self.refresh_tables).pack(side="left", padx=6)
        ttk.Button(conn, text="Create Table…", command=self.open_create_table).pack(side="right", padx=6)

        # CSV / RxNorm file section
        filef = ttk.LabelFrame(self, text="CSV / RxNorm Files")
        filef.pack(fill="x", **pad)
        ttk.Button(filef, text="Choose CSV…", command=self.choose_csv).pack(side="left", padx=6)
        ttk.Button(filef, text="Preview CSV Data…", command=self.on_preview).pack(side="left", padx=(0, 6))
        ttk.Button(filef, text="Load RxNorm .RRF directory…",
                   command=self.load_rxnorm_directory).pack(side="left", padx=12)
        self.csv_label = ttk.Label(filef, text="No file selected")
        self.csv_label.pack(side="left", padx=6)

        # Options
        opts = ttk.LabelFrame(self, text="Options")
        opts.pack(fill="x", **pad)
        ttk.Label(opts, text="Chunk size (rows):").pack(side="left")
        ttk.Entry(opts, textvariable=self.chunksize_var, width=10).pack(side="left", padx=6)
        ttk.Label(opts, text="Preview rows:").pack(side="left", padx=(16, 4))
        ttk.Spinbox(opts, from_=5, to=1000000, increment=1000, textvariable=self.preview_rows_var, width=10).pack(side="left", padx=6)
        ttk.Label(opts, text="Delimiter:").pack(side="left", padx=(16, 4))
        self.sep_combo = ttk.Combobox(opts, textvariable=self.sep_var, state="readonly", width=14)
        self.sep_combo["values"] = list(self.SEP_LABEL_TO_VAL.keys()); self.sep_combo.current(0)
        self.sep_combo.pack(side="left", padx=6); self.sep_combo.bind("<<ComboboxSelected>>", lambda e: self.on_csv_option_change())
        ttk.Label(opts, text="Quote char:").pack(side="left", padx=(16, 4))
        self.quote_combo = ttk.Combobox(opts, textvariable=self.quote_var, state="readonly", width=14)
        self.quote_combo["values"] = list(self.QUOTE_LABEL_TO_VAL.keys()); self.quote_combo.current(0)
        self.quote_combo.pack(side="left", padx=6); self.quote_combo.bind("<<ComboboxSelected>>", lambda e: self.on_csv_option_change())
        ttk.Label(opts, text="Escape char:").pack(side="left", padx=(16, 4))
        self.escape_entry = ttk.Entry(opts, textvariable=self.escape_var, width=6)
        self.escape_entry.pack(side="left", padx=6)
        self.escape_entry.bind("<FocusOut>", lambda e: self.on_csv_option_change())
        ttk.Checkbutton(opts, text="Skip bad rows", variable=self.skip_bad_rows_var, command=self.on_csv_option_change).pack(side="left", padx=(16, 6))
        ttk.Checkbutton(opts, text="Write bad rows report", variable=self.write_bad_report_var).pack(side="left", padx=(6, 6))

        # Data hygiene & types (two rows)
        hygiene = ttk.LabelFrame(self, text="Data hygiene & types")
        hygiene.pack(fill="x", **pad)
        grid = ttk.Frame(hygiene); grid.pack(fill="x", padx=6, pady=6)
        self.chk_empty_null = ttk.Checkbutton(grid, text="Treat empty strings as NULL", variable=self.treat_empty_as_null_var)
        self.chk_empty_null.grid(row=0, column=0, sticky="w", padx=4, pady=2)
        self.chk_drop_required = ttk.Checkbutton(grid, text="Drop rows with NULLs in required columns", variable=self.drop_nulls_in_required_var)
        self.chk_drop_required.grid(row=0, column=1, sticky="w", padx=4, pady=2)
        self.chk_nulls_report = ttk.Checkbutton(grid, text="Write NULL rows report", variable=self.write_nulls_report_var)
        self.chk_nulls_report.grid(row=0, column=2, sticky="w", padx=4, pady=2)
        self.chk_auto_dates = ttk.Checkbutton(grid, text="Auto-convert dates", variable=self.auto_convert_dates_var)
        self.chk_auto_dates.grid(row=0, column=3, sticky="w", padx=(16, 4), pady=2)
        ttk.Label(grid, text="Format preference:").grid(row=0, column=4, sticky="e", padx=(8, 4), pady=2)
        self.date_pref_combo = ttk.Combobox(grid, textvariable=self.date_format_pref_var, state="readonly", width=12)
        self.date_pref_combo["values"] = ["Auto", "YYYYMMDD", "YYYY-MM-DD", "MM/DD/YYYY"]; self.date_pref_combo.current(0)
        self.date_pref_combo.grid(row=0, column=5, sticky="w", padx=4, pady=2)

        self.chk_placeholders = ttk.Checkbutton(
            grid,
            text="Treat common placeholders as NULL (NA, N/A, #N/A, NULL, None + custom)",
            variable=self.placeholders_as_null_var,
            command=self.on_csv_option_change
        )
        self.chk_placeholders.grid(row=1, column=0, columnspan=2, sticky="w", padx=4, pady=2)
        ttk.Label(grid, text="Custom placeholders:").grid(row=1, column=2, sticky="e", padx=(8, 4), pady=2)
        self.custom_placeholders_entry = ttk.Entry(grid, textvariable=self.custom_placeholders_var, width=36)
        self.custom_placeholders_entry.grid(row=1, column=3, columnspan=3, sticky="we", padx=4, pady=2)
        self.custom_placeholders_entry.bind("<FocusOut>", lambda e: self.on_csv_option_change())
        for c in range(6):
            grid.columnconfigure(c, weight=1 if c >= 3 else 0)

        # Performance
        perf = ttk.LabelFrame(self, text="Performance")
        perf.pack(fill="x", **pad)
        ttk.Checkbutton(perf, text="Turbo mode (COPY)", variable=self.turbo_copy_var).pack(side="left", padx=6)
        ttk.Checkbutton(perf, text="Use staging table", variable=self.use_staging_var).pack(side="left", padx=6)
        ttk.Checkbutton(perf, text="UNLOGGED staging", variable=self.unlogged_staging_var).pack(side="left", padx=6)
        ttk.Checkbutton(perf, text="synchronous_commit=off during load", variable=self.sync_commit_off_var).pack(side="left", padx=6)
        # NEW: bypass constraints
        ttk.Checkbutton(
            perf,
            text="Bypass constraints during load (unsafe)",
            variable=self.bypass_constraints_var
        ).pack(side="left", padx=12)

        # Mapping
        self.mapping_frame = ttk.LabelFrame(self, text="Column Mapping (Table → CSV)")
        self.mapping_frame.pack(fill="both", expand=True, **pad)

        # Load button + progress + status
        bottom = ttk.Frame(self); bottom.pack(fill="x", **pad)
        self.load_btn = ttk.Button(bottom, text="Load CSV → Table", command=self.on_load, state="disabled")
        self.load_btn.pack(side="left", padx=6)
        self.progress = ttk.Progressbar(bottom, orient="horizontal", mode="determinate")
        self.progress.pack(side="left", fill="x", expand=True, padx=6)
        self.status_var = tk.StringVar(value="Disconnected")
        status_wrap = ttk.Frame(bottom); status_wrap.pack(side="right")
        self.status_dot = tk.Canvas(status_wrap, width=14, height=14, highlightthickness=0)
        self.status_dot.pack(side="left", padx=(0, 4))
        self.status_label = ttk.Label(status_wrap, textvariable=self.status_var, anchor="e")
        self.status_label.pack(side="left")

    # CSV read options
    def _na_values(self):
        vals = []
        if self.placeholders_as_null_var.get():
            vals.extend(self.DEFAULT_PLACEHOLDERS)
            extra = [t.strip() for t in (self.custom_placeholders_var.get() or "").split(",") if t.strip()]
            vals.extend(extra)
        return vals

    def resolve_read_kwargs(self, for_preview: bool = False) -> dict:
        sep_val = self.SEP_LABEL_TO_VAL.get(self.sep_var.get(), "AUTO")
        sep = detect_delimiter(self.csv_path) if (sep_val == "AUTO" and self.csv_path) \
            else (sep_val if sep_val != "AUTO" else ",")
        quote_val = self.QUOTE_LABEL_TO_VAL.get(self.quote_var.get(), "AUTO")
        rk = dict(sep=sep, engine="python", keep_default_na=False)
        navals = self._na_values()
        if navals:
            rk["na_values"] = navals
        if self.skip_bad_rows_var.get():
            rk["on_bad_lines"] = self._bad_line_collector if (self.write_bad_report_var.get() and not for_preview) else "skip"
        esc = (self.escape_var.get() or "").strip()
        if esc:
            rk["escapechar"] = esc
        if quote_val == "NONE":
            rk["quoting"] = csv.QUOTE_NONE
            if "escapechar" not in rk:
                rk["escapechar"] = "\\"
        elif quote_val != "AUTO":
            rk["quotechar"] = quote_val
        return rk

    # Events
    def on_connect(self):
        # Ensure .env exists; if not, launch wizard
        if not os.path.exists(env_path_in_script_dir()):
            dlg = EnvSetupDialog(self)
            self.wait_window(dlg)
            if not dlg.result:
                # user cancelled
                self._set_status("error", "Disconnected")
                return

        try:
            self._set_status("connecting", "Connecting…")
            self.engine = build_engine_from_env()
            with self.engine.connect() as c:
                c.execute(text("SELECT 1"))
            schemas = get_schemas(self.engine)
            self.schema_combo["values"] = schemas
            default = os.getenv("PG_SCHEMA", "public")
            chosen = default if default in schemas else ("public" if "public" in schemas else (schemas[0] if schemas else ""))
            if chosen:
                self.schema_var.set(chosen)
            self._set_status("connected", "Connected")
            self.refresh_tables()
        except Exception as e:
            self.engine = None
            self._set_status("error", "Disconnected")
            messagebox.showerror("Connection Error", f"{e}")

    def refresh_tables(self):
        if not self.engine:
            messagebox.showwarning("Not Connected", "Connect first.")
            return
        schema = (self.schema_var.get() or "").strip() or None
        try:
            tables = get_tables(self.engine, schema)
            self.table_combo["values"] = tables
            if self.table_var.get() not in tables:
                self.table_var.set("")
                self.clear_mapping_area()
        except Exception as e:
            messagebox.showerror("Error", f"Failed to list tables: {e}")

    def open_create_table(self):
        if not self.engine:
            messagebox.showwarning("Not Connected", "Connect first.")
            return
        schema = (self.schema_var.get() or "").strip() or None
        if schema is None:
            messagebox.showwarning("No Schema", "Choose a schema first.")
            return
        csv_kwargs = self.resolve_read_kwargs(for_preview=True)
        dlg = CreateTableDialog(self, self.engine, schema, self.csv_path, csv_kwargs,
                                self.auto_convert_dates_var.get(), self.date_format_pref_var.get(), self.csv_columns)
        self.wait_window(dlg)
        if hasattr(dlg, "result_table"):
            self.refresh_tables()
            self.table_var.set(dlg.result_table)
            self.table_combo.set(dlg.result_table)
            self.refresh_mapping_area()

    def on_csv_option_change(self):
        if not self.csv_path:
            return
        try:
            rk = self.resolve_read_kwargs(for_preview=True)
            df_head = read_csv_header(self.csv_path, **rk)
            self.csv_columns = list(df_head.columns)
            self.refresh_mapping_area()
        except Exception as e:
            messagebox.showerror("CSV Option Error", f"Failed to read CSV with current options: {e}")

    def choose_csv(self):
        path = filedialog.askopenfilename(
            title="Choose delimited file",
            filetypes=[
                ("Delimited files", "*.csv *.tsv *.txt"),
                ("CSV files", "*.csv"),
                ("TSV / text files", "*.tsv *.txt"),
                ("All files", "*.*"),
            ],
        )
        if not path:
            return

        self.csv_path = path
        self.csv_label.config(text=os.path.basename(path))
        try:
            rk = self.resolve_read_kwargs(for_preview=True)
            df_head = read_csv_header(self.csv_path, **rk)
            self.csv_columns = list(df_head.columns)
        except Exception as e:
            messagebox.showerror("CSV Error", f"Could not read CSV header: {e}")
            self.csv_path = None
            self.csv_columns = []
            self.csv_label.config(text="No file selected")
            return

        self.refresh_mapping_area()

    def on_preview(self):
        if not self.csv_path:
            messagebox.showwarning("No CSV", "Choose a CSV file first.")
            return
        try:
            n = max(1, int(self.preview_rows_var.get()))
        except Exception:
            n = 50
            self.preview_rows_var.set(n)
        rk = self.resolve_read_kwargs(for_preview=True)
        try:
            df = pd.read_csv(self.csv_path, nrows=n, dtype_backend="numpy_nullable", **rk)
        except Exception:
            df = pd.read_csv(self.csv_path, nrows=n, **rk)

        win = tk.Toplevel(self)
        win.title(f"Preview: {os.path.basename(self.csv_path)} (first {n} rows)")
        win.geometry("900x480")
        frame = ttk.Frame(win)
        frame.pack(fill="both", expand=True)
        tree = ttk.Treeview(frame, columns=[f"c{i}" for i in range(len(df.columns))], show="headings")
        for i, col in enumerate(df.columns):
            tree.heading(f"c{i}", text=str(col))
            tree.column(f"c{i}", width=160, anchor="w")
        for _, row in df.iterrows():
            values = ["" if pd.isna(x) else str(x) for x in row.tolist()]
            tree.insert("", "end", values=values)
        vsb = ttk.Scrollbar(frame, orient="vertical", command=tree.yview)
        hsb = ttk.Scrollbar(frame, orient="horizontal", command=tree.xview)
        tree.configure(yscrollcommand=vsb.set, xscrollcommand=hsb.set)
        tree.grid(row=0, column=0, sticky="nsew")
        vsb.grid(row=0, column=1, sticky="ns")
        hsb.grid(row=1, column=0, sticky="ew")
        frame.rowconfigure(0, weight=1)
        frame.columnconfigure(0, weight=1)

    def clear_mapping_area(self):
        for w in self.mapping_frame.winfo_children():
            w.destroy()
        self.mapping_widgets.clear()
        self.mapping_state.clear()
        self.load_btn.config(state="disabled")

    def refresh_mapping_area(self):
        self.clear_mapping_area()
        if not (self.engine and self.table_var.get() and self.csv_columns):
            return
        schema = (self.schema_var.get() or "").strip() or None
        table = self.table_var.get().strip()
        col_defs = get_table_columns(self.engine, schema, table)
        if not col_defs:
            messagebox.showwarning("No Columns", f"Could not fetch columns for {(schema or 'public')}.{table}")
            return
        header = ttk.Frame(self.mapping_frame)
        header.pack(fill="x", padx=8, pady=4)
        ttk.Label(header, text="Table Column", width=30).pack(side="left", padx=4)
        ttk.Label(header, text="CSV Column", width=40).pack(side="left", padx=4)
        for coldef in col_defs:
            col = coldef["name"]
            row = ttk.Frame(self.mapping_frame)
            row.pack(fill="x", padx=8, pady=2)
            label_text = col + ("" if coldef.get("nullable", True) else "  (NOT NULL)")
            ttk.Label(row, text=label_text, width=30).pack(side="left", padx=4)
            combo = ttk.Combobox(row, state="readonly", width=38)
            options = [""] + self.csv_columns
            combo["values"] = options
            if col in self.csv_columns:
                combo.set(col)
                self.mapping_state[col] = col
            else:
                combo.set("")
                self.mapping_state[col] = ""
            combo.bind("<<ComboboxSelected>>", lambda e, tc=col, w=combo: self._on_map_change(tc, w))
            combo.pack(side="left", padx=4)
            self.mapping_widgets[col] = combo
        self.load_btn.config(state="normal")

    def _on_map_change(self, table_col, widget):
        self.mapping_state[table_col] = widget.get()

    # bad/null reporting
    def _bad_line_collector(self, bad_line):
        try:
            txt = "".join(bad_line) if isinstance(bad_line, list) else str(bad_line)
            self.bad_lines_buffer.append(txt)
        except Exception:
            self.bad_lines_buffer.append(repr(bad_line))
        return None

    def _write_report(self, path: str, header_lines: list[str], rows: list[str]):
        with open(path, "w", encoding="utf-8") as f:
            for line in header_lines:
                f.write(line.rstrip("\n") + "\n")
            f.write("\n")
            for r in rows:
                if not r.endswith("\n"):
                    r += "\n"
                f.write(r)

    # -------------------------------
    # RxNorm COPY helpers
    # -------------------------------

    def _copy_rxnorm_rrf_file(self, dir_path: str, filename: str, schema: str):
        """
        COPY one RxNorm .RRF file into its target table using Postgres COPY,
        stripping an optional trailing '|' from each line so all rows have
        consistent field counts, and APPENDING rows with no de-duplication.
        """
        import tempfile

        if not self.engine:
            raise RuntimeError("Not connected to database.")

        # Look up target table + column list from RXNORM_SPECS
        table_name, cols = RXNORM_SPECS[filename]
        full_path = os.path.join(dir_path, filename)

        if not os.path.exists(full_path):
            # silently skip if missing
            return

        schema_sql = f'"{schema}"' if schema else "public"
        target_sql = f"{schema_sql}.\"{table_name}\""

        real_cols = cols[:]
        real_cols_sql = ", ".join(real_cols)

        # 1) Pre-clean: strip a single trailing "|" per line (if present)
        tmp_clean = tempfile.NamedTemporaryFile(
            "w+", delete=False, encoding="utf-8", newline=""
        )

        try:
            with open(full_path, "r", encoding="utf-8", newline="") as rf:
                for line in rf:
                    # drop newline(s)
                    line = line.rstrip("\r\n")
                    # strip exactly ONE trailing "|" if present
                    if line.endswith("|"):
                        line = line[:-1]
                    tmp_clean.write(line + "\n")

            tmp_clean.flush()

            # 2) COPY cleaned file directly into the real table (no staging, no dedupe)
            conn_fairy = self.engine.raw_connection()
            dbapi_conn = conn_fairy.connection
            cur = dbapi_conn.cursor()
            try:
                # Optional: speed up
                cur.execute("SET LOCAL synchronous_commit = OFF;")

                # Use CSV with delimiter '|' and a quote char that will never appear
                # in the file (backspace). That way '"' is treated as a normal character.
                copy_sql = (
                    f"COPY {target_sql} ({real_cols_sql}) "
                    "FROM STDIN WITH (FORMAT csv, DELIMITER '|', QUOTE E'\\b', NULL '');"
                )

                with open(tmp_clean.name, "r", encoding="utf-8", newline="") as f:
                    cur.copy_expert(copy_sql, f)

                dbapi_conn.commit()
            finally:
                try:
                    cur.close()
                except Exception:
                    pass
                conn_fairy.close()
        finally:
            try:
                tmp_clean.close()
            except Exception:
                pass
            try:
                os.remove(tmp_clean.name)
            except Exception:
                pass

    def load_rxnorm_directory(self):
        """Prompt for a directory and load all known RxNorm .RRF files via COPY."""
        if not self.engine:
            messagebox.showwarning("Not Connected", "Connect to the database first.")
            return

        schema = (self.schema_var.get() or "").strip() or "public"

        dir_path = filedialog.askdirectory(
            title="Choose RxNorm RRF directory (where RXNCONSO.RRF etc. live)"
        )
        if not dir_path:
            return

        # Confirm
        if not messagebox.askyesno(
            "Load RxNorm",
            f"This will bulk load RxNorm .RRF files into schema '{schema}'.\n\n"
            "Tables will be appended to (existing data will remain).\n\nContinue?"
        ):
            return

        self._set_status("loading", "Loading RxNorm…")
        self.progress["value"] = 0
        self.progress["maximum"] = len(RXNORM_SPECS)

        def worker():
            try:
                count = 0
                for fname in RXNORM_SPECS:
                    full_path = os.path.join(dir_path, fname)
                    if not os.path.exists(full_path):
                        count += 1
                        self.progress.after(0, lambda v=count: self.progress.config(value=v))
                        continue

                    self.status_label.after(
                        0,
                        lambda f=fname: self.status_var.set(f"Loading RxNorm… {f}")
                    )
                    self._copy_rxnorm_rrf_file(dir_path, fname, schema)
                    count += 1
                    self.progress.after(0, lambda v=count: self.progress.config(value=v))

                self.status_label.after(
                    0,
                    lambda: self._set_status("done", "RxNorm load complete")
                )
                messagebox.showinfo(
                    "RxNorm Load",
                    f"Finished loading RxNorm files into schema '{schema}'."
                )
            except Exception as e:
                tb = traceback.format_exc()
                self.status_label.after(0, lambda: self._set_status("error", "Error"))
                messagebox.showerror("RxNorm Load Error", f"{e}\n\n{tb}")

        threading.Thread(target=worker, daemon=True).start()

    # LOAD (generic CSV path)
    def on_load(self):
        if not (self.engine and self.csv_path and self.table_var.get()):
            messagebox.showwarning("Missing Info", "Connect, choose CSV, select table.")
            return
        schema = (self.schema_var.get() or "").strip() or None
        table  = self.table_var.get().strip()
        chunksize = int(self.chunksize_var.get() or 1)
        if chunksize < 1:
            messagebox.showwarning("Invalid Chunk Size", "Chunk size must be at least 1.")
            return
        mapping = dict(self.mapping_state)
        if not any(v for v in mapping.values()):
            messagebox.showwarning("No Columns Mapped", "Map at least one column.")
            return

        # reports
        self.bad_lines_buffer = []; self.bad_report_path = None
        self.nulls_buffer = []; self.nulls_report_path = None
        if self.skip_bad_rows_var.get() and self.write_bad_report_var.get():
            ts = datetime.now().strftime("%Y%m%d-%H%M%S"); base = os.path.splitext(self.csv_path)[0]
            self.bad_report_path = f"{base}.bad.{ts}.txt"
        if self.drop_nulls_in_required_var.get() and self.write_nulls_report_var.get():
            ts = datetime.now().strftime("%Y%m%d-%H%M%S"); base = os.path.splitext(self.csv_path)[0]
            self.nulls_report_path = f"{base}.nulls.{ts}.txt"

        # Preflight sample
        try:
            col_defs = get_table_columns(self.engine, schema, table)
            required_cols = [c["name"] for c in col_defs if not c.get("nullable", True) and c["name"] in mapping]
            sample_rk = self.resolve_read_kwargs(for_preview=True)
            try:
                sample_df = pd.read_csv(self.csv_path, nrows=5000, dtype_backend="numpy_nullable", **sample_rk)
            except Exception:
                sample_df = pd.read_csv(self.csv_path, nrows=5000, **sample_rk)
            sample_df = apply_mapping(sample_df, mapping, [c["name"] for c in col_defs])
            if self.auto_convert_dates_var.get():
                sample_df = coerce_dates(sample_df, col_defs, self.date_format_pref_var.get())
            if self.treat_empty_as_null_var.get():
                sample_df = sample_df.replace(r'^\s*$', pd.NA, regex=True)
            if required_cols:
                null_counts = {c: int(sample_df[c].isna().sum()) for c in required_cols if c in sample_df.columns}
                if null_counts:
                    msg = "Preflight check (first 5000 rows):\n" + "\n".join([f"  - {k}: NULLs={v}" for k, v in null_counts.items()])
                    messagebox.showinfo("Preflight NULLs", msg)
        except Exception:
            pass

        self.load_btn.config(state="disabled")
        self.progress["value"] = 0; self.progress["maximum"] = 100
        self._progress_start_time = time.time()
        self._set_status("loading", "Loading…")

        def worker():
            try:
                rk = self.resolve_read_kwargs(for_preview=False)
                total_rows = count_csv_rows(self.csv_path) or 1

                insp = inspect(self.engine)
                if self.table_var.get().strip() not in insp.get_table_names(schema=schema):
                    raise RuntimeError(f"Table '{table}' not found in schema '{schema or 'public'}'.")

                col_defs = get_table_columns(self.engine, schema, table)
                table_cols_order = [c["name"] for c in col_defs]
                required_cols = [c["name"] for c in col_defs if not c.get("nullable", True)]

                def iter_frames():
                    for df in chunk_iterable_csv(self.csv_path, chunksize, **rk):
                        df = apply_mapping(df, mapping, table_cols_order)
                        if self.auto_convert_dates_var.get():
                            df = coerce_dates(df, col_defs, self.date_format_pref_var.get())
                        if self.treat_empty_as_null_var.get():
                            df = df.replace(r'^\s*$', pd.NA, regex=True)
                        if self.drop_nulls_in_required_var.get():
                            if self.nulls_report_path and required_cols:
                                mask = pd.Series(False, index=df.index)
                                for c in required_cols:
                                    if c in df.columns:
                                        mask = mask | df[c].isna()
                                dropped = df[mask]
                                if not dropped.empty:
                                    self.nulls_buffer.extend(dropped.to_csv(index=False).splitlines()[1:])
                            subset = [c for c in required_cols if c in df.columns]
                            if subset:
                                df = df.dropna(subset=subset)
                        yield df

                def on_progress(done, total):
                    percent = int(done / total * 100) if total > 0 else 0
                    elapsed = max(0.001, time.time() - self._progress_start_time)
                    rate = done / elapsed
                    remaining = max(0, total - done)
                    eta_sec = remaining / rate if rate > 0 else None
                    eta_txt = fmt_hms(eta_sec)
                    self.progress.after(0, lambda: self.progress.config(value=percent))
                    self.status_label.after(0, lambda: self.status_var.set(f"Loading… {percent}% — ETA {eta_txt}"))

                ensure_schema_exists(self.engine, schema)

                if self.turbo_copy_var.get():
                    # Turbo COPY path
                    copy_chunks_via_copy(
                        self.engine, iter_frames(), schema, table, table_cols_order,
                        on_progress=on_progress, total_rows=total_rows,
                        sep=",", quotechar='"', escapechar=rk.get("escapechar", "\\"), quoting=csv.QUOTE_MINIMAL,
                        use_staging=self.use_staging_var.get(),
                        unlogged=self.unlogged_staging_var.get(),
                        sync_commit_off=self.sync_commit_off_var.get(),
                        bypass_constraints=self.bypass_constraints_var.get(),  # NEW
                    )
                else:
                    # Non-turbo path: one transaction so SET LOCAL applies to all chunks.
                    with self.engine.begin() as conn:
                        if self.sync_commit_off_var.get():
                            conn.execute(text("SET LOCAL synchronous_commit = OFF;"))
                        if self.bypass_constraints_var.get():
                            conn.execute(text("SET LOCAL session_replication_role = 'replica'"))

                        inserted = 0
                        for df in iter_frames():
                            if df.empty:
                                continue
                            df.to_sql(
                                name=table,
                                con=conn,  # use this transaction/connection
                                schema=schema if schema else None,
                                if_exists="append",
                                index=False,
                                method="multi"
                            )
                            inserted += len(df)
                            on_progress(min(inserted, total_rows), total_rows)

                if self.bad_report_path and self.bad_lines_buffer:
                    self._write_report(self.bad_report_path,
                                       ["# Malformed CSV rows skipped during load",
                                        f"# Source: {self.csv_path}", f"# Read options: {rk}"],
                                       self.bad_lines_buffer)
                if self.nulls_report_path and self.nulls_buffer:
                    self._write_report(self.nulls_report_path,
                                       ["# Rows dropped because required columns contained NULL",
                                        f"# Source: {self.csv_path}",
                                        f"# Table: {(schema or 'public')}.{table}",
                                        f"# Read options: {rk}"],
                                       self.nulls_buffer)

                extra = []
                if self.bad_report_path:
                    extra.append(f"bad rows: {len(self.bad_lines_buffer)} → {self.bad_report_path}")
                if self.nulls_report_path:
                    extra.append(f"NULL rows: {len(self.nulls_buffer)} → {self.nulls_report_path}")
                done_msg = "Done" + ((" (" + ", ".join(extra) + ")") if extra else "")
                self.status_label.after(0, lambda: self._set_status("done", done_msg))
                messagebox.showinfo("Success", f"Loaded CSV into {(schema or 'public')}.{table}"
                                     + (("\n" + "\n".join(extra)) if extra else ""))

            except Exception as e:
                tb = traceback.format_exc()
                self.status_label.after(0, lambda: self._set_status("error", "Error"))
                messagebox.showerror("Load Error", f"{e}\n\n{tb}")
            finally:
                self.load_btn.after(0, lambda: self.load_btn.config(state="normal"))

        threading.Thread(target=worker, daemon=True).start()


def main():
    app = CSVLoaderGUI()
    app.mainloop()


if __name__ == "__main__":
    main()
