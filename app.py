import asyncio
from collections import defaultdict
import threading
from datetime import date, datetime
import json
import logging
import os
import re
import shutil
import sys
import tempfile
import uuid
import unicodedata
from urllib.parse import quote, unquote, urlsplit

import aiofiles
from fastapi import FastAPI, File, Query, Request, UploadFile, Form, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import JSONResponse as StarletteJSONResponse
from openpyxl import load_workbook
import sqlite3

# ────────────── CONFIGURATION DU LOGGING ──────────────
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# ────────────── APPLICATION ──────────────
app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)
app.mount("/static", StaticFiles(directory="static"), name="static")

# ────────────── CONSTANTES ──────────────
MAX_TOTAL_UPLOAD_SIZE = int(os.environ.get("MAX_TOTAL_UPLOAD_SIZE", 1024 * 1024 * 1024))
MAX_SINGLE_FILE_SIZE  = int(os.environ.get("MAX_SINGLE_FILE_SIZE",  500  * 1024 * 1024))
CHUNK_SIZE            = int(os.environ.get("CHUNK_SIZE",             8192))

# ────────────── MIDDLEWARE TAILLE ──────────────
class SizeCheckMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        content_length = request.headers.get("content-length")
        if content_length and int(content_length) > MAX_TOTAL_UPLOAD_SIZE:
            return StarletteJSONResponse(
                status_code=413,
                content={"detail": f"Fichiers trop volumineux. Limite : {format_size(MAX_TOTAL_UPLOAD_SIZE)}."}
            )
        return await call_next(request)

app.add_middleware(SizeCheckMiddleware)

# ────────────── UTILITAIRES ──────────────
def format_size(bytes_size: int) -> str:
    if bytes_size < 1024:
        return f"{bytes_size} octets"
    elif bytes_size < 1024 ** 2:
        return f"{bytes_size / 1024:.1f} Ko"
    elif bytes_size < 1024 ** 3:
        return f"{bytes_size / 1024 ** 2:.1f} Mo"
    else:
        return f"{bytes_size / 1024 ** 3:.2f} Go"

# ────────────── DATABASE (SQLite) ──────────────
DB_PATH  = os.path.join(os.getcwd(), "data.db")
DATA_DIR = os.path.join(os.getcwd(), "data")
os.makedirs(DATA_DIR, exist_ok=True)

_db_lock = threading.Lock()

def db_get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn

def init_db() -> None:
    conn = db_get_conn()
    c = conn.cursor()
    try:
        # ── imported_files ──────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS imported_files (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                filename    TEXT UNIQUE,
                role        TEXT,
                imported_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        # ── factures ────────────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS factures (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                facture_number TEXT,
                facture_date   TEXT,
                cam            TEXT,
                site           TEXT,
                client_code    TEXT,
                reference      TEXT,
                total_ht       REAL,
                total_tva      REAL,
                timbre_fiscal  REAL,
                total_ttc      REAL,
                source_file    TEXT,
                UNIQUE(facture_number, cam)
            )
        ''')

        # ── facture_lignes ──────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS facture_lignes (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                facture_id   INTEGER,
                article_code TEXT,
                article_name TEXT,
                quantity     REAL,
                price        REAL,
                amount       REAL,
                FOREIGN KEY(facture_id) REFERENCES factures(id)
            )
        ''')

        # ── articles ────────────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS articles (
                code       TEXT PRIMARY KEY,
                name       TEXT,
                famille    TEXT,
                prix_vente REAL
            )
        ''')

        # ── etatmarge ───────────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS etatmarge (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                article_code TEXT,
                marge        REAL,
                date         TEXT
            )
        ''')

        # ── clients ────────────────────────────────────────────────────
        c.execute('''
            CREATE TABLE IF NOT EXISTS clients (
                clf         TEXT PRIMARY KEY,
                name        TEXT,
                adresse     TEXT,
                latitude    REAL,
                longitude   REAL,
                cam         TEXT,
                source_file TEXT
            )
        ''')

        # ── index ───────────────────────────────────────────────────────
        c.execute('CREATE INDEX IF NOT EXISTS idx_factures_cam    ON factures(cam)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_factures_date   ON factures(facture_date)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_clients_coords  ON clients(latitude, longitude)')
        c.execute('CREATE INDEX IF NOT EXISTS idx_clients_name    ON clients(name)')

        conn.commit()
        logger.info("Base de données initialisée.")
    finally:
        conn.close()

def migrate_factures_table() -> None:
    conn = db_get_conn()
    c = conn.cursor()
    try:
        c.execute("PRAGMA table_info(factures)")
        existing = {row[1] for row in c.fetchall()}
        new_cols = {
            "total_ht":      "REAL",
            "total_tva":     "REAL",
            "timbre_fiscal": "REAL",
        }
        for col, col_type in new_cols.items():
            if col not in existing:
                c.execute(f"ALTER TABLE factures ADD COLUMN {col} {col_type}")
                logger.info(f"Migration : colonne '{col}' ajoutée à factures.")
        conn.commit()
    except Exception as e:
        logger.error(f"Erreur migration factures : {e}")
    finally:
        conn.close()

init_db()
migrate_factures_table()

# ────────────── FONCTIONS D'ACCÈS DB ──────────────

def db_insert_article(code: str, name: str, famille: str, prix_vente: float) -> None:
    with _db_lock:
        conn = db_get_conn()
        try:
            conn.execute('''
                INSERT OR REPLACE INTO articles (code, name, famille, prix_vente)
                VALUES (?, ?, ?, ?)
            ''', (code, name, famille, prix_vente))
            conn.commit()
        except Exception as e:
            logger.error(f"Erreur insertion article : {e}")
        finally:
            conn.close()

def db_insert_etatmarge(article_code: str, marge: float, date_str: str) -> None:
    with _db_lock:
        conn = db_get_conn()
        try:
            conn.execute('''
                INSERT INTO etatmarge (article_code, marge, date)
                VALUES (?, ?, ?)
            ''', (article_code, marge, date_str))
            conn.commit()
        except Exception as e:
            logger.error(f"Erreur insertion etatmarge : {e}")
        finally:
            conn.close()

def db_mark_file_imported(filename: str, role: str) -> None:
    with _db_lock:
        conn = db_get_conn()
        try:
            conn.execute(
                'INSERT OR IGNORE INTO imported_files (filename, role) VALUES (?, ?)',
                (filename, role)
            )
            conn.commit()
        except Exception as e:
            logger.error(f"Erreur marquage fichier importé : {e}")
        finally:
            conn.close()

def db_get_imported_files() -> list[str]:
    conn = db_get_conn()
    try:
        c = conn.execute('SELECT filename FROM imported_files')
        return [row[0] for row in c.fetchall()]
    finally:
        conn.close()

def db_get_factures_for_cam(cam: str, start_date: str, end_date: str) -> list[dict]:
    conn = db_get_conn()
    conn.row_factory = sqlite3.Row
    try:
        c = conn.execute('''
            SELECT id, facture_number, facture_date, client_code, reference,
                   total_ht, total_tva, timbre_fiscal, total_ttc, source_file
            FROM factures
            WHERE cam = ? AND facture_date >= ? AND facture_date <= ?
            ORDER BY facture_date DESC
        ''', (cam, start_date, end_date))
        return [dict(row) for row in c.fetchall()]
    finally:
        conn.close()

def db_get_facture_lignes(facture_ids: list[int]) -> list[dict]:
    if not facture_ids:
        return []
    validated = [int(fid) for fid in facture_ids]
    placeholders = ','.join('?' * len(validated))
    conn = db_get_conn()
    conn.row_factory = sqlite3.Row
    try:
        c = conn.execute(f'''
            SELECT fl.facture_id, fl.article_code, fl.article_name,
                   fl.quantity, fl.price, fl.amount,
                   COALESCE(a.name, fl.article_name) AS article_name
            FROM facture_lignes fl
            LEFT JOIN articles a ON fl.article_code = a.code
            WHERE fl.facture_id IN ({placeholders})
        ''', validated)
        return [dict(row) for row in c.fetchall()]
    finally:
        conn.close()

def db_get_article_lookup() -> dict[str, str]:
    conn = db_get_conn()
    try:
        c = conn.execute('SELECT code, name FROM articles')
        return {row[0]: row[1] for row in c.fetchall()}
    finally:
        conn.close()

def db_get_etatmarge_lookup() -> dict[str, float]:
    conn = db_get_conn()
    try:
        c = conn.execute('SELECT article_code, marge FROM etatmarge')
        return {row[0]: row[1] for row in c.fetchall()}
    finally:
        conn.close()

def db_get_facture_coverage() -> tuple[str | None, str | None]:
    conn = db_get_conn()
    try:
        c = conn.execute('SELECT MIN(facture_date), MAX(facture_date) FROM factures')
        row = c.fetchone()
        return (row[0], row[1]) if row else (None, None)
    finally:
        conn.close()

def db_count_factures() -> int:
    conn = db_get_conn()
    try:
        return conn.execute('SELECT COUNT(*) FROM factures').fetchone()[0]
    finally:
        conn.close()

def db_count_articles() -> int:
    conn = db_get_conn()
    try:
        return conn.execute('SELECT COUNT(*) FROM articles').fetchone()[0]
    finally:
        conn.close()

def db_count_imported_files() -> int:
    conn = db_get_conn()
    try:
        return conn.execute('SELECT COUNT(*) FROM imported_files').fetchone()[0]
    finally:
        conn.close()

def db_count_etatmarge() -> int:
    conn = db_get_conn()
    try:
        return conn.execute('SELECT COUNT(*) FROM etatmarge').fetchone()[0]
    finally:
        conn.close()

def db_count_clients() -> int:
    conn = db_get_conn()
    try:
        return conn.execute('SELECT COUNT(*) FROM clients').fetchone()[0]
    finally:
        conn.close()

# ────────────── FONCTIONS DE PARSING ──────────────

def normalize_token(value: str) -> str:
    normalized = unicodedata.normalize("NFKD", value or "")
    return "".join(ch for ch in normalized if not unicodedata.combining(ch)).casefold()

def parse_reglement_date(value: str | None) -> date | None:
    if value is None:
        return None
    value = value.strip()
    if not re.fullmatch(r"\d{8}", value):
        return None
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except ValueError:
        return None

def parse_article_lines(text: str) -> dict[str, str]:
    articles: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(";")]
        if len(parts) < 2 or not parts[0]:
            continue
        articles[parts[0]] = parts[1] or parts[0]
    return articles

def parse_facture_lines(text: str, article_lookup: dict[str, str] | None = None) -> list[dict]:
    lookup = article_lookup or {}
    results = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split(";")]
        if len(parts) < 15:
            continue
        try:
            facture_number  = parts[0]
            reference       = parts[1]
            facture_date    = parse_reglement_date(parts[2])
            document_type   = parts[3]
            raw_site        = parts[4]
            cam_value       = parts[5]
            client_code     = parts[6]
            article_code    = parts[7]
            unit            = parts[8]
            quantity        = float(parts[10].replace(",", ".")) if parts[10] else 0.0
            unit_price_ht   = float(parts[11].replace(",", ".")) if parts[11] else 0.0
            amount_ht       = float(parts[13].replace(",", ".")) if parts[13] else 0.0
        except (ValueError, IndexError):
            continue

        cam_match = re.search(r"(CAM\d+)", cam_value) or re.search(r"(CAM\d+)", reference)
        cam  = cam_match.group(1) if cam_match else None
        site = "Inconnu"  # on ne gère pas les sites dans cette version

        results.append({
            "facture_number":   facture_number,
            "reference":        reference,
            "facture_date":     facture_date,
            "facture_date_iso": facture_date.isoformat() if facture_date else None,
            "document_type":    document_type,
            "raw_site":         raw_site,
            "site":             site,
            "cam":              cam,
            "client_code":      client_code,
            "article_code":     article_code,
            "article_name":     lookup.get(article_code, article_code),
            "unit":             unit,
            "quantity":         quantity,
            "unit_price_ht":    unit_price_ht,
            "amount_ht":        amount_ht,
            "raw":              line,
        })
    return results

def load_etatmarge_lookup(path: str) -> tuple[dict[str, float], list[str]]:
    if not path or not os.path.exists(path):
        return {}, []
    filename = os.path.basename(path)
    _, ext = os.path.splitext(path)
    ext = ext.casefold()
    warnings_out: list[str] = []
    lookup: dict[str, float] = {}

    def _extract_rows(rows: list) -> dict[str, float]:
        result: dict[str, float] = {}
        start_row = 0
        for i, row in enumerate(rows):
            if not row:
                continue
            first = str(row[0]).strip().upper() if row[0] is not None else ""
            if first in ("FOURNISSEUR", "SINDBAD"):
                start_row = i + 1
                break
        for row in rows[start_row:]:
            if not row or len(row) <= 15:
                continue
            article = str(row[2]).strip() if row[2] is not None else ""
            if not article or article in ("Article", "Désignation Article"):
                continue
            tva_val = row[15]
            if tva_val is not None:
                try:
                    tva = float(tva_val)
                    if tva > 0:
                        result[article.upper()] = tva
                except (ValueError, TypeError):
                    pass
        return result

    try:
        try:
            import pandas as pd
            df = pd.read_excel(path, header=None, engine=None)
            rows = [list(r) for r in df.itertuples(index=False, name=None)]
            lookup = _extract_rows(rows)
        except ImportError:
            if ext in {".xlsx", ".xlsm"}:
                wb = load_workbook(path, read_only=True, data_only=True)
                rows = list(wb.active.iter_rows(values_only=True))
                wb.close()
                lookup = _extract_rows(rows)
            elif ext == ".xls":
                try:
                    import xlrd
                    wb   = xlrd.open_workbook(path, ignore_workbook_corruption=True)
                    sh   = wb.sheet_by_index(0)
                    rows = [[sh.cell_value(r, c) for c in range(sh.ncols)] for r in range(sh.nrows)]
                    lookup = _extract_rows(rows)
                except ImportError:
                    return {}, [f"{filename} : installez xlrd ou pandas pour lire les .xls"]
            else:
                return {}, warnings_out
        if not lookup:
            warnings_out.append(f"{filename} : aucune donnée TVA valide trouvée.")
        return lookup, warnings_out
    except Exception as exc:
        return {}, [f"{filename} : erreur de lecture — {exc.__class__.__name__}: {exc}"]

# ────────────── PARSING CLIENTS (CORRIGÉ) ──────────────

def parse_client_line(line: str) -> dict | None:
    parts = line.split(';')
    # Au minimum, il faut 19 champs pour avoir les coordonnées (indices 17 et 18)
    if len(parts) < 19:
        return None
    clf = parts[0].strip()
    if not clf:
        return None

    # Nom : index 8
    name = parts[8].strip() if len(parts) > 8 else ''

    # Adresse : on combine les champs 15 et 16 (route et localité) pour avoir une adresse complète
    adresse = ''
    if len(parts) > 15:
        adresse = parts[15].strip()
    if len(parts) > 16 and parts[16].strip():
        adresse += ' ' + parts[16].strip()

    # CAM : index 13 (ex: CAM49)
    cam = parts[13].strip() if len(parts) > 13 else ''

    # Latitude : index 17, Longitude : index 18
    lat_str = parts[17].strip().replace(',', '.') if len(parts) > 17 else ''
    lon_str = parts[18].strip().replace(',', '.') if len(parts) > 18 else ''

    latitude = None
    longitude = None
    try:
        if lat_str:
            latitude = float(lat_str)
    except ValueError:
        pass
    try:
        if lon_str:
            longitude = float(lon_str)
    except ValueError:
        pass

    return {
        'clf': clf,
        'name': name,
        'adresse': adresse,
        'latitude': latitude,
        'longitude': longitude,
        'cam': cam
    }

def process_client_file(content: str, filename: str) -> None:
    conn = db_get_conn()
    count = 0
    try:
        conn.execute("BEGIN")
        for line in content.splitlines():
            line = line.strip()
            if not line:
                continue
            data = parse_client_line(line)
            if data:
                conn.execute('''
                    INSERT OR REPLACE INTO clients (clf, name, adresse, latitude, longitude, cam, source_file)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                ''', (data['clf'], data['name'], data['adresse'], data['latitude'], data['longitude'], data['cam'], filename))
                count += 1
        conn.commit()
        logger.info(f"[{filename}] {count} clients importés.")
    except Exception as e:
        conn.rollback()
        logger.error(f"Erreur import clients: {e}")
        raise
    finally:
        conn.close()
    db_mark_file_imported(filename, "client")

def process_article_file(content: str, filename: str) -> None:
    articles = parse_article_lines(content)
    for code, name in articles.items():
        db_insert_article(code, name, "", 0.0)
    db_mark_file_imported(filename, "article")
    logger.info(f"[{filename}] {len(articles)} articles insérés.")

def process_facture_file(content: str, filename: str, article_lookup: dict[str, str], etatmarge_lookup: dict[str, float]) -> None:
    rows = parse_facture_lines(content, article_lookup)
    logger.info(f"[{filename}] {len(rows)} lignes facture parsées.")

    factures_dict: dict[str, dict] = {}
    for row in rows:
        fnum = row["facture_number"]
        if fnum not in factures_dict:
            factures_dict[fnum] = {
                "facture_number": fnum,
                "facture_date":   row["facture_date"],
                "cam":            row["cam"],
                "site":           row["site"],
                "client_code":    row["client_code"],
                "reference":      row["reference"],
                "lignes":         [],
            }
        factures_dict[fnum]["lignes"].append(row)

    TIMBRE = 1.0
    for fdata in factures_dict.values():
        total_ht = total_tva = 0.0
        for ligne in fdata["lignes"]:
            ht   = ligne["amount_ht"]
            rate = etatmarge_lookup.get(ligne["article_code"].strip().upper(), 0.0)
            tva  = ht * rate / 100.0 if rate else 0.0
            ligne["tva_rate"]   = rate
            ligne["tva_amount"] = tva
            ligne["ligne_ttc"]  = ht + tva
            total_ht  += ht
            total_tva += tva
        fdata["total_ht"]      = total_ht
        fdata["total_tva"]     = total_tva
        fdata["timbre_fiscal"] = TIMBRE
        fdata["total_ttc"]     = total_ht + total_tva + TIMBRE

    with _db_lock:
        conn = db_get_conn()
        try:
            conn.execute("BEGIN")
            facture_ids: dict[str, int] = {}

            for fdata in factures_dict.values():
                fnum  = fdata["facture_number"]
                fdate = fdata["facture_date"].isoformat() if fdata["facture_date"] else None
                conn.execute('''
                    INSERT OR IGNORE INTO factures
                        (facture_number, facture_date, cam, site, client_code,
                         reference, total_ht, total_tva, timbre_fiscal, total_ttc, source_file)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ''', (
                    fnum, fdate,
                    fdata["cam"], fdata["site"], fdata["client_code"], fdata["reference"],
                    fdata["total_ht"], fdata["total_tva"], fdata["timbre_fiscal"],
                    fdata["total_ttc"], filename,
                ))
                row = conn.execute(
                    'SELECT id FROM factures WHERE facture_number = ? AND cam = ?',
                    (fnum, fdata["cam"])
                ).fetchone()
                if row:
                    facture_ids[fnum] = row[0]

            lignes_values = [
                (
                    facture_ids[fnum],
                    ligne["article_code"],
                    ligne["article_name"],
                    ligne["quantity"],
                    ligne["unit_price_ht"],
                    ligne["amount_ht"],
                )
                for fnum, fdata in factures_dict.items()
                for ligne in fdata["lignes"]
                if fnum in facture_ids
            ]

            if lignes_values:
                conn.executemany('''
                    INSERT INTO facture_lignes
                        (facture_id, article_code, article_name, quantity, price, amount)
                    VALUES (?, ?, ?, ?, ?, ?)
                ''', lignes_values)

            conn.commit()
            logger.info(
                f"[{filename}] {len(factures_dict)} factures, "
                f"{len(lignes_values)} lignes insérées."
            )
        except Exception as e:
            conn.rollback()
            logger.error(f"[{filename}] Erreur insertion factures : {e}")
            raise
        finally:
            conn.close()

    db_mark_file_imported(filename, "facture")

def import_etatmarge_from_file(file_path: str, filename: str) -> None:
    lookup, warnings = load_etatmarge_lookup(file_path)
    now = datetime.now().isoformat()
    for code, tva in lookup.items():
        db_insert_etatmarge(code, tva, now)
    db_mark_file_imported(filename, "etatmarge")
    if warnings:
        logger.warning(f"[{filename}] Import etatmarge : {warnings}")
    else:
        logger.info(f"[{filename}] {len(lookup)} taux TVA insérés.")

# ────────────── STOCKAGE DES TÂCHES ──────────────
_task_lock    = threading.Lock()
task_status:    dict[str, dict] = {}
upload_sessions: dict[str, str] = {}

def _set_task(task_id: str, value: dict) -> None:
    with _task_lock:
        task_status[task_id] = value

def _get_task(task_id: str) -> dict | None:
    with _task_lock:
        return task_status.get(task_id)

# ────────────── TÂCHE DE FOND UPLOAD CHUNKED ──────────────
def process_uploaded_file(
    task_id: str,
    session_dir: str,
    filename: str,
    total_chunks: int,
    session_id: str | None = None,
    role: str | None = None,
) -> None:
    try:
        assembled_path = os.path.join(session_dir, filename)
        with open(assembled_path, "wb") as out:
            for i in range(total_chunks):
                part = os.path.join(session_dir, f"chunk_{i:04d}")
                with open(part, "rb") as pf:
                    out.write(pf.read())

        with open(assembled_path, "r", encoding="utf-8", errors="ignore") as fh:
            text = fh.read()

        if role is None and session_id:
            with _task_lock:
                role = upload_sessions.get(f"{session_id}_role")

        if not role:
            if "facture" in filename.lower():
                role = "history_facture"
            elif "article" in filename.lower():
                role = "article"
            elif "client" in filename.lower():
                role = "client"
            else:
                role = "current_facture"

        article_lookup   = db_get_article_lookup()
        etatmarge_lookup = db_get_etatmarge_lookup()

        if role in ("current_facture", "history_facture"):
            process_facture_file(text, filename, article_lookup, etatmarge_lookup)
            dest_dir = os.path.join(DATA_DIR, "Factures")
        elif role == "article":
            process_article_file(text, filename)
            dest_dir = os.path.join(DATA_DIR, "Articles")
        elif role == "etatmarge":
            dest_dir = os.path.join(DATA_DIR, "EtatMarge")
        elif role == "client":
            process_client_file(text, filename)
            dest_dir = os.path.join(DATA_DIR, "Clients")
        else:
            process_facture_file(text, filename, article_lookup, etatmarge_lookup)
            dest_dir = os.path.join(DATA_DIR, "Factures")

        os.makedirs(dest_dir, exist_ok=True)
        shutil.copy(assembled_path, os.path.join(dest_dir, filename))

        _set_task(task_id, {"status": "completed", "filename": filename})
        logger.info(f"Tâche {task_id} terminée pour {filename} (rôle={role}).")
    except Exception as e:
        logger.error(f"Tâche {task_id} échouée pour {filename} : {e}", exc_info=True)
        _set_task(task_id, {"status": "failed", "error": str(e), "filename": filename})
    finally:
        shutil.rmtree(session_dir, ignore_errors=True)
        if session_id:
            with _task_lock:
                upload_sessions.pop(session_id, None)
                upload_sessions.pop(f"{session_id}_role", None)

# ────────────── UTILITAIRES STATUT ──────────────
def get_source_status_dict() -> dict:
    imported_count  = db_count_imported_files()
    fact_count      = db_count_factures()
    art_count       = db_count_articles()
    etatmarge_count = db_count_etatmarge()
    client_count    = db_count_clients()
    fcov_start, fcov_end = db_get_facture_coverage()

    return {
        "loaded":                  imported_count > 0,
        "source_mode":             "uploaded_folder" if imported_count > 0 else "none",
        "article_found":           art_count > 0,
        "etatmarge_found":         etatmarge_count > 0,
        "facture_found":           fact_count > 0,
        "factures_found":          fact_count > 0,
        "client_found":            client_count > 0,
        "facture_history_file_count": fact_count,
        "source_file_count":       imported_count,
        "facture_coverage_start":  fcov_start,
        "facture_coverage_end":    fcov_end,
        "uploaded_root_name":      "Fichiers Sources",
        "warnings":                [],
        "etatmarge_warnings":      [],
        "etatmarge_lookup_size":   etatmarge_count,
        "history_file_count":      imported_count,
        "facture_source_file_count": fact_count,
        "imported_files":          db_get_imported_files(),
        "imported_files_count":    imported_count,
    }

def build_import_results(status: dict) -> list[dict]:
    files = status.get("imported_files", [])
    normalized = {os.path.splitext(f)[0].upper() for f in files}
    facture_history = [f for f in files if f.endswith(".txt") and "facture" in f.lower()]

    def _entry(key, label, required, present, file_val, message):
        kind = "ok" if present else ("err" if required else "warn")
        return {
            "key": key, "label": label, "required": required,
            "status": "ok" if present else ("missing" if required else "optional"),
            "kind": kind, "file": file_val, "message": message,
        }

    return [
        _entry("article", "ARTICLE", True,
               "ARTICLE" in normalized, "ARTICLE",
               "Fichier chargé." if "ARTICLE" in normalized else "Fichier requis introuvable."),
        _entry("etatmarge", "etatmarge", False,
               "ETATMARGE" in normalized, None,
               "Fichier chargé." if "ETATMARGE" in normalized else "Fichier optionnel non fourni."),
        _entry("facture", "FACTURE", True,
               "FACTURE" in normalized, "FACTURE",
               "Fichier chargé." if "FACTURE" in normalized else "Fichier requis introuvable."),
        _entry("history_factures", "Factures (historique)", True,
               bool(facture_history), None,
               f"{len(facture_history)} fichier(s) facture chargé(s)."),
        _entry("client", "CLIENT", True,
               "CLIENT" in normalized, "CLIENT",
               "Fichier chargé." if "CLIENT" in normalized else "Fichier requis introuvable."),
    ]

# ────────────── ROUTES ──────────────

@app.get("/", response_class=HTMLResponse)
async def index():
    with open("static/index.html", encoding="utf-8") as fh:
        return fh.read()

@app.get("/api/status")
async def source_status():
    return JSONResponse(get_source_status_dict())

@app.post("/api/import-commit")
async def import_commit():
    status = get_source_status_dict()
    status["import_results"] = build_import_results(status)
    status["imported_files"] = db_get_imported_files()
    return JSONResponse(status)

@app.post("/api/forget-file")
async def forget_file(data: dict):
    filename = data.get("filename")
    if not filename:
        return JSONResponse({"detail": "Nom de fichier manquant."}, status_code=400)
    with _db_lock:
        conn = db_get_conn()
        try:
            conn.execute("DELETE FROM imported_files WHERE filename = ?", (filename,))
            conn.commit()
            logger.info(f"Fichier supprimé de imported_files : {filename}")
            return JSONResponse({"ok": True, "filename": filename})
        except Exception as e:
            logger.error(f"Erreur forget-file : {e}")
            return JSONResponse({"detail": str(e)}, status_code=500)
        finally:
            conn.close()

@app.get("/api/imported-files")
async def get_imported_files():
    return JSONResponse({"imported_files": db_get_imported_files()})

VALID_ROLES = {
    "current_facture",   "history_facture",
    "article",           "etatmarge",
    "client",
}

ROLE_LOGICAL_NAME = {
    "article":           "ARTICLE",
    "current_facture":   "FACTURE",
    "etatmarge":         "etatmarge",
    "client":            "CLIENT",
}

@app.post("/api/import-file")
async def import_single_file(
    file: UploadFile = File(...),
    role: str        = Form(...),  # <-- CORRIGÉ : Form au lieu de Query
):
    if role not in VALID_ROLES:
        logger.error(f"Rôle invalide reçu: {role}")
        return JSONResponse({"detail": f"Rôle inconnu : {role}"}, status_code=400)

    safe_filename = ROLE_LOGICAL_NAME.get(role, file.filename or "unknown")

    try:
        content = await file.read()
        logger.info(f"Import {safe_filename} (rôle={role}, taille={len(content)} o)")

        if role in ("etatmarge",):
            suffix = os.path.splitext(file.filename or "")[1] or ".xlsx"
            with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
                tmp.write(content)
                tmp_path = tmp.name
            try:
                import_etatmarge_from_file(tmp_path, safe_filename)
            finally:
                os.unlink(tmp_path)
        else:
            text = content.decode("utf-8", errors="ignore")
            if role in ("current_facture", "history_facture"):
                process_facture_file(
                    text, safe_filename,
                    db_get_article_lookup(),
                    db_get_etatmarge_lookup(),
                )
            elif role == "article":
                process_article_file(text, safe_filename)
            elif role == "client":
                process_client_file(text, safe_filename)

        return JSONResponse({"ok": True, "role": role, "file": safe_filename, "size": len(content)})

    except Exception as e:
        logger.error(f"Erreur import {file.filename} : {e}", exc_info=True)
        return JSONResponse({"detail": f"Erreur interne : {e}"}, status_code=500)

@app.post("/api/upload-chunked")
async def upload_chunked(
    session_id:   str          = Form(...),
    chunk_index:  int          = Form(...),
    total_chunks: int          = Form(...),
    filename:     str          = Form(...),
    file:         UploadFile   = File(...),
    role:         str          = Form(...),
    background_tasks: BackgroundTasks = None,
):
    try:
        with _task_lock:
            session_dir = upload_sessions.get(session_id)
            if not session_dir or not os.path.isdir(session_dir):
                session_dir = tempfile.mkdtemp(prefix=f"chunk_{session_id}_")
                upload_sessions[session_id] = session_dir
                upload_sessions[f"{session_id}_role"] = role

        chunk_path = os.path.join(session_dir, f"chunk_{chunk_index:04d}")
        content    = await file.read()
        with open(chunk_path, "wb") as fh:
            fh.write(content)

        received = len([n for n in os.listdir(session_dir) if n.startswith("chunk_")])
        if received < total_chunks:
            return JSONResponse({"status": "receiving", "received": received, "total": total_chunks})

        task_id = str(uuid.uuid4())
        _set_task(task_id, {"status": "processing", "filename": filename})
        background_tasks.add_task(
            process_uploaded_file,
            task_id, session_dir, filename, total_chunks, session_id, role,
        )
        return JSONResponse({
            "status":  "accepted",
            "task_id": task_id,
            "message": "Fichier reçu, traitement en cours.",
        })
    except Exception as e:
        logger.error(f"Erreur upload-chunked : {e}", exc_info=True)
        return JSONResponse({"detail": f"Erreur interne : {e}"}, status_code=500)

@app.get("/api/task/{task_id}")
async def get_task_status(task_id: str):
    status = _get_task(task_id)
    if status is None:
        return JSONResponse({"detail": "Tâche inconnue."}, status_code=404)
    return JSONResponse(status)

# ────────────── NOUVEAUX ENDPOINTS POUR LE FRONTEND ──────────────

@app.get("/api/find-client")
async def find_client(
    lat: float = Query(None),
    lon: float = Query(None),
    name: str = Query(None)
):
    conn = db_get_conn()
    conn.row_factory = sqlite3.Row
    try:
        if lat is not None and lon is not None:
            # Tolérance augmentée à 0.01 (environ 1 km)
            row = conn.execute('''
                SELECT clf, name, adresse, latitude, longitude, cam
                FROM clients
                WHERE ABS(latitude - ?) < 0.01 AND ABS(longitude - ?) < 0.01
                LIMIT 1
            ''', (lat, lon)).fetchone()
            if row:
                return JSONResponse({"client": dict(row)})

        if name:
            # Recherche plus permissive : on normalise le nom (suppression des espaces multiples)
            normalized = ' '.join(name.strip().split())
            name_like = '%' + normalized + '%'
            row = conn.execute('''
                SELECT clf, name, adresse, latitude, longitude, cam
                FROM clients
                WHERE REPLACE(name, '  ', ' ') LIKE ? ESCAPE '\\'
                LIMIT 1
            ''', (name_like,)).fetchone()
            if row:
                return JSONResponse({"client": dict(row)})

        return JSONResponse({"client": None})
    finally:
        conn.close()

@app.get("/api/client-invoices")
async def client_invoices(
    clf: str = Query(...),
    start_date: str = Query(None),
    end_date: str = Query(None)
):
    conn = db_get_conn()
    conn.row_factory = sqlite3.Row
    try:
        client = conn.execute('SELECT clf, name, adresse, latitude, longitude, cam FROM clients WHERE clf = ?', (clf,)).fetchone()

        query = '''
            SELECT id, facture_number, facture_date, reference, client_code,
                   total_ht, total_tva, timbre_fiscal, total_ttc, source_file,
                   (SELECT COUNT(*) FROM facture_lignes WHERE facture_id = factures.id) AS line_count
            FROM factures
            WHERE client_code = ?
        '''
        params = [clf]
        if start_date:
            query += " AND facture_date >= ?"
            params.append(start_date)
        if end_date:
            query += " AND facture_date <= ?"
            params.append(end_date)
        query += " ORDER BY facture_date DESC"

        rows = conn.execute(query, params).fetchall()
        invoices = [dict(r) for r in rows]

        articles_agg = []
        if invoices:
            facture_ids = [inv['id'] for inv in invoices]
            placeholders = ','.join('?' * len(facture_ids))
            articles = conn.execute(f'''
                SELECT article_code, article_name, SUM(quantity) AS quantity, SUM(amount) AS amount
                FROM facture_lignes
                WHERE facture_id IN ({placeholders})
                GROUP BY article_code, article_name
                ORDER BY amount DESC
            ''', facture_ids).fetchall()
            articles_agg = [dict(a) for a in articles]

        total_vente = sum(inv.get('total_ttc', 0) for inv in invoices)

        return JSONResponse({
            "client": dict(client) if client else None,
            "clf": clf,
            "invoices": invoices,
            "articles_agg": articles_agg,
            "total": total_vente
        })
    finally:
        conn.close()

# ────────────── POINT D'ENTRÉE ──────────────
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        app, host="0.0.0.0", port=5000,
        timeout_keep_alive=300,
        timeout_graceful_shutdown=300,
    )