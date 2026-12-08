import os
import re
import time
import queue
import hashlib
import sqlite3
import zipfile
import threading
from contextlib import closing
from datetime import datetime
from pathlib import Path

import telebot
import pdfplumber
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.units import mm
from reportlab.platypus import SimpleDocTemplate, Table, TableStyle

# ==================================================
# =============== EDIT THESE TWO ===================
# ==================================================
BOT_TOKEN = "9089202490:AAH5HhtqnsiSIhP2NKBRgHv5sGmbhBeoFTI"
ALLOWED_USER_ID = 0   # 0 = public. Put your numeric Telegram ID to lock.
# ==================================================

if not BOT_TOKEN or BOT_TOKEN == "PASTE_YOUR_FRESH_TOKEN_HERE":
    raise SystemExit("❌ Set BOT_TOKEN at the top of the script.")

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
INBOX_DIR = DATA_DIR / "inbox"
OUT_DIR = DATA_DIR / "out"
DB_PATH = DATA_DIR / "store.db"
for d in (DATA_DIR, INBOX_DIR, OUT_DIR):
    d.mkdir(parents=True, exist_ok=True)

MAX_TG_MB = 45
bot = telebot.TeleBot(BOT_TOKEN)
JOB_QUEUE = queue.Queue()

def log(msg, level="INFO"):
    ts = datetime.now().strftime("%H:%M:%S")
    prefix = {"INFO": "ℹ️ ", "OK": "✅", "WARN": "⚠️ ", "ERR": "❌"}.get(level, "•")
    print(f"[{ts}] {prefix} {msg}", flush=True)

def db():
    conn = sqlite3.connect(str(DB_PATH), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn

def init_db():
    with closing(db()) as conn, conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                closed_at TEXT,
                status TEXT NOT NULL DEFAULT 'open'
            );
            CREATE TABLE IF NOT EXISTS records (
                mobile TEXT NOT NULL,
                password TEXT NOT NULL,
                mpin TEXT NOT NULL,
                batch_id INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (mobile, password, mpin)
            );
            CREATE TABLE IF NOT EXISTS record_sources (
                mobile TEXT NOT NULL,
                password TEXT NOT NULL,
                mpin TEXT NOT NULL,
                filename TEXT NOT NULL,
                PRIMARY KEY (mobile, password, mpin, filename)
            );
            CREATE TABLE IF NOT EXISTS files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                sha256 TEXT NOT NULL UNIQUE,
                filename TEXT,
                rows INTEGER,
                new_unique INTEGER,
                dupes INTEGER,
                batch_id INTEGER,
                processed_at TEXT
            );
            CREATE TABLE IF NOT EXISTS result_pdfs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER,
                filepath TEXT NOT NULL,
                filename TEXT NOT NULL,
                row_count INTEGER,
                created_at TEXT
            );
        """)
        cols = [r[1] for r in conn.execute("PRAGMA table_info(records)").fetchall()]
        if cols and "mpin" not in cols:
            raise SystemExit("❌ Old DB schema detected. Delete data/store.db and restart.")

def get_or_create_open_batch(conn):
    row = conn.execute("SELECT id FROM batches WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
    if row: return row["id"]
    cur = conn.execute("INSERT INTO batches (created_at, status) VALUES (?, 'open')", (datetime.utcnow().isoformat(),))
    return cur.lastrowid

# ---------------- VALIDATORS ----------------
def norm_phone(s):
    digits = re.sub(r"\D", "", str(s or ""))
    return digits if len(digits) == 10 else None

def norm_password(s):
    p = re.sub(r"\s+", "", str(s or ""))
    return p if p else None

def norm_mpin(s):
    if not s: return "000000"
    digits = re.sub(r"\D", "", str(s))
    return digits if len(digits) == 6 else "000000"

# ---------------- BULLETPROOF EXTRACTOR ----------------
def extract_records(filepath, progress_cb):
    results = []
    seen_local = set()

    def add_record(phone, password, mpin_str):
        phone = norm_phone(phone)
        password = norm_password(password)
        
        if not phone or not password: return
            
        mpin = "000000"
        if mpin_str:
            clean_mpin = re.sub(r"\D", "", str(mpin_str))
            if len(clean_mpin) == 6:
                mpin = clean_mpin
                
        key = (phone, password, mpin)
        if key not in seen_local:
            seen_local.add(key)
            results.append(key)

    with pdfplumber.open(filepath) as pdf:
        total = len(pdf.pages)
        for i, page in enumerate(pdf.pages):
            progress_cb(i + 1, total)

            text = page.extract_text(layout=True) or ""
            raw_lines = text.splitlines()
            merged_lines = []
            
            for line in raw_lines:
                line = re.sub(r'\s+', ' ', line).strip()
                if not line: continue
                if re.match(r'^\d', line) or not merged_lines:
                    merged_lines.append(line)
                else:
                    merged_lines[-1] += " " + line

            for line in merged_lines:
                m = re.search(r'\b(\d{10})\b\s+(.+)$', line)
                if m:
                    phone = m.group(1)
                    rest = m.group(2).strip()
                    
                    mpin_match = re.search(r'\s+(\d{6})$', rest)
                    if mpin_match:
                        mpin_str = mpin_match.group(1)
                        password = rest[:mpin_match.start()].strip()
                        if not password:
                            password = rest
                            mpin_str = None
                    else:
                        mpin_str = None
                        password = rest
                        
                    add_record(phone, password, mpin_str)

            tables = page.extract_tables()
            if tables:
                for table in tables:
                    for row in table:
                        if not row or len(row) < 2: continue
                        
                        phone = row[0]
                        rest_cells = [str(c).replace('\n', ' ').strip() for c in row[1:] if c]
                        rest_str = " ".join(rest_cells).strip()
                        
                        if not rest_str: continue
                        
                        mpin_match = re.search(r'\b(\d{6})\s*$', rest_str)
                        if mpin_match:
                            mpin_str = mpin_match.group(1)
                            password = rest_str[:mpin_match.start()].strip()
                            if not password:
                                password = rest_str
                                mpin_str = None
                        else:
                            mpin_str = None
                            password = rest_str
                            
                        add_record(phone, password, mpin_str)

    return results

# ---------------- PDF GENERATOR ----------------
def create_pdf(rows, out_path):
    headers = ["Mobile Number", "Password", "MPIN"]
    data = [headers] + [[str(r[0]), str(r[1]), str(r[2])] for r in rows]

    doc = SimpleDocTemplate(
        str(out_path), pagesize=A4,
        leftMargin=15 * mm, rightMargin=15 * mm,
        topMargin=15 * mm, bottomMargin=15 * mm
    )
    
    avail = A4[0] - 30 * mm
    third = avail / 3.0
    table = Table(data, colWidths=[third, third, third], repeatRows=1)
    
    table.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#3B3B3B")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("BACKGROUND", (0, 1), (-1, -1), colors.HexColor("#F5F5E8")),
        ("GRID", (0, 0), (-1, -1), 0.5, colors.black),
        ("ALIGN", (0, 0), (-1, -1), "CENTER"),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("TOPPADDING", (0, 0), (-1, -1), 2),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
        ("FONTNAME", (0, 1), (-1, -1), "Helvetica"),
        ("FONTSIZE", (0, 0), (-1, 0), 9),
        ("FONTSIZE", (0, 1), (-1, -1), 8),
    ]))
    doc.build([table])

def safe_edit(chat_id, message_id, text):
    try: bot.edit_message_text(text, chat_id=chat_id, message_id=message_id)
    except: pass

def process_upload(job):
    chat_id, msg_id, filename = job["chat_id"], job["message_id"], job["filename"]
    safe_edit(chat_id, msg_id, f"📥 Downloading: {filename}")

    try:
        file_info = bot.get_file(job["file_id"])
        downloaded = bot.download_file(file_info.file_path)
    except Exception as e:
        safe_edit(chat_id, msg_id, f"❌ Download failed: {e}")
        return

    sha = hashlib.sha256(downloaded).hexdigest()

    with closing(db()) as conn:
        existing = conn.execute("SELECT id, processed_at FROM files WHERE sha256=?", (sha,)).fetchone()
        if existing:
            safe_edit(chat_id, msg_id, f"♻️ Already processed — file #{existing['id']}. Skipped.")
            return

    ts = int(time.time())
    safe_name = re.sub(r"[^\w\-.]+", "_", filename)[:80]
    local_path = INBOX_DIR / f"{ts}_{safe_name}"
    with open(local_path, "wb") as f: f.write(downloaded)

    safe_edit(chat_id, msg_id, f"⏳ Extracting: {filename}")
    last = [0.0]
    def progress(page, total):
        now = time.time()
        if page == 1 or page == total or (now - last[0]) > 2:
            safe_edit(chat_id, msg_id, f"⏳ {filename}\nPage {page}/{total}")
            last[0] = now

    try:
        extracted = extract_records(str(local_path), progress)
    except Exception as e:
        safe_edit(chat_id, msg_id, f"❌ Parse failed: {e}")
        os.remove(local_path)
        return

    if not extracted:
        safe_edit(chat_id, msg_id, f"⚠️ No valid phone+password rows found.")
        os.remove(local_path)
        return

    safe_edit(chat_id, msg_id, f"💾 Saving {len(extracted)} rows...")
    now_iso = datetime.utcnow().isoformat()
    new_count = dupe_count = 0

    with closing(db()) as conn, conn:
        batch_id = get_or_create_open_batch(conn)
        for phone, pw, mpin in extracted:
            try:
                conn.execute("INSERT INTO records (mobile, password, mpin, batch_id, created_at) VALUES (?,?,?,?,?)", (phone, pw, mpin, batch_id, now_iso))
                new_count += 1
            except sqlite3.IntegrityError:
                dupe_count += 1
            
            # Record source file for search feature
            conn.execute("INSERT OR IGNORE INTO record_sources (mobile, password, mpin, filename) VALUES (?,?,?,?)", (phone, pw, mpin, filename))
        
        conn.execute("INSERT INTO files (sha256, filename, rows, new_unique, dupes, batch_id, processed_at) VALUES (?,?,?,?,?,?,?)", (sha, filename, len(extracted), new_count, dupe_count, batch_id, now_iso))
        batch_total = conn.execute("SELECT COUNT(*) FROM records WHERE batch_id=?", (batch_id,)).fetchone()[0]
        store_total = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]

    os.remove(local_path)
    safe_edit(chat_id, msg_id, f"✅ Done: {filename}\n📄 Rows scanned: {len(extracted)} | 🆕 New: {new_count} | ♻️ Dupes: {dupe_count}\n📦 Batch #{batch_id}: {batch_total} records\n🌐 Total store: {store_total} unique")

def process_flush(job):
    chat_id, msg_id = job["chat_id"], job["message_id"]
    with closing(db()) as conn:
        batch = conn.execute("SELECT * FROM batches WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        if not batch: return
        rows = conn.execute("SELECT mobile, password, mpin FROM records WHERE batch_id=?", (batch["id"],)).fetchall()
        if not rows:
            safe_edit(chat_id, msg_id, f"📭 Batch #{batch['id']} is empty.")
            return

        safe_edit(chat_id, msg_id, f"🧾 Generating PDF ({len(rows)} records)...")
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        out_path = OUT_DIR / f"batch_{batch['id']:04d}_{ts}.pdf"
        create_pdf([(r["mobile"], r["password"], r["mpin"]) for r in rows], str(out_path))
        
        batch_id = batch["id"]
        n_rows = len(rows)

    size_mb = os.path.getsize(out_path) / (1024 * 1024)
    send_path = str(out_path)
    caption = f"🧾 Batch #{batch_id} — {n_rows} unique records"
    zip_path = None

    if size_mb > MAX_TG_MB:
        zip_path = str(out_path) + ".zip"
        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.write(out_path, out_path.name)
        send_path = zip_path
        caption += f"\n🗜️ Zipped — {size_mb:.1f}MB"

    try:
        with open(send_path, "rb") as f: bot.send_document(chat_id, f, caption=caption)
    except Exception as e:
        safe_edit(chat_id, msg_id, f"❌ Upload failed: {e}")
        return
    finally:
        if zip_path and os.path.exists(zip_path): os.remove(zip_path)

    with closing(db()) as conn, conn:
        conn.execute("INSERT INTO result_pdfs (batch_id, filepath, filename, row_count, created_at) VALUES (?,?,?,?,?)", (batch_id, str(out_path), out_path.name, n_rows, datetime.utcnow().isoformat()))
        conn.execute("UPDATE batches SET status='closed', closed_at=? WHERE id=?", (datetime.utcnow().isoformat(), batch_id))
        conn.execute("INSERT INTO batches (created_at, status) VALUES (?, 'open')", (datetime.utcnow().isoformat(),))
        store_total = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]

    safe_edit(chat_id, msg_id, f"✅ Batch #{batch_id} sent — {n_rows} records\n🌐 Store total: {store_total} unique\n🆕 New batch opened.")

def worker_loop():
    while True:
        job = JOB_QUEUE.get()
        try:
            if job["type"] == "upload": process_upload(job)
            elif job["type"] == "flush": process_flush(job)
        except Exception as e:
            log(f"Error: {e}", "ERR")
        finally:
            JOB_QUEUE.task_done()

def is_allowed(message):
    if ALLOWED_USER_ID == 0 or message.from_user.id == ALLOWED_USER_ID: return True
    bot.reply_to(message, "🔒 Private bot.")
    return False

@bot.message_handler(commands=["start", "help"])
def cmd_start(message):
    if not is_allowed(message): return
    bot.reply_to(message, "👋 Ready.\n\n**Commands:**\n📤 Bhejo PDFs to merge.\n📸 `/snpdf` → get current batch PDF.\n📂 `/allpdf` → resend old PDFs.\n📊 `/status` → live stats.\n\n🔍 **Search:** Chat me 10-digit Mobile Number ya Password type karke bhejoge to bata dega ki wo kis PDF me tha!")

@bot.message_handler(commands=["status"])
def cmd_status(message):
    if not is_allowed(message): return
    with closing(db()) as conn:
        batch = conn.execute("SELECT id FROM batches WHERE status='open' ORDER BY id DESC LIMIT 1").fetchone()
        store_total = conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]
        file_total = conn.execute("SELECT COUNT(*) FROM files").fetchone()[0]
        pdf_total = conn.execute("SELECT COUNT(*) FROM result_pdfs").fetchone()[0]
        batch_rows = conn.execute("SELECT COUNT(*) FROM records WHERE batch_id=?", (batch["id"],)).fetchone()[0] if batch else 0
    bot.reply_to(message, f"📊 **Status**\n\nCurrent batch: #{batch['id']} ({batch_rows} records)\nTotal unique: {store_total}\nPDFs processed: {file_total}\nSnapshot PDFs: {pdf_total}\nQueue: {JOB_QUEUE.qsize()}")

@bot.message_handler(commands=["snpdf"])
def cmd_snpdf(message):
    if not is_allowed(message): return
    status = bot.reply_to(message, "📸 Snapshot queued...")
    JOB_QUEUE.put({"type": "flush", "chat_id": message.chat.id, "message_id": status.message_id})

@bot.message_handler(commands=["allpdf"])
def cmd_allpdf(message):
    if not is_allowed(message): return
    with closing(db()) as conn:
        rows = conn.execute("SELECT * FROM result_pdfs ORDER BY id").fetchall()
    if not rows: return bot.reply_to(message, "📭 No PDFs stored.")
    bot.reply_to(message, f"📤 Sending {len(rows)} PDF(s)...")
    for r in rows:
        if os.path.exists(r["filepath"]):
            with open(r["filepath"], "rb") as f:
                bot.send_document(message.chat.id, f, caption=f"Batch #{r['batch_id']} — {r['row_count']} records")

@bot.message_handler(content_types=["document"])
def on_document(message):
    if not is_allowed(message): return
    fn = message.document.file_name or "file.pdf"
    if not fn.lower().endswith(".pdf"): return bot.reply_to(message, "❌ Only PDFs allowed.")
    status = bot.reply_to(message, f"📥 Queued: {fn}")
    JOB_QUEUE.put({"type": "upload", "file_id": message.document.file_id, "chat_id": message.chat.id, "message_id": status.message_id, "filename": fn})

# ---------------- NEW SEARCH HANDLER ----------------
@bot.message_handler(func=lambda message: True, content_types=['text'])
def handle_search(message):
    if not is_allowed(message): return
    text = message.text.strip()
    if text.startswith('/'): return
    
    # 1. Search by Phone Number
    phone_match = re.search(r'\b(\d{10})\b', text)
    if phone_match:
        phone = phone_match.group(1)
        with closing(db()) as conn:
            creds = conn.execute("SELECT password, mpin FROM records WHERE mobile=?", (phone,)).fetchall()
            if not creds:
                bot.reply_to(message, f"❌ Number `{phone}` database me nahi mila.")
                return
            
            files = conn.execute("SELECT DISTINCT filename FROM record_sources WHERE mobile=?", (phone,)).fetchall()
            
        res = f"📱 **Number:** `{phone}`\n\n"
        res += f"📄 **Kis PDF me tha ({len(files)}):**\n"
        for f in files:
            res += f"🔹 `{f['filename']}`\n"
        
        res += f"\n🔑 **Details ({len(creds)}):**\n"
        for c in creds:
            res += f"• Pass: `{c['password']}` | MPIN: `{c['mpin']}`\n"
            
        bot.reply_to(message, res, parse_mode="Markdown")
        return
        
    # 2. Search by Password (Agar user ne direct password daala ho)
    if len(text) >= 4 and " " not in text: # Basic check to avoid searching normal sentences
        with closing(db()) as conn:
            creds = conn.execute("SELECT mobile, mpin FROM records WHERE password=?", (text,)).fetchall()
            if creds:
                files = conn.execute("SELECT DISTINCT filename FROM record_sources WHERE password=?", (text,)).fetchall()
                
                res = f"🔑 **Password:** `{text}`\n\n"
                res += f"📄 **Kis PDF me tha ({len(files)}):**\n"
                for f in files:
                    res += f"🔹 `{f['filename']}`\n"
                
                res += f"\n📱 **Numbers ({len(creds)}):**\n"
                for c in creds:
                    res += f"• `{c['mobile']}` | MPIN: `{c['mpin']}`\n"
                    
                bot.reply_to(message, res, parse_mode="Markdown")
                return
                
    bot.reply_to(message, "❓ Samajh nahi aaya. Koi 10-digit Mobile Number ya exact Password type karke bhejo.")

if __name__ == "__main__":
    log("Starting bot...", "OK")
    init_db()
    with closing(db()) as conn, conn: get_or_create_open_batch(conn)
    threading.Thread(target=worker_loop, daemon=True).start()
    bot.infinity_polling(timeout=30, long_polling_timeout=30)
