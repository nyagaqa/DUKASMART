import json, csv, io, os, re
from datetime import datetime as _datetime, date as _date, timedelta, timezone
class datetime(_datetime):
    @classmethod
    def now(cls, tz=None):
        return super().now(tz or timezone(timedelta(hours=3))).replace(tzinfo=None)

class date(_date):
    @classmethod
    def today(cls):
        return datetime.now().date()
from flask import Flask, jsonify, send_file, request, render_template_string, Response, session
from werkzeug.security import generate_password_hash, check_password_hash
try:
    from dotenv import load_dotenv
    load_dotenv()
except: pass
try:
    import requests, base64
    HAS_REQUESTS = True
except:
    HAS_REQUESTS = False
try:
    import psycopg2
    import psycopg2.extras
    HAS_PG = True
except:
    HAS_PG = False
import sqlite3

MPESA_CONSUMER_KEY = os.environ.get("MPESA_CONSUMER_KEY", "")
MPESA_CONSUMER_SECRET = os.environ.get("MPESA_CONSUMER_SECRET", "")
MPESA_SHORTCODE = os.environ.get("MPESA_SHORTCODE", "174379")
MPESA_PASSKEY = os.environ.get("MPESA_PASSKEY", "")
MPESA_CALLBACK_URL = os.environ.get("MPESA_CALLBACK_URL", "")
MPESA_MODE = os.environ.get("MPESA_MODE", "SANDBOX")

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET", "change-me-in-production")
app.config['SESSION_PERMANENT'] = True
app.config['PERMANENT_SESSION_LIFETIME'] = timedelta(days=30)

DATABASE_URL = os.environ.get("DATABASE_URL", "")
USE_PG = bool(DATABASE_URL and HAS_PG)
DB = "tduka.db"

# --- ONE db() that works for BOTH SQLite and Postgres ---
class Row(dict):
    def __init__(self, keys, values):
        super().__init__(zip(keys, values))
        self._vals = list(values)
    def __getitem__(self, k):
        if isinstance(k, int):
            return self._vals[k]
        return super().__getitem__(k)

class _PGCursor:
    def __init__(self, cur):
        self._cur = cur
        self._keys = None
    def execute(self, sql, args=()):
        sql = sql.replace("?", "%s")
        self._cur.execute(sql, args)
        self._keys = [d[0] for d in self._cur.description] if self._cur.description else []
        return self
    def fetchone(self):
        r = self._cur.fetchone()
        if r is None: return None
        return Row(self._keys, r)
    def fetchall(self):
        return [Row(self._keys, r) for r in self._cur.fetchall()]
    @property
    def lastrowid(self):
        return None

class _PGConn:
    def __init__(self, conn):
        self._c = conn
    def cursor(self, *a, **k):
        return _PGCursor(self._c.cursor())
    def execute(self, sql, args=()):
        cur = _PGCursor(self._c.cursor())
        cur.execute(sql, args)
        return cur
    def commit(self):
        return self._c.commit()
    def rollback(self):
        return self._c.rollback()
    def close(self):
        return self._c.close()

def db():
    if USE_PG:
        return _PGConn(psycopg2.connect(DATABASE_URL, sslmode='require'))
    con = sqlite3.connect(DB)
    con.row_factory = sqlite3.Row
    return con

def _q(q):
    # Convert ? to %s for Postgres, fix date() and GROUP_CONCAT
    if USE_PG:
        q = q.replace("?", "%s")
        q = q.replace("date(sale_date)", "CAST(sale_date AS DATE)")
        q = q.replace("date(date)", "CAST(date AS DATE)")
        q = q.replace("GROUP_CONCAT(", "STRING_AGG(")
    return q

def rows(q,a=()):
    c=db()
    cur=c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) if USE_PG else c.cursor()
    cur.execute(_q(q), a)
    r=[dict(x) for x in cur.fetchall()]
    c.close(); return r

def one(q,a=()):
    c=db()
    cur=c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) if USE_PG else c.cursor()
    cur.execute(_q(q), a)
    r=cur.fetchone()
    c.close(); return dict(r) if r else None

def _exec(c,q,a=()):
    cur=c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) if USE_PG else c.cursor()
    cur.execute(_q(q), a)
    return cur

def init():
    con = db()
    def run(sql, args=()):
        cur = con.cursor() if USE_PG else con.cursor()
        # Postgres: INTEGER PRIMARY KEY -> SERIAL PRIMARY KEY
        if USE_PG:
            sql = sql.replace("INTEGER PRIMARY KEY", "SERIAL PRIMARY KEY").replace("?", "%s")
        cur.execute(sql, args)
        return cur
    def cnt(table):
        r = run(f"SELECT COUNT(*) as c FROM {table}").fetchone()
        return list(dict(r).values())[0] if isinstance(r, dict) else r[0]

    tables = [
        "CREATE TABLE IF NOT EXISTS products(id INTEGER PRIMARY KEY,name TEXT,unit TEXT,buying_price REAL,selling_price REAL,floor_stock REAL,backroom_stock REAL,reorder_level REAL,category TEXT,description TEXT,size TEXT,colour TEXT,expiry TEXT,image_url TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS customers(id INTEGER PRIMARY KEY,name TEXT,phone TEXT,credit_limit REAL,total_owed REAL,due_date TEXT,created_at TEXT,last_method TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS suppliers(id INTEGER PRIMARY KEY,name TEXT,phone TEXT,location,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS staff(id INTEGER PRIMARY KEY,name TEXT,role TEXT,pin TEXT,salary REAL,online INTEGER,last_paid,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS sales(id INTEGER PRIMARY KEY,customer_id INTEGER,total_amount REAL,total_cost REAL,total_profit REAL,payment_type TEXT,sale_date TEXT,discount REAL,cashier TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS sale_items(id INTEGER PRIMARY KEY,sale_id INTEGER,product_id INTEGER,qty REAL,selling_price REAL,buying_price REAL,profit REAL)",
        "CREATE TABLE IF NOT EXISTS expenses(id INTEGER PRIMARY KEY,title TEXT,amount REAL,category TEXT,date TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS credit_tx(id INTEGER PRIMARY KEY,customer_id INTEGER,type TEXT,amount REAL,balance_after REAL,due_date TEXT,method TEXT,created_at TEXT)",
        "CREATE TABLE IF NOT EXISTS receipts(id INTEGER PRIMARY KEY,sale_id INTEGER,code TEXT,total REAL,method TEXT,customer TEXT,items_json TEXT,date TEXT)",
        "CREATE TABLE IF NOT EXISTS mpesa_pending(id INTEGER PRIMARY KEY, checkout_id TEXT UNIQUE, phone TEXT, amount REAL, items_json TEXT, discount REAL, cashier TEXT, shop_id TEXT, status TEXT, mpesa_code TEXT, created_at TEXT)",
        "CREATE TABLE IF NOT EXISTS payroll(id INTEGER PRIMARY KEY,staff_id INTEGER,staff_name TEXT,amount REAL,method TEXT,date TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS users(id INTEGER PRIMARY KEY,shop_name TEXT,name TEXT,phone TEXT UNIQUE,password TEXT,role TEXT DEFAULT 'cashier',master_code TEXT,shop_id TEXT)",
        "CREATE TABLE IF NOT EXISTS shops(id TEXT PRIMARY KEY,name TEXT,owner_id INTEGER,owner_phone TEXT,created_at TEXT)",
    ]
    for t in tables:
        try: run(t)
        except Exception as e: con.rollback(); print("init table skip:", e)
    con.commit()
    for _t in ["expenses","payroll","suppliers","staff","products","sales","sale_items","customers","credit_tx","receipts","mpesa_pending","debts","purchases","categories"]:
        try: run(f"ALTER TABLE {_t} ADD COLUMN IF NOT EXISTS shop_id TEXT") if USE_PG else run(f"ALTER TABLE {_t} ADD COLUMN shop_id TEXT"); con.commit()
        except Exception as e: con.rollback(); print("shop col skip",_t,e)
    con.commit()
    for _t in ["expenses","payroll","suppliers","staff","products","sales","sale_items","customers","credit_tx","receipts","mpesa_pending","debts","purchases","categories"]:
        try: run(f"UPDATE {_t} SET shop_id='shop1' WHERE shop_id IS NULL"); con.commit()
        except Exception as e: con.rollback(); print("backfill skip",_t,e)
    con.commit()
    try:
        if cnt("suppliers")==0:
            run("INSERT INTO suppliers VALUES(1,'Kamau Wholesalers','0720000111','Nairobi')")
        if cnt("staff")==0:
            run("INSERT INTO staff VALUES(1,'Owner','Owner','9999',0,1,'')")
    except: con.rollback()
    con.commit(); con.close()

init()
def mpesa_token():
    if not HAS_REQUESTS: return None
    url = "https://sandbox.safaricom.co.ke/oauth/v1/generate?grant_type=client_credentials" if MPESA_MODE=="SANDBOX" else "https://api.safaricom.co.ke/oauth/v1/generate?grant_type=client_credentials"
    try:
        r = requests.get(url, auth=(MPESA_CONSUMER_KEY, MPESA_CONSUMER_SECRET), timeout=15)
        return r.json().get("access_token")
    except: return None

@app.route('/fix-credit')
def fix_credit():
    if session.get("role") != "Owner": return "Login as Owner first", 403
    con = db()
    cur = con.cursor() if USE_PG else con.cursor()
    def Q(q): return q.replace("?", "%s") if USE_PG else q
    cur.execute(Q("SELECT * FROM customers"))
    customers = cur.fetchall()
    out = []
    for c in customers:
        cid = c['id'] if isinstance(c, dict) else c[0]
        name = c['name'] if isinstance(c, dict) else c[1]
        cur.execute(Q("SELECT COALESCE(SUM(total_amount),0) FROM sales WHERE customer_id=? AND payment_type='Credit'"), (cid,))
        credit_total = list(dict(cur.fetchone()).values())[0] or 0
        cur.execute(Q("SELECT COALESCE(SUM(amount),0) FROM credit_tx WHERE customer_id=? AND type='PAY'"), (cid,))
        paid_total = list(dict(cur.fetchone()).values())[0] or 0
        new_owed = max(0, credit_total - paid_total)
        cur.execute(Q("UPDATE customers SET total_owed=? WHERE id=?"), (new_owed, cid))
        out.append(f"{name}: credit {credit_total} - paid {paid_total} = owes {new_owed}")
    con.commit(); con.close()
    return '<br>'.join(out) + '<br><br>DONE - Reload Credit Book'

@app.route('/backup')
def backup():
    if session.get("role") != "Owner": return "Login as Owner first", 403
    if USE_PG:
        return 'Backup disabled on Postgres - use Render Postgres backups in Dashboard'
    if os.path.exists(DB):
        return send_file(DB, as_attachment=True, download_name='tduka-backup.db')
    return 'no db yet'

@app.route('/clear-all')
def clear_all():
    if session.get("role") != "Owner": return "Login as Owner first", 403
    if request.args.get("confirm") != "DELETE": return "Add ?confirm=DELETE to clear all", 400
    con = db()
    cur = con.cursor() if USE_PG else con.cursor()
    if USE_PG:
        cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_type='BASE TABLE'")
        tables = [list(dict(r).values())[0] for r in cur.fetchall()]
    else:
        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        tables = [r[0] for r in cur.fetchall()]
    for t in tables:
        try: cur.execute(f'DELETE FROM "{t}"')
        except: pass
    con.commit(); con.close()
    return 'CLEARED - all test data deleted. Go back to app.'
HTML = r"""<!DOCTYPE html><html><head><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'><title>DukaSmart</title><style>body #topBar,body #bottomNav{display:none}
:root{--bg:#000000;--card:#171A21;--card2:#1D212B;--line:#2A2F3A;--text:#F2F3F5;--muted:#9AA3B2;--green:#12B981;--blue:#2563EB;--red:#DC2626;--amber:#EAB308}
*{box-sizing:border-box}body{margin:0;font-family:Inter,Arial,sans-serif;background-color:#000000;background-image:url('https://images.unsplash.com/photo-1611974789855-9c2a0a7236a3');background-size:cover;background-position:center;background-attachment:fixed;background-repeat:no-repeat;color:var(--text);padding-bottom:120px}
.topbar{background:#12151C;border-bottom:1px solid var(--line);padding:12px 16px;display:flex;justify-content:space-between;align-items:center;position:sticky;top:0;z-index:10;gap:10px;flex-wrap:wrap}.logo{font-size:22px;font-weight:800}.logo span{color:var(--green)}
.wrap{max-width:1120px;margin:auto;padding:16px}.card{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px;margin-bottom:14px}.title{font-weight:800;padding:10px 12px;border-radius:8px;color:#fff;margin-bottom:12px;font-size:14px}.g{background:#0E5A3E}.b{background:#1E3A8A}.o{background:#7C2D12}.p{background:#4C1D95}.n{background:#111827}.r{background:#7F1D1D}
.grid2{display:grid;grid-template-columns:1fr 1fr;gap:12px}.grid3{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}.grid4{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
@media(max-width:640px){.grid2,.grid3,.grid4{grid-template-columns:1fr}}
.kpi{background:var(--card2);border:1px solid var(--line);border-left:4px solid var(--green);border-radius:10px;padding:16px}.kpi .big{font-size:24px;font-weight:800}.kpi small{color:#9AA3B2;text-transform:uppercase;font-size:11px;font-weight:700}
.btn{border:1px solid #000;padding:12px 14px;border-radius:8px;font-weight:700;cursor:pointer;font-size:14px}.bgreen{background:#12B981;color:#06130C}.bblue{background:#2563EB;color:#fff}.bred{background:#DC2626;color:#fff}.bdark{background:#111827;color:#fff;border-color:#374151}.blight{background:#E5E7EB;color:#111}.bgold{background:#EAB308;color:#111}.bpur{background:#6D28D9;color:#fff}.borange{background:#EA580C;color:#fff}.block{width:100%}
input,select{width:100%;padding:12px;border:1px solid var(--line);border-radius:8px;background:#0F1115;color:#fff;font-weight:600}label{font-size:11px;font-weight:700;display:block;margin:12px 0 5px;text-transform:uppercase;color:#D1D5DB}
table{width:100%;border-collapse:collapse;background:var(--card);border:1px solid var(--line);font-size:12px}th{text-align:left;padding:8px;font-size:11px;text-transform:uppercase}td{padding:8px;border-top:1px solid var(--line);font-size:12px}
.badge{padding:5px 9px;border-radius:20px;font-size:11px;font-weight:800}.ok{background:#D1FAE5;color:#065F46}.warn{background:#FEF3C7;color:#92400E}.bad{background:#FEE2E2;color:#991B1B}.looseBadge{background:#FEF3C7;color:#92400E;border:1px solid #EAB308}.gasBadge{background:#E0E7FF;color:#3730A3;border:1px solid #2563EB}
.prod{background:var(--card2);border:1px solid var(--line);border-radius:10px;cursor:pointer;overflow:hidden}.prod.loose{border:2px solid #EAB308}.prod.gas{border:2px solid #2563EB}.prod:hover{border-color:#12B981}.prod-img{width:100%;height:130px;object-fit:cover;background:#111827}.prod-body{padding:12px}
.toast{position:fixed;bottom:100px;left:50%;transform:translateX(-50%);background:#fff;color:#111;padding:14px 18px;border-radius:8px;font-weight:800;z-index:99;display:none}
.hidden{display:none!important}.flex{display:flex;gap:8px}.space{display:flex;justify-content:space-between;align-items:center}.mt{margin-top:12px}.receipt{background:#fff;color:#111;border-radius:10px;padding:16px}
.bottomnav{position:fixed;bottom:0;left:0;right:0;background:#12151C;border-top:1px solid var(--line);display:flex;justify-content:space-around;padding:8px;z-index:50;overflow-x:auto}.bottomnav button{background:none;border:none;color:#9AA3B2;font-weight:700;cursor:pointer;padding:8px 10px;white-space:nowrap}.bottomnav button.active{color:#12B981}
.bar-row{display:flex;align-items:flex-end;gap:10px;min-height:170px;background:#0F1115;border:1px solid var(--line);border-radius:8px;padding:16px 12px;overflow-x:auto}.bar-col{flex:1;min-width:44px;text-align:center}.bar{width:100%;border-radius:4px 4px 0 0;min-height:22px}.bar-label{font-size:11px;color:#fff;margin-top:6px;font-weight:700}
.cg{color:#34D399;font-weight:800}.co{color:#FBBF24;font-weight:800}.cr{color:#F87171;font-weight:800}.cb{color:#60A5FA;font-weight:800}
.kegbtn{border:1px solid #000;background:#FEF3C7;color:#111;padding:14px;border-radius:8px;font-weight:800;width:100%;cursor:pointer}.gasbtn{border:1px solid #000;background:#E0E7FF;color:#111;padding:14px;border-radius:8px;font-weight:800;width:100%;cursor:pointer}.thumb{width:54px;height:54px;object-fit:cover;border:1px solid var(--line);border-radius:6px}
#pop,#payPop{position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;align-items:flex-end;justify-content:center}
#popBox{background:#171A21;border:1px solid var(--line);border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px}
.bigbtn{padding:16px;font-size:16px;font-weight:800;border-radius:10px;border:1px solid #000;cursor:pointer;flex:1}
.shopSel{background:#0F1115;border:1px solid #EAB308;color:#fff;padding:8px 10px;border-radius:8px;font-weight:700;min-width:160px}
#creditSellBox label,#mpesaBox label{color:#111!important}
#creditSellBox input,#mpesaBox input{background:#fff!important;color:#111!important;border:1px solid #111!important}
#creditSellBox b{color:#111!important}
/* SMART UI - Small font, visible tables, highlighted headlines, smart nav, candlestick background */
html{font-size:13px}
body{font-size:13px;line-height:1.35;background:#000!important;background-image:linear-gradient(rgba(0,0,0,.88),rgba(0,0,0,.92)),url("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' width='480' height='240' viewBox='0 0 480 240'%3E%3Cg stroke='%2312B981' stroke-width='2'%3E%3Cline x1='30' y1='150' x2='30' y2='200'/%3E%3Cline x1='90' y1='120' x2='90' y2='175'/%3E%3Cline x1='150' y1='95' x2='150' y2='150'/%3E%3Cline x1='210' y1='70' x2='210' y2='125'/%3E%3Cline x1='270' y1='45' x2='270' y2='100'/%3E%3Cline x1='330' y1='25' x2='330' y2='80'/%3E%3Cline x1='390' y1='10' x2='390' y2='65'/%3E%3C/g%3E%3Cg fill='%2312B981'%3E%3Crect x='22' y='165' width='16' height='28' rx='2'/%3E%3Crect x='82' y='135' width='16' height='30' rx='2'/%3E%3Crect x='142' y='110' width='16' height='32' rx='2'/%3E%3Crect x='202' y='85' width='16' height='34' rx='2'/%3E%3Crect x='262' y='60' width='16' height='36' rx='2'/%3E%3Crect x='322' y='38' width='16' height='38' rx='2'/%3E%3Crect x='382' y='20' width='16' height='40' rx='2'/%3E%3C/g%3E%3Cg stroke='%23EAB308' stroke-width='2' fill='none'%3E%3Cpath d='M0 210 L120 175 L240 135 L360 90 L480 45'/%3E%3C/g%3E%3C/svg%3E");background-size:480px 240px;background-attachment:fixed;background-position:center}
.wrap{max-width:1160px}
.card{padding:10px!important;margin-bottom:10px!important;background:rgba(23,26,33,.96)!important;border:1px solid #333B4A!important;border-radius:10px!important;box-shadow:0 4px 16px rgba(0,0,0,.5)}
.title{font-size:12px!important;padding:8px 10px!important;letter-spacing:.6px;text-transform:uppercase;background:linear-gradient(90deg,#0E5A3E,#2563EB)!important;box-shadow:0 0 0 1px #12B981 inset,0 4px 12px rgba(18,185,129,.35);text-shadow:0 1px 2px #000}
h1{font-size:19px!important}h2{font-size:16px!important}h3{font-size:14px!important}
.kpi{padding:10px!important}.kpi .big{font-size:19px!important}.kpi small{font-size:10px!important}
.btn{padding:8px 10px!important;font-size:12px!important;border-radius:9px!important}
input,select{padding:8px 10px!important;font-size:12px!important;border-radius:7px!important}
label{font-size:10px!important;margin:8px 0 4px!important}
table{font-size:11px!important;background:rgba(23,26,33,.98)!important;border:1px solid #3A4356!important}
th{padding:7px 6px!important;font-size:10px!important;background:#0E5A3E!important;color:#fff!important;white-space:nowrap}
td{padding:6px!important;font-size:11px!important}
.prod-body{padding:8px!important}.prod-img{height:95px!important}

.topbar{padding:8px 12px!important}
.toast{font-size:12px!important;padding:10px 14px!important}
/* Pill Bottom Nav - FINAL */
.bottomnav{ display:flex; gap:8px !important; justify-content:space-between !important; padding:10px 12px !important; background:#10131A !important; }
.bottomnav button{ background:#171A21 !important; color:#9AA3B2 !important; border:1px solid #2A2F3A !important; border-radius:999px !important; padding:8px 10px !important; font-size:12px !important; font-weight:600 !important; display:flex !important; align-items:center; justify-content:center !important; gap:5px; flex:1 1 auto !important; }
.bottomnav button.active{ background:#12B981 !important; color:#fff !important; border-color:#12B981 !important; box-shadow:0 0 18px rgba(18,185,129,.65) !important; }
/* === REAL IMAGE BACKGROUND - PRODUCT NAMES ON THE IMAGE === */
body{
  background-color:#000000 !important;
  background-image:
    linear-gradient(rgba(0,0,0,0.55), rgba(0,0,0,0.55)),
    url('https://images.unsplash.com/photo-1611974789855-9c2a0a7236a3') !important;
  background-size:cover !important;
  background-position:center !important;
  background-attachment:fixed !important;
}
/* Make ALL cards see-through so product name sits ON the image */
.wrap, .top, .kpi, .prod, .receipt, .toast, table, .card, header{
  background-color:rgba(0,0,0,0.45) !important;
  background-image:none !important;
  color:white !important;
  border:1px solid rgba(255,255,255,0.25) !important;
  box-shadow:none !important;
  backdrop-filter:blur(2px);
}
/* === NAV: MAKE TAPPED ONE VISIBLE === */
.bottomnav button{
  color:#ef4444 !important;
  border:1px solid #12B981 !important;
  background:#000 !important;
  box-shadow:none !important;
  font-weight:700 !important;
}
.bottomnav button.active,
.bottomnav button:active,
.bottomnav button:focus{
  background:#12B981 !important;
  border:1px solid #12B981 !important;
  color:#fff !important;
  font-weight:800 !important;
  box-shadow:none !important;
}
</style></head><body>
<div id='topBar' class=topbar><div><div class=logo><span id=topShopName><span style='color:#22c55e'>Duka</span><span style='color:#ef4444'>Smart</span></span></div><div id=shopTypeLabel style='font-size:12px;color:#9AA3B2;font-weight:600'>Naivasha</div></div><div style='display:flex;gap:8px;align-items:center;flex-wrap:wrap'><select id=shopSwitcher class=shopSel onchange=switchShop(this.value)></select><button class='btn bgold' style='padding:8px 12px' onclick="openShopPop()">+ Add Shop</button><button id=logoutBtn class='btn bred' style='padding:8px 12px;display:none' onclick=logoutUser()>Logout</button><div style='text-align:right'><b id=greet>DukaSmart</b><br><small id=dateLine style='color:#9AA3B2'></small></div></div></div>
<div class=wrap>
<div id=page-login class=card style='max-width:540px;margin:18px auto;text-align:center'><img src='/static/icon.png' style='width:320px;height:180px;object-fit:cover;border-radius:16px;margin-bottom:10px;display:block;margin-left:auto;margin-right:auto;'><h1 style='font-size:36px;letter-spacing:2px;font-family:Verdana,sans-serif;font-weight:900;'><span style='color:#22c55e'>Duka</span><span style='color:#ef4444'>Smart</span></h1><p style='color:#22c55e;font-family:Georgia,serif;font-style:italic;font-weight:600;font-size:18px;'>kaa rada ya biz</p><div style='display:flex;background:#1f2937;border-radius:10px;padding:4px;margin-bottom:14px'><button id='tLogin' onclick="showAuth('login')" style='flex:1;border:0;padding:10px;border-radius:8px;font-weight:700;cursor:pointer;background:#fff'>Login</button><button id='tSignup' onclick="showAuth('signup')" style='flex:1;border:0;padding:10px;border-radius:8px;font-weight:700;cursor:pointer;background:transparent;color:#fff'>Create Shop</button></div><div id='loginBox'><label style='text-align:left'>Choose Your Business *</label><select id=loginShopType><option value=duka>Duka / Wholesaler</option><option value=club>Club / Bar</option><option value=bookshop>Bookshop</option><option value=boutique>Boutique</option><option value=dairy>Dairy / Milk</option><option value=pharmacy>Pharmacy</option><option value=hardware>Hardware</option><option value=electronics>Electronics - Wire by Metre</option><option value=agrovet>Agrovet</option></select><div id=shopHint class=mt style='background:#1D212B;border:1px solid var(--line);border-radius:8px;padding:12px;text-align:left'>Choose Duka to start.</div><label style='text-align:left'>Phone</label><input id=loginPhone value="0712345678" onkeydown="if(event.key==='Enter')doLogin()"><label style='text-align:left'>PIN - Enter Your PIN</label><input id=loginPin type=password value="" onkeydown="if(event.key==='Enter')doLogin()"><button class='btn bgreen block mt' onclick=doLogin()>Enter Shop →</button><div style='text-align:center;margin-top:8px'><a href='#' onclick='doForgot();return false' style='color:#0f766e;font-size:13px'>Forgot Password? Reset with Master Code</a></div></div><div id='signupBox' style='display:none'><label style='text-align:left'>Shop Name</label><input id='sShop' placeholder='e.g Mama Njoroge Shop'><label style='text-align:left'>Your Name (Owner)</label><input id='sName' placeholder='Your name'><label style='text-align:left'>Phone</label><input id='sPhone' placeholder='0712345678'><label style='text-align:left'>Password</label><input id='sPass' type='password' placeholder='Create password'><button class='btn bgreen block mt' onclick='doSignup()'>Create Shop →</button><label style='text-align:left'>Master Code (Keep secret - for password reset)</label><input id='sMaster' type='password' placeholder='e.g. 1234 - remember this!'></div><p style='font-size:11px;color:#9AA3B2'>M-Pesa Sandbox - Ready for Daraja keys</p></div>
<div id='forgotBox' style='display:none;position:fixed;inset:0;background:rgba(0,0,0,0.5);align-items:center;justify-content:center;z-index:99'><div class='card' style='width:320px'><h3>Reset Password</h3><label>Phone</label><input id='fPhone' placeholder='Your phone'><label>Master Code</label><input id='fMaster' type='password' placeholder='Your Master Code'><label>New Password</label><input id='fNewPass' type='password' placeholder='New password'><button class='btn bgreen block mt' onclick='doForgotSubmit()'>Reset Password</button><button class='btn block mt' onclick='closeForgot()'>Cancel</button></div></div>
<div id=page-home class=hidden><div class=card><h1 id=homeGreeting style='margin:0'>Good Morning</h1><p id=homeSub style='color:#9AA3B2'></p><span id=shopFocusPill style='background:#000;padding:6px 10px;border-radius:20px;font-size:11px;font-weight:800'></span> <span id=currentShopPill style='background:#EAB308;color:#111;padding:6px 10px;border-radius:20px;font-size:11px;font-weight:800;margin-left:6px'></span></div><div class=card><div class='title g'>Sales - Last 7 Days</div><div id=chartHome class=bar-row></div></div><div class=card><div class='title b'>Profit - Last 7 Days</div><div id=chartProfitHome class=bar-row></div></div><div class=card><div class='title o'>Today: Cash vs M-Pesa vs Credit</div><div id=chartPayHome class=bar-row></div></div><div class=grid2><div class=kpi><small>Today Sales</small><div class=big id=kSales>KES 0</div><p id=kSalesSub style='color:#9AA3B2'></p></div><div class=kpi><small>Today Profit</small><div class=big id=kProfit>KES 0</div></div><div class=kpi><small>Low Stock</small><div class=big id=kLow>0</div><button class='btn bdark mt' onclick=go('stock')>Check Stock</button></div><div class=kpi><small>Credit Owed</small><div class=big id=kCredit>KES 0</div><button class='btn bblue mt' onclick=go('credit')>Collect</button></div></div><div class=card><h2 id=truthHeadline style='margin:0'>WINNING</h2><p id=truthLine></p></div><div class=grid4><button class='btn bgreen' onclick=go('sell')>SELL NOW</button><button class='btn bdark' onclick=go('stock')>ADD STOCK</button><button class='btn borange' onclick="openExpensePop()">ADD EXPENSE</button><button class='btn bblue' onclick=go('credit')>COLLECT CREDIT</button></div></div>
<div id=page-settings class=hidden><div class=card><div class='title b'>Settings - Current Shop</div><label style='display:flex;justify-content:space-between;align-items:center;padding:12px;background:#000;color:#fff;border:1px solid #12B981;border-radius:10px;margin:5px 0'><span>🔥 Show Gas Shortcuts</span><input type='checkbox' id='gasToggle' onchange='toggleGas()' style='width:22px;height:22px'></label><div id='gasManager' style='background:#111;border:1px solid #12B981;border-radius:10px;padding:10px;margin:5px 0'><b style='color:#fff'>🔥 Manage Gas Shortcuts</b><div id='gasEditList' style='margin-top:8px'></div><button onclick='addGasItem()' style='width:100%;padding:10px;background:#12B981;color:#fff;border:none;border-radius:8px;margin-top:8px;font-weight:800'>+ Add New Gas</button><button onclick='saveGasItems()' style='width:100%;padding:10px;background:#ef4444;color:#fff;border:none;border-radius:8px;margin-top:6px;font-weight:800'>Save Gas Prices</button></div><label>Shop Name</label><input id=setShopName><label>Your Name</label><input id=setOwnerName><label>Shop Type</label><select id=setShopType onchange=changeShop(this.value)><option value=duka>Duka</option><option value=club>Club</option><option value=bookshop>Bookshop</option><option value=boutique>Boutique</option><option value=dairy>Dairy</option><option value=pharmacy>Pharmacy</option><option value=hardware>Hardware</option><option value=electronics>Electronics</option><option value=agrovet>Agrovet</option></select><div id=setShopHint style='margin-top:8px;color:#9AA3B2'></div><label>Discount %</label><input id=setDiscountPct type=number value=0><label>Club Cup Price (Keg)</label><input id=setCupPrice type=number value=100><label>Club Jug Price (Keg)</label><input id=setJugPrice type=number value=350><label>Club Tot Price (30ml)</label><input id=setTotPrice type=number value=150><label><input type=checkbox id=setAutoPrint style='width:auto'> Auto Print Receipt</label><button class='btn bgold block mt' onclick=saveSettings()>Save Settings</button></div><div class=card><div class='title p'>My Shops</div><div id=shopListBox></div></div><div class=card><div class='title b'>Backup</div><button class='btn bblue block' onclick=exportCSV('sales')>Export Sales CSV</button><button class='btn bdark block mt' onclick=exportCSV('products')>Export Stock CSV</button></div></div>
<div id=page-sell class=hidden><div class=card><div class='title g'>SELL - <span id=sellShopLabel>Duka</span> - Loose on top - Tap 1x = +1, Double-Tap = Qty</div><div class=flex><input id=voiceBox placeholder='Type: 2 bread 1 milk or 3 wire'><button class='btn bgreen' onclick=doVoiceAdd()>ADD +</button><button class='btn blight' onclick=clearVoice()>Clear</button></div><p id=sellHint style='color:#9AA3B2;font-size:12px'></p></div><div class=grid2><div><div class=card><label>Cashier</label><select id=cashierName><option>Owner</option><option>Kevin</option></select><label><input type=checkbox id=autoPrintChk style='width:auto'> Auto Print</label><div class='title g'>BASKET</div><div id=cartList></div><label>Discount (KES)</label><input id=discountAmt type=number value=0 oninput=renderCart()><div class='space mt'><span>Subtotal</span><b id=cartSubtotal>KES 0</b></div><div class='space'><span>Total To Pay</span><b id=cartTotal style='font-size:22px'>KES 0</b></div><div id=sellMsg></div><label>Payment</label><div class=grid3><button class='btn bblue' onclick=payNow('Cash')>Cash</button><button class='btn bgreen' onclick=payNow('M-Pesa')>M-PESA</button><button class='btn bred' onclick=payNow('Credit')>Credit</button></div><div id=creditSellBox class=hidden><div style='background:#FEE2E2;border:1px solid #FCA5A5;border-radius:10px;padding:12px;margin-top:10px'><b style='color:#111;font-size:14px'>Credit</b><label style='color:#111!important'>Customer Name *</label><input id=creditCustName style='background:#fff!important;color:#111!important;border:1px solid #111!important'><label style='color:#111!important'>Phone *</label><input id=creditCustPhone style='background:#fff!important;color:#111!important;border:1px solid #111!important'><label style='color:#111!important'>Due Date</label><input id=creditDue type=date style='background:#fff!important;color:#111!important;border:1px solid #111!important'><button class='btn bred block mt' onclick=payNow('Credit',true)>Confirm Credit</button><button class='btn blight block mt' onclick="document.getElementById('creditSellBox').style.display='none'">Cancel</button></div></div><div id=mpesaBox class=hidden><label>M-Pesa Phone</label><input id=mpesaPhone value=0722111111><p style='font-size:11px;color:#9AA3B2'>SANDBOX: Use test number 254708374149.</p><button class='btn bgreen block mt' onclick=payNow('M-Pesa',true)>Confirm M-PESA</button></div><button class='btn blight block mt' onclick=clearCart()>Clear Basket</button></div><div class=card><div class='title n'>Products - Loose First</div><input id=searchProd placeholder=Search... oninput=renderProducts()><div id=kegPanel class='card hidden' style='background:#FFFBEB'><b style='color:#111'>🍺 KEG Cup / Jug</b><div class='grid2 mt'><button class=kegbtn onclick=addKeg('cup')>🥤 1 CUP<br><span id=cupPriceLabel>KES 100</span></button><button class=kegbtn onclick=addKeg('jug')>🍶 1 JUG<br><span id=jugPriceLabel>KES 350</span></button></div></div><div id=totPanel class='card hidden' style='background:#EDE9FE'><b style='color:#111'>🥃 TOT - Spirits (30ml)</b><div class='grid2 mt'><button class=kegbtn onclick=addTot(1)>🥃 1 TOT<br><span id=totPriceLabel>KES 150</span></button><button class=kegbtn onclick=addTot(2)>🥃🥃 2 TOTS<br><span id=totPriceLabel2>KES 300</span></button></div></div><div id='gasBox' class='card' style='background:#E0E7FF;display:none'><b style='color:#111'>🔥 GAS - Refill vs New</b><div id='gasList' style='display:grid;grid-template-columns:1fr 1fr;gap:6px;margin-top:8px'></div></div><div id=prodGrid class='grid3 mt'></div></div></div><div><div class=receipt><h3 style='text-align:center;margin:0' id=receiptShopName>DukaSmart</h3><p style='text-align:center'>Naivasha<br><span id=receiptMeta>-</span></p><div style='display:flex;justify-content:space-between;font-size:13px'><span>Cashier: <b id=receiptCashier>Owner</b></span><span id=receiptShopPill></span></div><hr><div id=receiptText style='white-space:pre-line;font-family:monospace;font-weight:700'>No items yet.</div><hr><div class=space><b>Total</b><b id=receiptTotal>KES 0</b></div><div class=space><b>Time</b><b id=receiptTime>-</b></div><div class=space><b>Served By</b><b id=receiptCashier2>Owner</b></div><p style='text-align:center'>Thank you, come again!</p><button class='btn bblue block' onclick=window.print()>🖨️ Print Receipt</button></div></div></div></div>
<div id=page-stock class=hidden><div class=card><div class='title g'>STOCK - <span class=stockShopLabel>Your Shop</span> - Loose First</div><div class=grid4><div class=kpi><small>Total</small><div class=big id=stTotal>0</div></div><div class=kpi><small>Low</small><div class=big id=stLow>0</div></div><div class=kpi><small>Profit Value</small><div class='big cg' id=stProfit>KES 0</div></div><div class=kpi><small>Cost</small><div class='big co' id=stCost>KES 0</div></div></div><div class=card style='background:#0E5A3E'><div class='title g'>⚡ SIMPLE ADD - Quick - 10 Seconds</div><div class=grid4><input id=quickName placeholder='Name * e.g. Bread'><input id=quickBuy type=number placeholder='Buying *'><input id=quickSell type=number placeholder='Selling *'><input id=quickQty type=number placeholder='Qty *'></div><div class='flex mt'><input list=unitList id=quickUnit placeholder='Unit - type or pick' value='pcs'><button class='btn bgold' onclick=quickSimpleAdd()>+ Quick Add To Floor</button></div></div><div class=card><div class='title g'>+ Add Product - Backroom Only</div><div style='background:#FEF3C7;color:#111;padding:10px;border-radius:8px;font-size:13px;font-weight:700'>New stock goes to BACKROOM first. Then use → Floor button in table to move it to shop floor. For Loose: Name must contain Loose.</div><div class=grid4 style='margin-top:12px'><input id=npName placeholder='Name *'><input list=unitList id=npUnit placeholder='Unit * - type or pick' value='pcs'><datalist id=unitList><option value=pcs><option value=L><option value=Kg><option value=M><option value=bottles><option value=bags><option value=cylinder><option value=boxes><option value=cartons><option value=packs><option value=rolls><option value=pairs><option value=dozen><option value=litres><option value=grams><option value=ml><option value=sacks><option value=tins><option value=bundles></datalist><input id=npBuy type=number placeholder='Buying *'><input id=npSell type=number placeholder='Selling *'></div><div class='flex mt'><div style='flex:1'><label>Backroom Qty * - New Stock Arrived</label><input id=npBack type=number placeholder='Backroom Qty * e.g. 50' value=0 style='border:2px solid #2563EB'></div><div style='flex:1'><label>Low Stock Alert Number *</label><input id=npLow type=number value=10 placeholder='Alert when below this'></div></div><div class='flex mt'><input id=npDesc placeholder='Description e.g. Loose - 1L / 10kg bag'><input id=npBatch placeholder='Batch No. e.g. B-102'></div><div class='flex mt'><input id=npSize placeholder='Size S/M/L'><input id=npColour placeholder='Colour'></div><div class='flex mt'><input id=npExpiry type=date><input id=npBatch2 placeholder='Batch - if different' style='display:none'></div><div class=card style='margin-top:12px'><b>📸 PICTURE</b><input type=file id=npImageFile accept='image/*' onchange=onImagePicked(this)><div class='flex mt'><input id=npImageUrl placeholder='Or paste image link'><button class='btn bgold' onclick=autoPreview()>Preview</button></div><img id=npImagePreview class=hidden style='width:120px;height:120px;object-fit:cover;margin-top:10px'></div><button class='btn bgreen' onclick=quickAddProduct()>+ Add To Backroom</button> <button class='btn bdark' onclick=clearAddProduct()>Clear</button></div><div class="flex"><input id=stockSearch placeholder='Search stock...' oninput=renderStock() style="flex:1"><button class='btn bgreen' onclick=exportCSV('products')>⬇ Export Stock</button></div><div style='overflow-x:auto' class=mt><table style="font-size:12px"><thead><tr style="background:#111827"><th>Photo +</th><th>#</th><th>Product / Desc / Batch</th><th>Colour / Size</th><th>Expiry</th><th style="color:#34D399">Floor</th><th style="color:#60A5FA">Backroom</th><th>Total Cost</th><th>Status / Alert</th><th>Buying</th><th>Selling</th><th>Action</th></tr></thead><tbody id=stockBody></tbody></table></div></div></div>
<div id=page-credit class=hidden><div class=grid2><div class=kpi><small>Total Owed</small><div class='big co' id=cOwed>KES 0</div></div><div class=kpi><small>Customers</small><div class=big id=cCount>0</div></div></div><div class=card><div class='title o'>Credit Book</div><div class=grid4><input id=newCustName placeholder='Name *'><input id=newCustPhone placeholder=Phone><input id=newCustAmt type=number placeholder='Amount *'><input id=newCustLimit type=number value=5000></div><div class='flex mt'><input id=newCustDue type=date><button class='btn borange' onclick=addCustomerDirect()>+ Add Customer</button></div><div style='overflow-x:auto' class=mt><table><thead><tr><th>#</th><th>Customer</th><th>Owes</th><th>Limit</th><th>Taken</th><th>Time Taken</th><th>Due</th><th>Action</th></tr></thead><tbody id=creditBody></tbody></table></div></div></div>
<div id=page-reports class=hidden><div class=card><div class='title b'>Reports - Profit & Loss</div><div class="flex mt"><button class='btn bgreen' onclick=exportCSV('sales')>⬇ Export Sales</button><button class='btn bblue' onclick=exportCSV('customers')>⬇ Export Customers / Credit</button><button class='btn bdark' onclick=exportCSV('expenses')>⬇ Export Expenses</button></div><div class=grid4 style='margin-top:12px'><div class=kpi><small>Sales</small><div class='big cb' id=rSales>KES 0</div></div><div class=kpi><small>Cost</small><div class='big co' id=rCost>KES 0</div></div><div class=kpi><small>Expenses</small><div class='big cr' id=rExp>KES 0</div></div><div class=kpi><small>Real Profit</small><div class='big cg' id=rProfit>KES 0</div></div></div><div class=card style='margin-top:12px'><div class='title g'>Sales Graph - Last 7 Days</div><div id=chartReports class=bar-row></div></div><div class=card><div class='title b'>Profit Graph - Last 7 Days</div><div id=chartProfitReports class=bar-row></div></div><div style='overflow-x:auto'><table><thead><tr><th>Date</th><th>Time</th><th>Customer</th><th>Items</th><th>Method</th><th>Total</th><th>Profit</th><th>Cashier</th></tr></thead><tbody id=salesTable></tbody></table></div></div><div class=card><div class='title r'>Expenses</div><div class=grid4><input id=expTitle placeholder='e.g. Rent'><select id=expCategory><option>General</option><option>Rent</option><option>Salary</option><option>Transport</option><option>Electricity</option></select><input id=expAmt type=number placeholder=Amount><button class='btn bred' onclick=addExpenseDirect()>+ Add Expense</button></div><div style='overflow-x:auto' class=mt><table><thead><tr><th>#</th><th>Date</th><th>Title</th><th>Category</th><th>Amount</th><th></th></tr></thead><tbody id=expTable></tbody></table></div></div></div>
<div id=page-closing class=hidden><div class=card><div class='title b'>Daily Closing / Z-Report - Current Shop</div><div id=closingBox>Tap Refresh</div><button class='btn bblue block mt' onclick=loadClosing()>Refresh Closing</button></div></div>
<div id=page-predict class=hidden><div class=card><h2>Smart Advisor - <span class=stockShopLabel>Your Shop</span></h2><p id=predictHint></p></div><div id=advList></div><div class=card><div class='title r'>DEADSTOCK - No Sale 14+ Days</div><div id=deadstockBox>Loading...</div><div class=mt><b>Total Tied: </b><b id=deadstockTotal>KES 0</b></div></div></div>
<div id=page-suppliers class=hidden><div class=card><div class='title p'>Suppliers</div><div class=grid4><input id=newSupName placeholder='Name *'><input id=newSupLoc placeholder=Location><input id=newSupPhone placeholder=Phone><button class='btn bpur' onclick=addSupplierDirect()>+ Save Supplier</button></div><div style='overflow-x:auto' class=mt><table><thead><tr><th>#</th><th>Supplier</th><th>Location</th><th>Phone</th><th>Action</th></tr></thead><tbody id=supBody></tbody></table></div></div><div class=card><div class='title p'>MAKE ORDER - WhatsApp / SMS</div><label>Supplier Name *</label><input id=ordSupName><label>Supplier Phone *</label><input id=ordSupPhone><div class=grid4><input id=ordItemName placeholder='Item *'><input id=ordQty type=number value=10><input id=ordDesc placeholder='Desc e.g. 10kg'><button class='btn bpur' onclick=addToOrderListFree()>+ Add To Order</button></div><div id=orderListBox class=mt></div><div class="flex mt"><button class='btn bgreen' style="flex:1" onclick=sendOrderWhatsApp()>Send - WhatsApp 💬</button><button class='btn bdark' style="flex:1" onclick=sendOrderSMS()>Send - SMS 📩</button></div></div></div>
<div id=page-staff class=hidden><div class=card><div class='title n'>Staff + Payroll</div><div class=grid4><input id=newStaffName placeholder='Name *'><select id=newStaffRole><option>Cashier</option><option>Manager</option><option>Security</option><option>Driver</option></select><input id=newStaffPhone placeholder='Phone'><input id=newStaffPin placeholder=PIN><input id=newStaffSalary type=number placeholder=Salary></div><button class='btn bgreen mt' onclick=addStaffDirect()>+ Add Staff</button><div style='overflow-x:auto' class=mt><table><thead><tr><th>#</th><th>Name</th><th>Role</th><th>PIN</th><th>Salary</th><th>Last Paid</th><th>Pay</th><th>Action</th></tr></thead><tbody id=staffBody></tbody></table></div></div><div class=card><div class='title n'>Payroll History</div><div id=payrollBox>No payroll yet</div></div></div>
</div>
<div class=bottomnav id=bottomNav style='display:none'><button data-page=home class=active onclick="go('home')">🏠 Home</button><button data-page=closing onclick="go('closing')">🕒 Closing</button><button data-page=sell onclick="go('sell')">🛒 Sell</button><button data-page=stock onclick="go('stock')">📦 Stock</button><button data-page=credit onclick="go('credit')">💳 Credit</button><button data-page=reports onclick="go('reports')">📊 Reports</button><button data-page=predict onclick="go('predict')">🔮 Predict</button><button data-page=suppliers onclick="go('suppliers')">🚚 Suppliers</button><button data-page=staff onclick="go('staff')">👥 Staff</button><button data-page=settings onclick="go('settings')">⚙️ Settings</button></div>
<div id=pop><div id=popBox><img id=popImg src="" style="width:100%;height:150px;object-fit:cover;border-radius:10px"><h2 id=popName>Product</h2><p id=popInfo style="color:#9AA3B2"></p><label>TYPE KSH - e.g. 50</label><div class="flex" id=popLoose><input id=popKsh type=number placeholder="Type Ksh e.g. 50" style="text-align:center;font-size:22px;font-weight:800" oninput="syncQtyFromKsh()"></div><label id=popLabel style="margin-top:10px">OR QTY IN LITRES</label><div class="flex" style="align-items:center"><button class="bigbtn" style="background:#E5E7EB;color:#111" onclick="popQty(-1)">-</button><input id=popQty type=number value=1 style="text-align:center;font-size:18px"><button class="bigbtn" style="background:#12B981;color:#111" onclick="popQty(1)">+</button></div><div class="flex mt"><button class="bigbtn" style="background:#E5E7EB;color:#111" onclick="closePop()">Cancel</button><button class="bigbtn" style="background:#12B981;color:#111" onclick="confirmPop()">ADD TO BASKET ✓</button></div></div></div>
<div id=payPop><div style="background:#171A21;border:1px solid #2563EB;border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px"><h2 id=payPopName>Pay</h2><p id=payPopOwed style="color:#FBBF24;font-weight:800">Owes KES 0</p><label>AMOUNT PAID *</label><input id=payPopAmt type=number placeholder="e.g. 500" style="font-size:22px;text-align:center"><label>PAYMENT METHOD</label><div class="flex"><button id=payCashBtn class="bigbtn" style="background:#2563EB;color:#fff" onclick="setPayMethod('Cash')">Cash</button><button id=payMpesaBtn class="bigbtn" style="background:#111;color:#fff" onclick="setPayMethod('M-Pesa')">M-Pesa</button></div><div class="flex mt"><button class="bigbtn" style="background:#E5E7EB;color:#111" onclick="closePayPop()">Cancel</button><button class="bigbtn" style="background:#12B981;color:#111" onclick="confirmPayPop()">PAY ✓</button></div></div></div>
<input type=file id=editPhotoFile accept='image/*' style='display:none' onchange=onEditPhotoPicked(this)>
<div id=movePop style="position:fixed;inset:0;z-index:300;display:none;align-items:center;justify-content:center;background:rgba(0,0,0,.25)"><div style="background:#1D212B;border:1px solid #3A4150;border-radius:16px;padding:14px;width:260px;text-align:center"><div style="font-size:22px">📦</div><b>Move to Floor</b><p id=movePopSub style="color:#9AA3B2;font-size:11px;margin:4px 0 10px"></p><input id=movePopQty type=number value=5 style="text-align:center;font-size:18px;font-weight:800;padding:8px;border-radius:10px;width:100%"><div style="display:flex;gap:6px;margin-top:10px"><button onclick="closeMovePop()" style="flex:1;background:#2A2F3A;color:#fff;padding:9px;border-radius:10px;border:0">Cancel</button><button onclick="confirmMovePop()" style="flex:1;background:#12B981;padding:9px;border-radius:10px;border:0;font-weight:700">Move →</button></div></div></div>
<div id=editPop style="position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;align-items:flex-end;justify-content:center"><div style="background:#171A21;border:1px solid #2A2F3A;border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px"><div style="display:flex;justify-content:space-between;align-items:center"><b id=editPopTitle style="font-size:16px">Edit Product</b><button onclick="closeEditPop()" style="background:#111827;color:#fff;border:1px solid #374151;border-radius:8px;padding:6px 10px;cursor:pointer">✕</button></div><label>Buying Price</label><input id=editBuy type=number><label>Selling Price</label><input id=editSell type=number><label>Floor Stock</label><input id=editFloor type=number><label>Backroom Stock</label><input id=editBack type=number><div class=flex style="margin-top:14px"><button class="btn bgreen block" onclick="saveEditPop()">💾 Save</button><button class="btn bdark block" onclick="closeEditPop()">Cancel</button></div></div></div>
<div id=shopPop style="position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;align-items:flex-end;justify-content:center"><div style="background:#171A21;border:1px solid #2A2F3A;border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px"><div style="display:flex;justify-content:space-between;align-items:center"><b style="font-size:16px">Add New Shop</b><button onclick="closeShopPop()" style="background:#111827;color:#fff;border:1px solid #374151;border-radius:8px;padding:6px 10px;cursor:pointer">✕</button></div><label>Shop Name</label><input id=shopNameInput placeholder="e.g. DukaSmart Naivasha"><div class=flex style="margin-top:14px"><button class="btn bgreen block" onclick="saveShopPop()">➕ Add Shop</button><button class="btn bdark block" onclick="closeShopPop()">Cancel</button></div></div></div>
<div id=expensePop style="position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;align-items:flex-end;justify-content:center"><div style="background:#171A21;border:1px solid #2A2F3A;border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px"><div style="display:flex;justify-content:space-between;align-items:center"><b style="font-size:16px">Add Expense</b><button onclick="closeExpensePop()" style="background:#111827;color:#fff;border:1px solid #374151;border-radius:8px;padding:6px 10px;cursor:pointer">✕</button></div><label>Title</label><input id=expenseTitleInput placeholder="e.g. Rent, Transport"><label>Amount (KES)</label><input id=expenseAmountInput type=number placeholder="0"><label>Category</label><select id=expenseCatInput><option>Rent</option><option>Transport</option><option>Salary</option><option>Stock</option><option>Other</option></select><div class=flex style="margin-top:14px"><button class="btn bgreen block" onclick="saveExpensePop()">➕ Add Expense</button><button class="btn bdark block" onclick="closeExpensePop()">Cancel</button></div></div></div>
<div id=kegPop style="position:fixed;inset:0;background:rgba(0,0,0,.75);z-index:200;display:none;align-items:flex-end;justify-content:center"><div style="background:#171A21;border:1px solid #2A2F3A;border-radius:16px 16px 0 0;padding:20px;width:100%;max-width:480px"><div style="display:flex;justify-content:space-between;align-items:center"><b>Keg - Choose Size</b><button onclick="closeKegPop()" style="background:#111827;color:#fff;border:1px solid #374151;border-radius:8px;padding:6px 10px;cursor:pointer">X</button></div><p style="color:#9AA3B2;font-size:13px">How many do you want?</p><label>HOW MANY?</label><input id=kegQtyInput type=number value=1 min=1 style="font-size:20px;text-align:center;font-weight:800"><div style="display:flex;gap:8px;margin-top:14px"><button class="btn bgold block" onclick="kegQuick('cup')">1 CUP - KES 100</button><button class="btn borange block" onclick="kegQuick('jug')">1 JUG - KES 200</button></div><div style="text-align:center;font-size:16px;font-weight:800;margin-top:12px">Total: KES <span id=kegQuickTotal>100</span></div><button class="btn bdark block" style="margin-top:10px" onclick="closeKegPop()">Cancel</button></div></div>
<div id=toast class=toast></div>
<script>
var CURRENT_ROLE='Owner';
function showAuth(m){var l=document.getElementById('loginBox');var s=document.getElementById('signupBox');if(l)l.style.display=m=='login'?'block':'none';if(s)s.style.display=m=='signup'?'block':'none';var a=document.getElementById('tLogin');var b=document.getElementById('tSignup');if(a){a.style.background=m=='login'?'#fff':'transparent';a.style.color=m=='login'?'#000':'#fff';}if(b){b.style.background=m=='signup'?'#fff':'transparent';b.style.color=m=='signup'?'#000':'#fff';}if(m=='login'){var tb2=document.getElementById('topBar');if(tb2)tb2.style.display='none';var nb2=document.getElementById('bottomNav');if(nb2)nb2.style.display='none';}}
async function doLogin(){var shop=document.getElementById('loginShopType');if(shop){try{localStorage.setItem('dukaSmart_shop',shop.value)}catch(e){}}var phoneEl=document.getElementById('loginPhone');var phone=phoneEl?phoneEl.value.trim():'';var pinEl=document.getElementById('loginPin');var pw=pinEl?pinEl.value.trim():'';if(!phone||!pw){toast('Enter phone and password');return;}var r=await fetch('/api/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone:phone,password:pw})});var j=await r.json();if(!j.ok){toast(j.error||'Wrong phone or password');return;}CURRENT_ROLE=j.role;var cashierName=j.name||j.userName||j.staffName||j.user?.name||phone;localStorage.setItem('dukaSmart_name',cashierName);window.currentCashier=cashierName;var cd=document.getElementById('cashierName');if(cd){cd.value=cashierName;}if(CURRENT_ROLE!='owner'&&cd){cd.disabled=true;}try{localStorage.setItem('dukaSmart_role',CURRENT_ROLE)}catch(e){}var l=document.getElementById('page-login');if(l)l.classList.add('hidden');var n=document.getElementById('bottomNav');if(n)n.style.display='flex';var tb=document.getElementById('topBar');if(tb)tb.style.display='flex';var o=document.getElementById('logoutBtn');if(o)o.style.display='block';applyRole();await syncShops();await refresh();go('home');}
function doForgot(){document.getElementById('forgotBox').style.display='flex';}
function closeForgot(){document.getElementById('forgotBox').style.display='none';}
async function doForgotSubmit(){var phone=document.getElementById('fPhone').value;var master=document.getElementById('fMaster').value;var npw=document.getElementById('fNewPass').value;if(!phone||!master||!npw){alert("Fill all fields");return;}let r=await fetch('/api/forgot-password',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({phone:phone,master_code:master,new_password:npw})});let j=await r.json();if(j.ok){alert("Password reset! Now login with new password");closeForgot();}else{alert(j.error||"Failed");}}
async function doSignup(){var shop=document.getElementById('sShop');var name=document.getElementById('sName');var phone=document.getElementById('sPhone');var pw=document.getElementById('sPass'); var master=document.getElementById('sMaster');var r=await fetch('/api/signup',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({shop_name:shop?shop.value:'',name:name?name.value:'',phone:phone?phone.value:'',password:pw?pw.value:'',master_code:master?master.value:''})});var j=await r.json();if(!r.ok){toast(j.error||'Try again');return;}toast('Shop created! Now login');showAuth('login');}
function applyRole(){var isOwner=CURRENT_ROLE==='Owner';var btns=document.querySelectorAll('.bottomnav button');for(var i=0;i<btns.length;i++){var pg=btns[i].getAttribute('data-page');if(pg==='suppliers'||pg==='staff'||pg==='settings'){btns[i].style.display=isOwner?'':'none';}else{btns[i].style.display='';}}}
function logoutUser(){CURRENT_ROLE='Owner';try{localStorage.removeItem('dukasmart_role')}catch(e){}cart={};document.getElementById('logoutBtn').style.display='none';var pages=['home','sell','stock','credit','reports','predict','suppliers','staff','settings','closing'];for(var i=0;i<pages.length;i++){var e=document.getElementById('page-'+pages[i]);if(e)e.classList.add('hidden');}var l=document.getElementById('page-login');if(l)l.classList.remove('hidden');var n=document.getElementById('bottomNav');if(n)n.style.display='none';var tb=document.getElementById('topBar');if(tb)tb.style.display='none';window.scrollTo(0,0);}
var DB=null,cart={},orderList=[],SHOP='duka',pendingImage='',POP_ID=null,EDIT_ID=null,PAY_ID=null,PAY_METHOD='Cash',TAP_TIMER=null,TAP_ID=null,TAP_COUNT=0;
var SHOPS=[];var CURRENT_SHOP=localStorage.getItem('dukasmart_current_shop')||'';
function getShops(){try{var s=JSON.parse(localStorage.getItem('dukasmart_shops')||'null');if(s&&s.length)return s;}catch(e){}return [];}
function saveShops(){try{localStorage.setItem('dukasmart_shops',JSON.stringify(SHOPS))}catch(e){}}
function renderShopSwitcher(){SHOPS=getShops();var sel=document.getElementById('shopSwitcher');if(!sel)return;if(SHOPS.length<=1){sel.style.display='none';}else{sel.style.display='';} sel.innerHTML='';for(var i=0;i<SHOPS.length;i++){sel.innerHTML+='<option value="'+SHOPS[i].id+'">'+SHOPS[i].name+'</option>';}sel.value=CURRENT_SHOP;var pill=document.getElementById('currentShopPill');if(pill){pill.innerText=CURRENT_SHOP==='all'?'Viewing: All Shops':('Viewing: '+(SHOPS.find(function(x){return x.id===CURRENT_SHOP})||{}).name||'');}var box=document.getElementById('shopListBox');if(box){var h='';for(var j=0;j<SHOPS.length;j++){h+='<div style="display:flex;justify-content:space-between;padding:10px;border:1px solid #2A2F3A;border-radius:8px;margin-bottom:8px"><div><b>'+SHOPS[j].name+'</b><br><small>'+SHOPS[j].type+'</small></div><div><button class="btn bblue" onclick="switchShop(\''+SHOPS[j].id+'\')">View</button></div></div>';}box.innerHTML=h;}}
async function switchShop(id){CURRENT_SHOP=id;var m=document.getElementById('sellMsg');if(m)m.innerHTML='';try{localStorage.setItem('dukasmart_current_shop',id)}catch(e){}if(id!=='all'){try{await fetch('/api/switch-shop',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({shop_id:id})});await load();}catch(e){}}renderShopSwitcher();renderProducts();renderStock();renderHome();renderCredit();updateReceiptCashier();toast('Switched shop');}
function openShopPop(){document.getElementById('shopNameInput').value='';document.getElementById('shopPop').style.display='flex';}function closeShopPop(){document.getElementById('shopPop').style.display='none';}
async function saveShopPop(){var n=document.getElementById('shopNameInput').value.trim();if(!n){toast('Enter shop name');return;}var r=await fetch('/api/shops',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n})});var j=await r.json();if(!r.ok){toast(j.error||'Failed');return;}SHOPS.push({id:j.id,name:j.name});saveShops(SHOPS);closeShopPop();await switchShop(j.id);toast('Shop added: '+n);}
async function syncShops(){try{var r=await fetch('/api/shops');if(!r.ok)return;var j=await r.json();SHOPS=j.shops||[];saveShops(SHOPS);var saved=localStorage.getItem('dukasmart_current_shop');var ok=function(id){return SHOPS.some(function(s){return s.id===id;});};CURRENT_SHOP=ok(saved)?saved:(ok(j.current)?j.current:(SHOPS[0]?SHOPS[0].id:''));localStorage.setItem('dukasmart_current_shop',CURRENT_SHOP);await fetch('/api/switch-shop',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({shop_id:CURRENT_SHOP})});renderShopSwitcher();}catch(e){}}
function isLoose(p){var s=(p.name+' '+(p.description||'')+' '+(p.unit||'')).toLowerCase();if(s.indexOf('loose')>=0)return true;if(['l','kg','m'].indexOf((p.unit||'').toLowerCase())>=0)return true;return false;}
function isGas(p){var s=(p.name+' '+(p.description||'')+' '+(p.category||'')).toLowerCase();return s.indexOf('gas')>=0||(p.category||'')==='Gas';}
function looseUnit(p){var u=(p.unit||'').toLowerCase();if(u==='m')return 'METRES';if(u==='l')return 'LITRES';if(u==='kg')return 'KGS';return 'LITRES / KG / METRES';}
function sortLooseFirst(list){return list.slice().sort(function(a,b){var al=isLoose(a)?0:1;var bl=isLoose(b)?0:1;if(al!==bl)return al-bl;return a.name.localeCompare(b.name);});}
function filterByShop(list){return list;}
var T={duka:{label:'Duka / Wholesaler',hint:'Stock + Credit.',sell:'Sell by Kg / Bags / Loose / Metre / Gas',predict:'What To Buy Tomorrow.'},club:{label:'Club / Bar',hint:'Cup / Jug / Tot.',sell:'Sell by Cup / Jug / Tot / Bottles',predict:'Friday +40%. Stock Tusker + Keg.'},bookshop:{label:'Bookshop',hint:'Credit to Schools.',sell:'Sell by Pieces',predict:'Schools open. Books +50%.'},boutique:{label:'Boutique',hint:'Size + Colour.',sell:'Sell by Size+Colour',predict:'Red dresses fast.'},dairy:{label:'Dairy / Milk',hint:'Expiry + Litres.',sell:'Sell by Litres',predict:'Morning milk up.'},pharmacy:{label:'Pharmacy',hint:'Expiry.',sell:'Sell by Boxes',predict:'Check expiry.'},hardware:{label:'Hardware',hint:'Cut by Metre + Bags.',sell:'Sell by Metre / Bags / Loose',predict:'Cement up.'},electronics:{label:'Electronics',hint:'Wire by Metre.',sell:'Sell Wire / Cable by Metre cut',predict:'Wire moves fast.'},agrovet:{label:'Agrovet',hint:'Seasonal.',sell:'Sell by Kg / Bags',predict:'Rain coming. Seeds +40%.'}};
function toast(m){var t=document.getElementById('toast');t.innerText=m;t.style.display='block';setTimeout(function(){t.style.display='none'},2500)}
function fmt(n){return 'KES '+Number(n||0).toLocaleString()}
function LS(k,d){try{return localStorage.getItem(k)||d}catch(e){return d}}
function getShop(){return LS('dukasmart_shopname','DukaSmart')}
function cupP(){return parseFloat(LS('club_cup_price','100'))}
function jugP(){return parseFloat(LS('club_jug_price','350'))}
function totP(){return parseFloat(LS('club_tot_price','150'))}
function imgFor(p){if(p.image_url&&p.image_url.length>10)return p.image_url;return 'https://loremflickr.com/320/240/'+encodeURIComponent(p.name+' '+(p.description||''))+'?lock='+p.id}
function onImgErr(i){i.onerror=null;i.src='https://via.placeholder.com/320x240?text=Product'}
function changeShop(v){SHOP=v;try{localStorage.setItem('dukasmart_shop',v)}catch(e){}applyShop()}
function applyShop(){try{var i=T[SHOP]||T.duka;document.getElementById('shopTypeLabel').innerText=i.label+' - Naivasha';document.getElementById('shopFocusPill').innerText='Focus: '+i.hint;document.getElementById('sellShopLabel').innerText=i.label;document.getElementById('sellHint').innerText=i.sell;document.getElementById('predictHint').innerText=i.predict;document.getElementById('setShopHint').innerText=i.hint;var L=document.querySelectorAll('.stockShopLabel');for(var k=0;k<L.length;k++)L[k].innerText=i.label;var kp=document.getElementById('kegPanel');if(kp)kp.classList.toggle('hidden',SHOP!=='club');var tp=document.getElementById('totPanel');if(tp)tp.classList.toggle('hidden',SHOP!=='club');}catch(e){}try{renderProducts()}catch(e){}try{renderStock()}catch(e){}}
function go(p){var tb=document.getElementById('topBar');if(tb)tb.style.display=(p=='login'?'none':'flex');if((p==='suppliers'||p==='staff'||p==='settings')&&CURRENT_ROLE!=='Owner'){toast('Only Owner can open this');return;}var n=document.getElementById('bottomNav');if(n)n.style.display=(p=='login'?'none':'flex');var b=document.querySelectorAll('.bottomnav button');for(var i=0;i<b.length;i++)b[i].classList.toggle('active',b[i].getAttribute('data-page')===p);var pages=['home','sell','stock','credit','reports','predict','suppliers','staff','settings','closing'];for(var j=0;j<pages.length;j++){var e=document.getElementById('page-'+pages[j]);if(e)e.classList.toggle('hidden',pages[j]!==p)}if(p==='home')renderHome();if(p==='sell'){renderProducts();renderCart();fillCredit();updateReceiptCashier()}if(p==='stock')renderStock();if(p==='credit')renderCredit();if(p==='reports')renderReports();if(p==='predict')renderPredict();if(p==='suppliers')renderSuppliers();if(p==='staff')renderStaff();if(p==='closing')loadClosing();if(p==='settings')renderShopSwitcher();window.scrollTo(0,0)}
function focusV(){setTimeout(function(){var e=document.getElementById('voiceBox');if(e)e.focus()},80)}
function clearVoice(){document.getElementById('voiceBox').value='';focusV()}
async function load(){try{CURRENT_SHOP=LS('dukasmart_current_shop','all');if(CURRENT_SHOP&&CURRENT_SHOP!=='all'){await fetch('/api/switch-shop',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({shop_id:CURRENT_SHOP})});}DB=await (await fetch('/api/data')).json()}catch(e){DB={products:[],customers:[],suppliers:[],staff:[],sales:[],expenses:[],payroll:[],today:{sales:0,profit:0,expenses:0,cost:0,count:0,low_names:''},week:{labels:['Mon','Tue','Wed','Thu','Fri','Sat','Sun'],sales:[0,0,0,0,0,0,0],profit:[0,0,0,0,0,0,0]}}}try{CURRENT_SHOP=LS('dukasmart_current_shop','all');CURRENT_ROLE=LS('dukasmart_role','Owner');SHOP=LS('dukasmart_shop','duka');document.getElementById('loginShopType').value=SHOP;document.getElementById('setShopType').value=SHOP;document.getElementById('setShopName').value=getShop();document.getElementById('setOwnerName').value=LS('dukasmart_owner','');document.getElementById('setDiscountPct').value=LS('dukasmart_discount_pct','0');document.getElementById('setCupPrice').value=cupP();document.getElementById('setJugPrice').value=jugP();var tp=document.getElementById('setTotPrice');if(tp)tp.value=totP();document.getElementById('setAutoPrint').checked=LS('dukasmart_auto_print','0')==='1';document.getElementById('autoPrintChk').checked=LS('dukasmart_auto_print','0')==='1';updateG();renderShopSwitcher();document.getElementById('dateLine').innerText=new Date().toLocaleDateString('en-KE',{weekday:'short',day:'numeric',month:'short',year:'numeric'})}catch(e){}}
async function refresh(){try{DB=await (await fetch('/api/data')).json()}catch(e){}renderHome();renderProducts();renderStock();renderCredit();renderReports();renderPredict();renderSuppliers();renderStaff()}
function updateG(){try{var h=new Date().getHours()<12?'Good Morning':new Date().getHours()<17?'Good Afternoon':'Good Evening';var o=LS('dukasmart_owner','');document.getElementById('greet').innerText=h+(o?', '+o:'');document.getElementById('homeGreeting').innerText=h+' - '+getShop();document.getElementById('topShopName').innerHTML="<span style='color:#22c55e'>Duka</span><span style='color:#ef4444'>Smart</span>";document.getElementById('receiptShopName').innerText=getShop()}catch(e){}}
function updateReceiptCashier(){var c=localStorage.getItem('dukaSmart_name')||(document.getElementById('cashierName')?document.getElementById('cashierName').value:'Owner');var a=document.getElementById('receiptCashier');if(a)a.innerText=c;var b=document.getElementById('receiptCashier2');if(b)b.innerText=c;var shopP=document.getElementById('receiptShopPill');if(shopP)shopP.innerText=CURRENT_SHOP==='all'?'All Shops':(SHOPS.find(function(x){return x.id===CURRENT_SHOP})||{}).name||'';}
function saveSettings(){try{localStorage.setItem('dukasmart_shopname',document.getElementById('setShopName').value||'DukaSmart');localStorage.setItem('dukasmart_owner',document.getElementById('setOwnerName').value||'');localStorage.setItem('dukasmart_discount_pct',document.getElementById('setDiscountPct').value||'0');localStorage.setItem('club_cup_price',document.getElementById('setCupPrice').value||'100');localStorage.setItem('club_jug_price',document.getElementById('setJugPrice').value||'350');localStorage.setItem('club_tot_price',document.getElementById('setTotPrice').value||'150');localStorage.setItem('dukasmart_auto_print',document.getElementById('setAutoPrint').checked?'1':'0');document.getElementById('autoPrintChk').checked=LS('dukasmart_auto_print','0')==='1';updateG();applyShop();toast('Saved')}catch(e){toast('Saved')}}
function clearAddProduct(){['npName','npBuy','npSell','npDesc','npImageUrl','npSize','npColour','npBatch'].forEach(function(id){var e=document.getElementById(id);if(e)e.value=''});document.getElementById('npBack').value='0';pendingImage='';var pv=document.getElementById('npImagePreview');if(pv)pv.classList.add('hidden');document.getElementById('npImageFile').value='';toast('Cleared')}
function onImagePicked(inp){if(!inp.files[0])return;var r=new FileReader();r.onload=function(e){pendingImage=e.target.result;var pv=document.getElementById('npImagePreview');pv.src=pendingImage;pv.classList.remove('hidden')};r.readAsDataURL(inp.files[0])}
function autoPreview(){var n=document.getElementById('npName').value||'product';var u=document.getElementById('npImageUrl').value;var pv=document.getElementById('npImagePreview');if(u){pv.src=u;pv.classList.remove('hidden');pendingImage='';return}pv.src='https://loremflickr.com/320/240/'+encodeURIComponent(n)+'?lock=999';pv.classList.remove('hidden')}
function editPhoto(id){EDIT_ID=id;var f=document.getElementById('editPhotoFile');if(f)f.click();}
function onEditPhotoPicked(inp){if(!inp.files[0]||!EDIT_ID)return;var r=new FileReader();r.onload=async function(e){await fetch('/api/products/photo',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:EDIT_ID,image_url:e.target.result})});toast('Photo saved!');inp.value='';EDIT_ID=null;await refresh();};r.readAsDataURL(inp.files[0]);}
async function quickSimpleAdd(){var n=document.getElementById('quickName').value.trim();var buy=parseFloat(document.getElementById('quickBuy').value||'0');var sell=parseFloat(document.getElementById('quickSell').value||'0');var qty=parseFloat(document.getElementById('quickQty').value||'0');if(!n||!sell||!qty){toast('Fill Name + Selling + Qty');return;}var unit=document.getElementById('quickUnit').value||'pcs';var r=await fetch('/api/products',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,unit:unit,buying_price:buy,selling_price:sell,stock:qty,backroom:0,description:'',reorder_level:5,size:'',colour:'',expiry:'',category:SHOP,shop_id: CURRENT_SHOP==='all' ? (localStorage.getItem('dukaSmart_shop_id') || 'shop1') : CURRENT_SHOP,image_url:''})});var dd=await r.json();if(!dd.ok){toast('Failed');return;}toast('Quick Added '+n);document.getElementById('quickName').value='';document.getElementById('quickBuy').value='';document.getElementById('quickSell').value='';document.getElementById('quickQty').value='';await refresh();}
let editId=null; async function editProduct(id,name,buy,sell,low){ let p=DB.products.find(x=>x.id==id); if(!p) return; editId=id; document.getElementById('editPopTitle').textContent='Edit: '+p.name; document.getElementById('editBuy').value=p.buying_price; document.getElementById('editSell').value=p.selling_price; document.getElementById('editFloor').value=p.floor_stock; document.getElementById('editBack').value=p.backroom_stock; document.getElementById('editPop').style.display='flex'; } function closeEditPop(){ document.getElementById('editPop').style.display='none'; } async function saveEditPop(){ let b=parseFloat(document.getElementById('editBuy').value); let s=parseFloat(document.getElementById('editSell').value); let f=parseFloat(document.getElementById('editFloor').value); let bk=parseFloat(document.getElementById('editBack').value); if(isNaN(b)||isNaN(s)){ toast('Enter prices'); return; } let p=DB.products.find(x=>x.id==editId); await fetch('/api/products/edit',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:editId,buying_price:b,selling_price:s,floor_stock:f,backroom_stock:bk,reorder_level:p?p.reorder_level:5})}); toast('Updated'); closeEditPop(); await refresh(); }
function addGas(name){var p=null;for(var i=0;i<DB.products.length;i++)if(DB.products[i].name===name)p=DB.products[i];if(!p){toast('Gas product not found - add in Stock');return;}if(1>p.floor_stock){toast('Only '+p.floor_stock+' left');return;}cart[p.name]=(cart[p.name]||0)+1;renderCart();toast('Added 1 x '+name);focusV();}
function renderHome(){if(!DB||!DB.today)return;updateG();var t=DB.today,low=0;var prods=DB.products;for(var i=0;i<prods.length;i++)if(prods[i].floor_stock<=prods[i].reorder_level)low++;var owed=0;for(var j=0;j<DB.customers.length;j++)owed+=DB.customers[j].total_owed;document.getElementById('kSales').innerText=fmt(t.sales);document.getElementById('kSalesSub').innerText=t.count+' sales - Cost '+fmt(t.cost)+' - Exp '+fmt(t.expenses);document.getElementById('kProfit').innerText=fmt(t.profit);document.getElementById('kLow').innerText=low+' Items';document.getElementById('kCredit').innerText=fmt(owed);document.getElementById('homeSub').innerText='You have '+low+' items low in this view.';document.getElementById('truthHeadline').innerText='TODAY: '+(t.profit>=0?'WINNING '+fmt(t.profit):'NEEDS ATTENTION');document.getElementById('truthLine').innerText='Sold '+fmt(t.sales)+'. Cost '+fmt(t.cost)+'. Expenses '+fmt(t.expenses)+'. Profit '+fmt(t.profit)+'.';var mx=1;for(var k=0;k<DB.week.sales.length;k++)if(DB.week.sales[k]>mx)mx=DB.week.sales[k];var h='';for(var j=0;j<DB.week.labels.length;j++){var hh=Math.round((DB.week.sales[j]/mx)*90)+22;h+='<div class=bar-col><div class=bar style="height:'+hh+'px;background:'+(DB.week.sales[j]>0?'#12B981':'#2A2F3A')+'"></div><div class=bar-label>'+DB.week.labels[j]+'<br>'+fmt(DB.week.sales[j])+'</div></div>'}document.getElementById('chartHome').innerHTML=h;var mxP=1;for(var kp=0;kp<DB.week.profit.length;kp++)if(DB.week.profit[kp]>mxP)mxP=DB.week.profit[kp];var hp='';for(var jp=0;jp<DB.week.labels.length;jp++){var hhp=Math.round((DB.week.profit[jp]/mxP)*90)+22;hp+='<div class=bar-col><div class=bar style="height:'+hhp+'px;background:'+(DB.week.profit[jp]>0?'#2563EB':'#2A2F3A')+'"></div><div class=bar-label>'+DB.week.labels[jp]+'<br>'+fmt(DB.week.profit[jp])+'</div></div>'}document.getElementById('chartProfitHome').innerHTML=hp;var payData=[{label:'Cash',val:0},{label:'M-Pesa',val:0},{label:'Credit',val:0}];var todayStr=new Date().toISOString().slice(0,10);for(var sp=0;sp<DB.sales.length;sp++){var ss=DB.sales[sp];if((ss.sale_date||'').slice(0,10)!==todayStr)continue;if(ss.payment_type==='Cash')payData[0].val+=ss.total_amount;else if(ss.payment_type==='M-Pesa')payData[1].val+=ss.total_amount;else if(ss.payment_type==='Credit')payData[2].val+=ss.total_amount;}var mxPay=1;for(var pp=0;pp<3;pp++)if(payData[pp].val>mxPay)mxPay=payData[pp].val;var hpay='';var cols=['#12B981','#2563EB','#EAB308'];for(var pp2=0;pp2<3;pp2++){var hpp=Math.round((payData[pp2].val/mxPay)*90)+22;hpay+='<div class=bar-col><div class=bar style="height:'+hpp+'px;background:'+cols[pp2]+'"></div><div class=bar-label>'+payData[pp2].label+'<br>'+fmt(payData[pp2].val)+'</div></div>'}document.getElementById('chartPayHome').innerHTML=hpay;}
function filterShop(list){var base=filterByShop(list);if(SHOP==='club')return base.filter(function(p){return p.category==='Club'||p.name.toLowerCase().indexOf('keg')>=0});if(SHOP==='boutique')return base.filter(function(p){return p.category==='Boutique'});if(SHOP==='dairy')return base.filter(function(p){return p.category==='Dairy'||p.name.toLowerCase().indexOf('milk')>=0});if(SHOP==='pharmacy')return base.filter(function(p){return p.category==='Pharmacy'});if(SHOP==='bookshop')return base.filter(function(p){return p.category==='Bookshop'});if(SHOP==='hardware')return base.filter(function(p){return p.category==='Hardware'});if(SHOP==='electronics')return base.filter(function(p){return p.category==='Electronics'||p.name.toLowerCase().indexOf('wire')>=0||p.name.toLowerCase().indexOf('cable')>=0});if(SHOP==='agrovet')return base.filter(function(p){return p.category==='Agrovet'});return base}
function renderProducts(){if(!DB)return;var q=(document.getElementById('searchProd').value||'').toLowerCase();var g=document.getElementById('prodGrid');if(!g)return;var list=sortLooseFirst(filterShop(DB.products));g.innerHTML='';for(var i=0;i<list.length;i++){var p=list[i];if(p.name.toLowerCase().indexOf(q)<0)continue;var st=p.floor_stock<=0?'Out':p.floor_stock<=p.reorder_level?'Low':'Good';var bc=st==='Out'?'bad':st==='Low'?'warn':'ok';var ex='';if(p.size)ex+=' | '+p.size;if(p.colour)ex+=' | '+p.colour;if(p.expiry)ex+=' | '+p.expiry;var loose=isLoose(p);var gas=isGas(p);g.innerHTML+='<div class="prod '+(loose?'loose':'')+' '+(gas?'gas':'')+'" onclick=handleProdTap('+p.id+')><img class=prod-img src="'+imgFor(p)+'" onerror=onImgErr(this)><div class=prod-body>'+(loose?'<span class="badge looseBadge">LOOSE - '+looseUnit(p)+'</span> ':'')+(gas?'<span class="badge gasBadge">GAS</span> ':'')+'<span style="font-size:11px;color:#9AA3B2">'+(p.description||'')+ex+'</span> <span class="badge '+bc+'">'+st+'</span><br><b>'+p.name+'</b><br><small style="color:#9AA3B2">Floor: '+p.floor_stock+' '+(p.unit||'')+' | Back: '+p.backroom_stock+'</small><div style="font-weight:800">'+fmt(p.selling_price)+' / '+(p.unit||'pc')+'</div></div></div>'}if(!g.innerHTML)g.innerHTML='<p style="color:#9AA3B2">No products yet - Add in Stock.</p>'}
function findByName(n){for(var i=0;i<DB.products.length;i++)if(DB.products[i].name===n)return DB.products[i];return null}
function findKeg(){for(var i=0;i<DB.products.length;i++)if(DB.products[i].name.toLowerCase().indexOf('keg')>=0)return DB.products[i];return null}
function addKeg(type,count){count=count||1;var keg=findKeg();if(!keg){toast('No Keg');return}var size=type==='cup'?0.3:1;var price=type==='cup'?cupP():jugP();var key='KEG_'+type;var tq=size*count;if(tq>keg.floor_stock){toast('Only '+keg.floor_stock+'L left');return}cart[key]=cart[key]||{qty:0,price:0,label:type==='cup'?'Cup':'Jug'};cart[key].qty+=tq;cart[key].price+=price*count;renderCart();toast('Added '+count+' '+type);focusV()}
function addTot(count){var prod=null;for(var i=0;i<DB.products.length;i++){var nm=DB.products[i].name.toLowerCase();if(nm.indexOf('whisky')>=0||nm.indexOf('vodka')>=0||nm.indexOf('brandy')>=0||nm.indexOf('gin')>=0){prod=DB.products[i];break}}if(!prod){toast('Add Whisky / Vodka product first');return}var key='TOT_'+prod.name;var bottleQty=0.03*count;if(bottleQty>prod.floor_stock){toast('Only '+prod.floor_stock+' bottles left');return}cart[key]=cart[key]||{qty:0,price:0,label:count+' Tot '+prod.name};cart[key].qty+=bottleQty;cart[key].price+=totP()*count;renderCart();toast('Added '+count+' Tot');}
function handleProdTap(id){if(TAP_ID===id&&TAP_COUNT===1){clearTimeout(TAP_TIMER);TAP_COUNT=0;TAP_ID=null;addToCart(id);return}TAP_ID=id;TAP_COUNT=1;TAP_TIMER=setTimeout(function(){TAP_COUNT=0;TAP_ID=null;quickAddOne(id)},350);}
function quickAddOne(id){var p=null;for(var i=0;i<DB.products.length;i++)if(DB.products[i].id===id)p=DB.products[i];if(!p)return;if(isLoose(p)){addToCart(id);return;}if(isGas(p)){cart[p.name]=(cart[p.name]||0)+1;renderCart();toast('Added 1 x '+p.name);focusV();return;}if(p.name.toLowerCase().indexOf('tot')>=0){addToCart(id);return;}if(p.expiry){var exp=new Date(p.expiry);var td=new Date();td.setHours(0,0,0,0);if(exp<td){toast('BLOCKED EXPIRED');return}}if(p.name.toLowerCase().indexOf('keg')>=0){addToCart(id);return}if(1>p.floor_stock){toast('Only '+p.floor_stock+' on floor');return}cart[p.name]=(cart[p.name]||0)+1;renderCart();toast('Added 1 x '+p.name);focusV();}
function addToCart(id){var p=null;for(var i=0;i<DB.products.length;i++)if(DB.products[i].id===id)p=DB.products[i];if(!p)return;if(p.expiry){var exp=new Date(p.expiry);var td=new Date();td.setHours(0,0,0,0);if(exp<td){toast('BLOCKED EXPIRED');return}}POP_ID=id;document.getElementById('popName').innerText=p.name;document.getElementById('popInfo').innerText=(p.description||'')+(p.size?' | Size '+p.size:'')+(p.colour?' | '+p.colour:'')+' | Price '+fmt(p.selling_price)+' per '+(p.unit||'pc')+' | Floor: '+p.floor_stock+' '+(p.unit||'');document.getElementById('popImg').src=imgFor(p);document.getElementById('popQty').value=1;document.getElementById('popKsh').value='';var loose=isLoose(p);var isTot=p.name.toLowerCase().indexOf('tot')>=0;document.getElementById('popLoose').style.display=(loose||isTot)?'flex':'none';document.getElementById('popLabel').innerText=loose?'QTY IN '+looseUnit(p)+' (e.g. 0.5 / 2) - OR USE KSH BELOW':isTot?'QTY IN TOTS (e.g. 2)':'QTY';document.getElementById('pop').style.display='flex';}
function popQty(d){var e=document.getElementById('popQty');var v=parseFloat(e.value||'1')+d;if(v<0.1)v=0.1;e.value=v}
function syncQtyFromKsh(){var p=null;for(var i=0;i<DB.products.length;i++)if(DB.products[i].id===POP_ID)p=DB.products[i];if(!p)return;var ksh=parseFloat(document.getElementById('popKsh').value||'0');if(ksh>0)document.getElementById('popQty').value=(ksh/p.selling_price).toFixed(2);}
function closePop(){document.getElementById('pop').style.display='none';POP_ID=null}
let kegCup=0,kegJug=0;
function kegCh(t,d){
  if(t=='cup') kegCup=Math.max(0,kegCup+d);
  else kegJug=Math.max(0,kegJug+d);
  document.getElementById('kegCupN').textContent=kegCup;
  document.getElementById('kegJugN').textContent=kegJug;
  document.getElementById('kegTotal').textContent=(kegCup*100+kegJug*200);
}
function kegReset(){
  kegCup=0;kegJug=0;
  if(document.getElementById('kegCupN')) document.getElementById('kegCupN').textContent='0';
  if(document.getElementById('kegJugN')) document.getElementById('kegJugN').textContent='0';
  if(document.getElementById('kegTotal')) document.getElementById('kegTotal').textContent='0';
}
function kegAdd(){
  if(kegCup==0 && kegJug==0) return;
  if(kegCup>0) addKeg('cup',kegCup);
  if(kegJug>0) addKeg('jug',kegJug);
  closeKegPop(); kegReset();
}
function kegQuick(t){
  var q=parseInt(document.getElementById('kegQtyInput').value)||1;
  if(q<1) q=1;
  addKeg(t,q);
  closeKegPop();
}
function confirmPop(){var p=null;for(var i=0;i<DB.products.length;i++)if(DB.products[i].id===POP_ID)p=DB.products[i];if(!p)return;var ksh=parseFloat(document.getElementById('popKsh').value||'0');var qty=parseFloat(document.getElementById('popQty').value||'1');if(ksh>0)qty=ksh/p.selling_price;if(!qty||qty<=0){toast('Type Qty');return}if(p.name.toLowerCase().indexOf('tot')>=0){qty=qty*0.03;}if(qty>p.floor_stock){toast('Only '+p.floor_stock+' left');qty=p.floor_stock;}if(p.name.toLowerCase().indexOf('keg')>=0){ if(!window.kegFns){ window.kegFns=1; window.kegProduct=null; window.openKegPop=function(pp){ window.kegProduct=pp; kegReset(); document.getElementById('kegPop').style.display='flex'; }; window.closeKegPop=function(){ document.getElementById('kegPop').style.display='none'; }; window.chooseKeg=function(t){ closeKegPop(); addKeg(t,1); }; } openKegPop(p); closePop(); return; } cart[p.name]=(cart[p.name]||0)+qty;renderCart();toast('Added '+qty.toFixed(2)+' '+(p.unit||'')+' x '+p.name);closePop();focusV();}
function doVoiceAdd(){var box=document.getElementById('voiceBox');var v=box.value.trim().toLowerCase();if(!v)return;var toks=v.split(/[\s,]+/);var added=0;for(var i=0;i<toks.length;i++){var num=parseFloat(toks[i]);var word=toks[i+1]||'';if(!isNaN(num)&&word){var prod=null;for(var j=0;j<DB.products.length;j++)if(DB.products[j].name.toLowerCase().indexOf(word)>=0){prod=DB.products[j];break}if(prod){cart[prod.name]=(cart[prod.name]||0)+num;added++;i++;continue}}if(isNaN(num)){var prod2=null;for(var k=0;k<DB.products.length;k++)if(DB.products[k].name.toLowerCase().indexOf(toks[i])>=0){prod2=DB.products[k];break}if(prod2){cart[prod2.name]=(cart[prod2.name]||0)+1;added++}}}box.value='';renderCart();if(added)toast('Added '+added+' items to basket');else toast('Not found - tap photo instead');focusV();}
function subtotal(){var t=0;for(var k in cart){var v=cart[k];if(typeof v==='object')t+=v.price;else{var p=findByName(k);if(p)t+=v*p.selling_price}}return t}
function disc(){return parseFloat(document.getElementById('discountAmt').value||'0')}
function renderCart(){var el=document.getElementById('cartList');if(!el)return;var sub=subtotal();var d=disc();if(d>sub)d=sub;var tot=sub-d;el.innerHTML='';for(var k in cart){var v=cart[k];var line=0,label=k;if(typeof v==='object'){line=v.price;label=v.label+' '+v.qty.toFixed(2)}else{var p=findByName(k);if(!p)continue;line=v*p.selling_price;label=v.toFixed(2)+' '+(p.unit||'')+' x '+k}el.innerHTML+='<div style="display:flex;justify-content:space-between;padding:8px 0;border-bottom:1px solid #2A2F3A"><span>'+label+'</span><span><b>'+fmt(line)+'</b> <button onclick="removeCart(\''+k+'\')" style="background:#FEE2E2;border:1px solid #000;border-radius:4px;font-weight:800">X</button></span></div>'}if(!Object.keys(cart).length)el.innerHTML='<p style="color:#9AA3B2">Basket empty</p>';document.getElementById('cartSubtotal').innerText=fmt(sub);document.getElementById('cartTotal').innerText=fmt(tot);document.getElementById('receiptTotal').innerText=fmt(tot);var lines=[];for(var kk in cart){var vv=cart[kk];if(typeof vv==='object')lines.push(vv.label+' '+vv.qty.toFixed(2)+' - '+fmt(vv.price));else{var pp=findByName(kk);if(pp)lines.push(vv.toFixed(2)+' '+(pp.unit||'')+' x '+kk+' - '+fmt(pp.selling_price*vv))}}document.getElementById('receiptText').innerText=lines.join('\n')||'No items yet.';document.getElementById('receiptTime').innerText=new Date().toLocaleString('en-KE');updateReceiptCashier();}
function removeCart(k){delete cart[k];renderCart();focusV()}
function clearCart(){cart={};document.getElementById('discountAmt').value='0';renderCart();focusV()}
function fillCredit(){var due=document.getElementById('creditDue');if(due&&!due.value){var d=new Date();d.setDate(d.getDate()+7);due.value=d.toISOString().split('T')[0]}}
async function payNow(method,conf){if(method==='Credit'&&!conf){document.getElementById('creditSellBox').classList.remove('hidden');document.getElementById('mpesaBox').classList.add('hidden');fillCredit();return}if(method==='M-Pesa'&&!conf){document.getElementById('mpesaBox').classList.remove('hidden');document.getElementById('creditSellBox').classList.add('hidden');return}var sub=subtotal();var d=disc();if(d>sub)d=sub;var tot=sub-d;var items=[];for(var k in cart){var v=cart[k];if(typeof v==='object'){var pid=null;if(k.startsWith('KEG_'))pid=findKeg()?findKeg().id:null;else if(k.startsWith('TOT_')){var nm=k.replace('TOT_','');for(var ti=0;ti<DB.products.length;ti++)if(DB.products[ti].name===nm)pid=DB.products[ti].id;}items.push({product_id:pid,qty:v.qty,custom_price:v.price/v.qty})}else{var p=findByName(k);if(p)items.push({product_id:p.id,qty:v})}}if(!tot&&!sub){toast('Basket empty');return}var cashier=localStorage.getItem('dukaSmart_name')||document.getElementById('cashierName').value||'Owner';var cn='',cp='',due='';if(method==='Credit'){cn=document.getElementById('creditCustName').value.trim();cp=document.getElementById('creditCustPhone').value.trim();due=document.getElementById('creditDue').value;if(!cn){toast('Type Customer Name');return}if(!cp){toast('Type Phone');return}}if(method==='M-Pesa'){
  if(method==='M-Pesa'){
  var mp=(document.getElementById('mpesaPhone')||{}).value||'';
  if(!mp) mp=prompt('Enter Mpesa number 254...')||'';
  if(!mp){ toast('Type Mpesa phone'); return; }
  var code = prompt('Enter M-Pesa Code from customer SMS (e.g. QK123ABCDEF):');
  if(!code || code.trim().length < 10){ alert('Enter valid M-Pesa code'); return; }
  code = code.trim().toUpperCase();
  try{
    var r=await fetch('/api/sell',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items:items,payment_type:'M-Pesa',customer_name:cn,customer_phone:mp,mpesa_code:code,due_date:due,discount:d,cashier:cashier,shop_id:CURRENT_SHOP})});
    var dd=await r.json();
    if(!dd.ok){ document.getElementById('sellMsg').innerHTML='<div style="background:#FEE2E2;color:#991B1B;padding:10px;border-radius:8px">'+dd.error+'</div>'; return; }
    document.getElementById('sellMsg').innerHTML='<div style="background:#D1FAE5;color:#065F46;padding:10px;border-radius:8px">✅ Sale Complete: '+fmt(dd.total)+' | M-Pesa: '+code+' | '+dd.receipt+'</div>';
    cart={}; document.getElementById('discountAmt').value='0'; document.getElementById('sellCustPhone').value=''; document.getElementById('mpesaBox').classList.add('hidden'); document.getElementById('mpesaBox').style.display='none';
    renderCart(); await refresh();
    if(document.getElementById('autoPrintChk').checked) setTimeout(function(){window.print()},600);
    focusV();
  }catch(e){ document.getElementById('sellMsg').innerHTML='Network: '+e }
  return;
}
}try{var r=await fetch('/api/sell',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items:items,payment_type:method,customer_name:cn,customer_phone:cp,due_date:due,discount:d,cashier:cashier,shop_id:CURRENT_SHOP})});var dd=await r.json();if(!dd.ok){document.getElementById('creditSellBox').style.display='none';document.getElementById('mpesaBox').style.display='none';document.getElementById('sellMsg').innerHTML='<div style="background:#FEE2E2;color:#991B1B;padding:10px;border-radius:8px">'+dd.error+'</div>';return}document.getElementById('sellMsg').innerHTML='<div style="background:#D1FAE5;color:#065F46;padding:10px;border-radius:8px">Sale Complete: '+fmt(dd.total)+' | '+dd.receipt+'</div>';cart={};document.getElementById('discountAmt').value='0';document.getElementById('creditCustName').value='';document.getElementById('creditCustPhone').value='';renderCart();document.getElementById('creditSellBox').classList.add('hidden');document.getElementById('creditSellBox').style.display='none';document.getElementById('mpesaBox').classList.add('hidden');document.getElementById('mpesaBox').style.display='none';await refresh();if(document.getElementById('autoPrintChk').checked)setTimeout(function(){window.print()},600);focusV()}catch(e){document.getElementById('sellMsg').innerHTML='Network: '+e}}
var vb=document.getElementById('voiceBox');if(vb){vb.addEventListener('keydown',function(e){if(e.key==='Enter'){e.preventDefault();doVoiceAdd()}})}
async function quickAddProduct(){
  var n=document.getElementById('npName').value.trim();
  var buy=parseFloat(document.getElementById('npBuy').value||'0');
  var sell=parseFloat(document.getElementById('npSell').value||'0');
  var backVal=document.getElementById('npBack').value;
  if(!n||!sell){toast('Fill Name + Selling');return}
  if(backVal===''||backVal===null){toast('Fill Backroom Qty');return}
  var back=parseFloat(backVal);
  var unit=document.getElementById('npUnit').value||'pcs';
  var desc=document.getElementById('npDesc').value||'';
  var batch=document.getElementById('npBatch').value||'';
  if(batch) desc=desc+' | Batch: '+batch;
  var img=document.getElementById('npImageUrl').value.trim()||pendingImage||'';
  var r=await fetch('/api/products',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,unit:unit,buying_price:buy,selling_price:sell,stock:0,backroom:back,description:desc,reorder_level:parseFloat(document.getElementById('npLow').value||'10'),size:document.getElementById('npSize').value||'',colour:document.getElementById('npColour').value||'',expiry:document.getElementById('npExpiry').value||'',category:SHOP,shop_id: CURRENT_SHOP==='all' ? (localStorage.getItem('dukaSmart_shop_id') || 'shop1') : CURRENT_SHOP,image_url:img})});
  var dd=await r.json();if(!dd.ok){toast('Failed');return}
  toast('Added To Backroom: '+back+' '+unit+' x '+n);clearAddProduct();await refresh();go('stock')
}
function renderStock(){
  if(!DB)return;
  var q=(document.getElementById('stockSearch').value||'').toLowerCase();
  var body=document.getElementById('stockBody');if(!body)return;
  var low=0,tc=0,tp=0;var allProds=DB.products;
  for(var i=0;i<allProds.length;i++){var pp=allProds[i];if(pp.floor_stock<=pp.reorder_level)low++;var sq=(pp.floor_stock||0)+(pp.backroom_stock||0);tc+=sq*(pp.buying_price||0);tp+=(pp.selling_price-pp.buying_price)*sq}
  document.getElementById('stTotal').innerText=allProds.length;document.getElementById('stLow').innerText=low;document.getElementById('stProfit').innerText=fmt(tp);document.getElementById('stCost').innerText=fmt(tc);
  body.innerHTML='';
  var num=0;var list=sortLooseFirst(allProds);
  for(var k=0;k<list.length;k++){
    var p=list[k];if(p.name.toLowerCase().indexOf(q)<0)continue;num++;
    var st=p.floor_stock===0?'Out':p.floor_stock<=p.reorder_level?'Low':'Good';
    var bc=st==='Out'?'bad':st==='Low'?'warn':'ok';
    var rowCls=st==='Out'?'style="background:#3A1515"':st==='Low'?'style="background:#3A2E12"':'';
    var exp=p.expiry||'-';if(p.expiry&&new Date(p.expiry)<new Date())exp+=' EXPIRED';
    var loose=isLoose(p);var gas=isGas(p);
    var sold=parseFloat(p.sold_total||0);
    var soldTxt=fmt((parseFloat(p.floor_stock||0)+parseFloat(p.backroom_stock||0))*parseFloat(p.buying_price||0));
    body.innerHTML+='<tr '+rowCls+'><td style="position:relative;text-align:center"><div style="position:relative;width:54px;height:54px;margin:auto"><img class=thumb src="'+imgFor(p)+'" onerror=onImgErr(this) style="width:54px;height:54px"><button onclick="editPhoto('+p.id+')" title="Add Photo" style="position:absolute;right:-6px;bottom:-6px;background:#EAB308;color:#111;border:1px solid #000;border-radius:50%;width:22px;height:22px;font-weight:900;cursor:pointer;font-size:14px;line-height:1">+</button></div></td><td style="font-size:12px;color:#9AA3B2">'+num+'</td><td style="font-size:13px"><b style="font-size:13px">'+p.name+'</b>'+(loose?' <span class="badge looseBadge" style="font-size:10px;padding:2px 6px">LOOSE</span>':'')+(gas?' <span class="badge gasBadge" style="font-size:10px;padding:2px 6px">GAS</span>':'')+'<br><small style="color:#9AA3B2;font-size:11px">'+(p.description||'-')+'</small></td><td style="font-size:12px">'+(p.colour||'-')+'<br><small style="color:#9AA3B2">'+(p.size||'-')+'</small></td><td style="font-size:12px">'+exp+'</td><td style="font-size:13px"><b style="color:#34D399">'+p.floor_stock+' '+(p.unit||'')+'</b></td><td style="font-size:13px"><b style="color:#60A5FA">'+p.backroom_stock+' '+(p.unit||'')+'</b></td><td style="font-size:12px"><b>'+soldTxt+'</b><br><small style="color:#9AA3B2">sold</small></td><td><span class="badge '+bc+'" style="font-size:11px;padding:3px 7px">'+st+'</span><br><small style="color:#9AA3B2;font-size:10px">Alert ≤ '+p.reorder_level+'</small></td><td class=co style="font-size:12px">'+fmt(p.buying_price)+'</td><td class=cb style="font-size:12px">'+fmt(p.selling_price)+'</td><td><div class="flex" style="gap:4px;flex-wrap:wrap"><button class="btn bgreen" style="padding:6px 8px;font-size:11px" onclick="moveToFloor('+p.id+',\''+p.name+'\')">→ Floor</button><button class="btn bgold" style="padding:6px 8px;font-size:11px" onclick="editProduct('+p.id+',\''+p.name+'\','+p.buying_price+','+p.selling_price+','+p.reorder_level+')">✏️ Edit</button><button class="btn bred" style="padding:6px 8px;font-size:11px" onclick="deleteProduct('+p.id+',\''+p.name+'\')">X</button></div></td></tr>'
  }
}
async function deleteProduct(id,name){showConfirm('Delete '+name+'?', async function(){;await fetch('/api/products/delete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id})});toast('Deleted');await refresh();});}
async function addBackroom(id,name){var q=parseFloat(prompt('Add how much to BACKROOM for '+name+'?','10')||'0');if(!q)return;await fetch('/api/products/backroom',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id,qty:q})});toast('Added '+q+' to Backroom');await refresh();}
var MOVE_ID=null;function moveToFloor(id,name){MOVE_ID=id;document.getElementById('movePopSub').innerText=name;document.getElementById('movePopQty').value=5;document.getElementById('movePop').style.display='flex';setTimeout(function(){document.getElementById('movePopQty').focus();document.getElementById('movePopQty').select()},50);}function closeMovePop(){document.getElementById('movePop').style.display='none';MOVE_ID=null;}async function confirmMovePop(){var q=parseFloat(document.getElementById('movePopQty').value||'0');if(!q){toast('Type qty');return;}var mid=MOVE_ID;closeMovePop();await fetch('/api/products/move',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:mid,qty:q})});toast('Moved '+q+' to Floor');await refresh();}
async function addCustomerDirect(){var n=document.getElementById('newCustName').value.trim();var amt=parseFloat(document.getElementById('newCustAmt').value||'0');if(!n||!amt){toast('Fill Name + Amount');return}var due=document.getElementById('newCustDue').value||'';if(!due){var d=new Date();d.setDate(d.getDate()+7);due=d.toISOString().split('T')[0]}await fetch('/api/customers',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,phone:document.getElementById('newCustPhone').value||'',amount:amt,limit:parseFloat(document.getElementById('newCustLimit').value||'5000'),due_date:due})});toast('Customer added');document.getElementById('newCustName').value='';document.getElementById('newCustPhone').value='';document.getElementById('newCustAmt').value='';await refresh();go('credit')}
function renderCredit(){if(!DB)return;var owed=0;for(var j=0;j<DB.customers.length;j++)owed+=DB.customers[j].total_owed;document.getElementById('cOwed').innerText=fmt(owed);document.getElementById('cCount').innerText=DB.customers.length;var h='';for(var m=0;m<DB.customers.length;m++){var c=DB.customers[m];var taken=(c.created_at||'').slice(0,10);h+='<tr><td>'+(m+1)+'</td><td><b>'+c.name+'</b><br><small>'+(c.phone||'')+'</small></td><td class=co><b>'+fmt(c.total_owed)+'</b></td><td>'+fmt(c.credit_limit)+'</td><td><small>'+(taken||'-')+'</small></td><td><b>'+(c.created_at||'').slice(0,16)+'</b></td><td>'+(c.due_date||'-')+'</td><td><div class="flex"><button class="btn bblue" onclick="openPay('+c.id+',\''+c.name+'\','+c.total_owed+')">Pay</button><button class="btn bgreen" onclick="remindWhatsApp(\''+c.name+'\',\''+(c.phone||'')+'\','+c.total_owed+',\''+(c.due_date||'')+'\')">WhatsApp</button><button class="btn bdark" onclick="remindSMS(\''+c.name+'\',\''+(c.phone||'')+'\','+c.total_owed+',\''+(c.due_date||'')+'\')">SMS</button><button class="btn bred" onclick="deleteCustomer('+c.id+',\''+c.name+'\')">X</button></div></td></tr>'}document.getElementById('creditBody').innerHTML=h}
function remindMsg(name,owed,due){return 'Hi '+name+', this is '+getShop()+'. Friendly reminder: you owe '+fmt(owed)+' for credit taken. Due: '+(due||'soon')+'. Please pay. Thank you!';}
function remindWhatsApp(name,phone,owed,due){if(!phone){toast('No phone for '+name);return}var clean=phone.replace(/[^0-9]/g,'');if(clean.startsWith('0'))clean='254'+clean.slice(1);window.open('https://wa.me/'+clean+'?text='+encodeURIComponent(remindMsg(name,owed,due)),'_blank');}
function remindSMS(name,phone,owed,due){if(!phone){toast('No phone for '+name);return}window.open('sms:'+phone+'?body='+encodeURIComponent(remindMsg(name,owed,due)),'_blank');}
function setPayMethod(m){PAY_METHOD=m;document.getElementById('payCashBtn').style.background=m==='Cash'?'#2563EB':'#111';document.getElementById('payMpesaBtn').style.background=m==='M-Pesa'?'#12B981':'#111';}
function openPay(id,name,owed){PAY_ID=id;PAY_METHOD='Cash';setPayMethod('Cash');document.getElementById('payPopName').innerText='Pay - '+name;document.getElementById('payPopOwed').innerText='Owes '+fmt(owed);document.getElementById('payPopAmt').value=owed;document.getElementById('payPop').style.display='flex';}
function closePayPop(){document.getElementById('payPop').style.display='none';PAY_ID=null;}
async function confirmPayPop(){var amt=parseFloat(document.getElementById('payPopAmt').value||'0');if(!amt){toast('Type Amount');return}await fetch('/api/credit/pay',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({customer_id:PAY_ID,amount:amt,method:PAY_METHOD})});toast('Paid '+fmt(amt)+' via '+PAY_METHOD);closePayPop();await refresh();}
async function deleteCustomer(id,name){showConfirm('Delete '+name+'?', async function(){await fetch('/api/customers/delete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id})});toast('Deleted');await refresh();});}
function renderReports(){if(!DB)return;var t=DB.today;document.getElementById('rSales').innerText=fmt(t.sales);document.getElementById('rCost').innerText=fmt(t.cost);document.getElementById('rExp').innerText=fmt(t.expenses);document.getElementById('rProfit').innerText=fmt(t.profit);var mx2=1;for(var k=0;k<DB.week.sales.length;k++)if(DB.week.sales[k]>mx2)mx2=DB.week.sales[k];var hh2='';for(var j=0;j<DB.week.labels.length;j++){var hgt=Math.round((DB.week.sales[j]/mx2)*90)+22;hh2+='<div class=bar-col><div class=bar style="height:'+hgt+'px;background:'+(DB.week.sales[j]>0?'#2563EB':'#2A2F3A')+'"></div><div class=bar-label>'+DB.week.labels[j]+'<br>'+fmt(DB.week.sales[j])+'</div></div>'}document.getElementById('chartReports').innerHTML=hh2;var mxP2=1;for(var kp2=0;kp2<DB.week.profit.length;kp2++)if(DB.week.profit[kp2]>mxP2)mxP2=DB.week.profit[kp2];var hp2='';for(var jp2=0;jp2<DB.week.labels.length;jp2++){var hhp2=Math.round((DB.week.profit[jp2]/mxP2)*90)+22;hp2+='<div class=bar-col><div class=bar style="height:'+hhp2+'px;background:'+(DB.week.profit[jp2]>0?'#7C3AED':'#2A2F3A')+'"></div><div class=bar-label>'+DB.week.labels[jp2]+'<br>'+fmt(DB.week.profit[jp2])+'</div></div>'}document.getElementById('chartProfitReports').innerHTML=hp2;var h='';for(var i=0;i<DB.sales.length;i++){var s=DB.sales[i];var cust=s.customer_name||'Walk-in';var custStyle=s.payment_type==='Credit'?'style="font-weight:800;color:#FBBF24"':'';h+='<tr><td>'+(s.sale_date||'').slice(0,10)+'</td><td>'+(s.sale_date||'').slice(11,16)+'</td><td '+custStyle+'>'+cust+'</td><td>'+(s.items||'-')+'</td><td>'+s.payment_type+'</td><td class=cb>'+fmt(s.total_amount)+'</td><td class=cg>'+fmt(s.total_profit)+'</td><td>'+(s.cashier||'Owner')+'</td></tr>'}document.getElementById('salesTable').innerHTML=h||'<tr><td colspan=8>No sales</td></tr>';var eh='';for(var j=0;j<DB.expenses.length;j++){var e=DB.expenses[j];eh+='<tr><td>'+(j+1)+'</td><td>'+e.date+'</td><td>'+e.title+'</td><td>'+e.category+'</td><td class=cr>'+fmt(e.amount)+'</td><td><button onclick=deleteExpense('+e.id+') style="background:#FEE2E2;font-weight:800;border-radius:4px">X</button></td></tr>'}document.getElementById('expTable').innerHTML=eh}
async function deleteExpense(id){showConfirm('Delete?', async function(){await fetch('/api/expenses/delete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id})});toast('Deleted');await refresh();});}
function openExpensePop(){ document.getElementById('expenseTitleInput').value=''; document.getElementById('expenseAmountInput').value=''; document.getElementById('expenseCatInput').value='Rent'; document.getElementById('expensePop').style.display='flex'; } function closeExpensePop(){ document.getElementById('expensePop').style.display='none'; } async function saveExpensePop(){ var t=document.getElementById('expenseTitleInput').value.trim(); var a=parseFloat(document.getElementById('expenseAmountInput').value||'0'); var c=document.getElementById('expenseCatInput').value; if(!t||!a){ toast('Fill title + amount'); return; } await fetch('/api/expenses',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({title:t,amount:a,category:c})}); toast('Expense added'); closeExpensePop(); await refresh(); }
async function addExpenseDirect(){var t=document.getElementById('expTitle').value.trim();var a=parseFloat(document.getElementById('expAmt').value||'0');if(!t||!a){toast('Fill title + amount');return}await fetch('/api/expenses',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({title:t,amount:a,category:document.getElementById('expCategory').value})});toast('Expense added');document.getElementById('expTitle').value='';document.getElementById('expAmt').value='';await refresh()}
async function loadClosing(){var box=document.getElementById('closingBox');box.innerHTML='Loading...';try{var r=await fetch('/api/closing?shop_id='+CURRENT_SHOP);var d=await r.json();box.innerHTML='<div style="background:#1D212B;border:1px solid #2A2F3A;padding:14px;border-radius:8px"><div style="font-size:26px;font-weight:800">KSh '+d.total_sales+'</div><div>'+d.orders+' orders - '+d.items+' items</div><div class="flex mt"><div style="background:#0E5A3E;padding:10px;flex:1;text-align:center;font-weight:800;border-radius:8px">Cash<br>KSh '+d.cash+'</div><div style="background:#1E3A8A;padding:10px;flex:1;text-align:center;font-weight:800;border-radius:8px">M-Pesa<br>KSh '+d.mpesa+'</div><div style="background:#7C2D12;padding:10px;flex:1;text-align:center;font-weight:800;border-radius:8px">Credit<br>KSh '+d.credit+'</div></div><div class=mt>Expenses KSh '+d.expenses+' | Profit KSh '+d.profit+'</div></div>'}catch(e){box.innerHTML='Failed: '+e}}
async function renderPredict(){if(!DB)return;var info=T[SHOP]||T.duka;document.getElementById('advList').innerHTML='<div class=card><b>OPPORTUNITY - '+info.label+'</b><p>'+info.predict+'</p></div><div class=card><b>WARNING - Low Stock</b><p>'+DB.today.low_names+'</p></div>';var box=document.getElementById('deadstockBox');box.innerHTML='Loading...';try{var r=await fetch('/api/deadstock');var d=await r.json();document.getElementById('deadstockTotal').innerText=fmt(d.total_tied);if(!d.items.length){box.innerHTML='<div style="background:#0E5A3E;padding:12px;font-weight:700;border-radius:8px">No deadstock! Everything is moving.</div>';return}var h='';for(var i=0;i<d.items.length;i++){var it=d.items[i];h+='<div style="display:flex;justify-content:space-between;padding:10px;border-bottom:1px solid #2A2F3A"><div><b>'+it.name+'</b><br><small>'+(it.never?'NEVER SOLD':it.days+' days no sale')+' - Stock: '+it.stock+'</small></div><div><b class=cr>'+fmt(it.tied)+' tied</b></div></div>'}box.innerHTML=h}catch(e){box.innerHTML='Failed: '+e}}
async function addSupplierDirect(){var n=document.getElementById('newSupName').value.trim();if(!n){toast('Fill Name');return}await fetch('/api/suppliers',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,location:document.getElementById('newSupLoc').value||'',phone:document.getElementById('newSupPhone').value||''})});toast('Supplier saved');document.getElementById('newSupName').value='';document.getElementById('newSupLoc').value='';document.getElementById('newSupPhone').value='';await refresh()}
function renderSuppliers(){if(!DB)return;var h='';for(var i=0;i<DB.suppliers.length;i++){var s=DB.suppliers[i];h+='<tr><td>'+(i+1)+'</td><td><b>'+s.name+'</b></td><td>'+s.location+'</td><td>'+s.phone+'</td><td><button class="btn bred" onclick="deleteSupplier('+s.id+',\''+s.name+'\')">X</button></td></tr>'}document.getElementById('supBody').innerHTML=h;renderOrderList()}
async function deleteSupplier(id,name){showConfirm('Delete '+name+'?', async function(){await fetch('/api/suppliers/delete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id})});toast('Deleted');await refresh();});}
function addToOrderListFree(){var item=document.getElementById('ordItemName').value.trim();if(!item){toast('Type Item');return}orderList.push({name:item,qty:document.getElementById('ordQty').value||'1',desc:document.getElementById('ordDesc').value||''});renderOrderList();toast('Added: '+item);document.getElementById('ordItemName').value='';document.getElementById('ordQty').value='10';document.getElementById('ordDesc').value='';}
function renderOrderList(){var box=document.getElementById('orderListBox');if(!box)return;if(!orderList.length){box.innerHTML='<p style="color:#9AA3B2">Order list empty</p>';return}var h='<table><tr><th>#</th><th>Item</th><th>Qty</th><th>Desc</th><th></th></tr>';for(var i=0;i<orderList.length;i++){var it=orderList[i];h+='<tr><td>'+(i+1)+'</td><td><b>'+it.name+'</b></td><td>'+it.qty+'</td><td>'+(it.desc||'-')+'</td><td><button onclick=removeOrderItem('+i+')>X</button></td></tr>'}h+='</table>';box.innerHTML=h}
function removeOrderItem(i){orderList.splice(i,1);renderOrderList()}
function buildOrderMsg(){var sn=document.getElementById('ordSupName').value.trim();var lines=[];for(var i=0;i<orderList.length;i++)lines.push((i+1)+'. '+orderList[i].qty+' x '+orderList[i].name+' - '+(orderList[i].desc||''));return 'Hi '+sn+', this is '+getShop()+'. New Order:\n'+lines.join('\n')+'\nPlease confirm. Thank you!';}
function clearOrderForm(){orderList=[];renderOrderList();document.getElementById('ordSupName').value='';document.getElementById('ordSupPhone').value='';document.getElementById('ordItemName').value='';document.getElementById('ordQty').value='10';document.getElementById('ordDesc').value='';}
function sendOrderWhatsApp(){var sn=document.getElementById('ordSupName').value.trim();var sp=document.getElementById('ordSupPhone').value.trim();if(!sn||!sp){toast('Fill Supplier Name + Phone');return}if(!orderList.length){toast('Order empty');return}var clean=sp.replace(/[^0-9]/g,'');if(clean.startsWith('0'))clean='254'+clean.slice(1);window.open('https://wa.me/'+clean+'?text='+encodeURIComponent(buildOrderMsg()),'_blank');toast('Order sent WhatsApp');clearOrderForm();}
function sendOrderSMS(){var sn=document.getElementById('ordSupName').value.trim();var sp=document.getElementById('ordSupPhone').value.trim();if(!sn||!sp){toast('Fill Supplier Name + Phone');return}if(!orderList.length){toast('Order empty');return}window.open('sms:'+sp+'?body='+encodeURIComponent(buildOrderMsg()),'_blank');toast('Order sent SMS');clearOrderForm();}
async function addStaffDirect(){var n=document.getElementById('newStaffName').value.trim();if(!n){toast('Fill staff name');return}var ph=document.getElementById('newStaffPhone');var phone=ph?ph.value.trim():'';var role=document.getElementById('newStaffRole').value;var pin=document.getElementById('newStaffPin').value||'';var sal=parseFloat(document.getElementById('newStaffSalary').value||'0');if(!phone){toast('Fill staff Phone - they need it to login');return}var r1=await fetch('/api/users/add',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,phone:phone,role:role.toLowerCase(),password:pin})});var j1=await r1.json();if(!r1.ok){toast(j1.error||'Failed - maybe phone already used');return}try{await fetch('/api/staff',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({name:n,role:role,pin:pin,salary:sal})})}catch(e){}toast('Staff added - they can now login with '+phone+' / '+pin);document.getElementById('newStaffName').value='';if(ph)ph.value='';await refresh();}
function renderStaff(){if(!DB)return;var h='';for(var k=0;k<DB.staff.length;k++){var s=DB.staff[k];h+='<tr><td>'+(k+1)+'</td><td><b>'+s.name+'</b></td><td>'+s.role+'</td><td>'+s.pin+'</td><td>'+fmt(s.salary)+'</td><td>'+(s.last_paid||'Never')+'</td><td><button class="btn bgreen" onclick="paySalary('+s.id+',\''+s.name+'\','+s.salary+')">Pay</button></td><td><button class="btn bred" onclick="deleteStaff('+s.id+',\''+s.name+'\')">Remove</button></td></tr>'}document.getElementById('staffBody').innerHTML=h;var pb=document.getElementById('payrollBox');if(!DB.payroll.length){pb.innerHTML='No payroll yet';return}var ph='<table><tr><th>Date</th><th>Staff</th><th>Amount</th><th>Method</th></tr>';for(var j=0;j<DB.payroll.length;j++){var pr=DB.payroll[j];ph+='<tr><td>'+pr.date+'</td><td>'+pr.staff_name+'</td><td>'+fmt(pr.amount)+'</td><td>'+pr.method+'</td></tr>'}ph+='</table>';pb.innerHTML=ph}
async function paySalary(id,name,salary){var amt=parseFloat(prompt('Pay salary to '+name+'?',salary)||'0');if(!amt)return;await fetch('/api/staff/pay',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({staff_id:id,amount:amt,method:'Cash'})});toast('Paid');await refresh()}
async function deleteStaff(id,name){showConfirm('Remove '+name+'?', async function(){await fetch('/api/staff/delete',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({id:id})});toast('Removed');await refresh();});}
function exportCSV(type){window.open('/api/export?type='+type+'&shop_id='+CURRENT_SHOP,'_blank');toast('Exporting '+type);}
load();
function toggleGas(){
  var show = document.getElementById('gasToggle').checked;
  var box = document.getElementById('gasBox');
  if(box) box.style.display = show ? 'block' : 'none';
  localStorage.setItem('showGas', show ? '1' : '0');
}
setTimeout(function(){
  var saved = localStorage.getItem('showGas');
  var t = document.getElementById('gasToggle');
  var box = document.getElementById('gasBox');
  if(saved=='1' && t && box){ t.checked=true; box.style.display='block'; }
}, 300);
// === GAS MANAGER - EDITABLE ===
var defaultGas = [
  {brand:'K-Gas', size:'6', kind:'Refill', price:1270},
  {brand:'K-Gas', size:'6', kind:'New', price:1350},
  {brand:'Progas', size:'6', kind:'Refill', price:1270},
  {brand:'Progas', size:'6', kind:'New', price:1350},
  {brand:'K-Gas', size:'13', kind:'Refill', price:2450},
  {brand:'K-Gas', size:'13', kind:'New', price:2950}
];
function getGasItems(){
  try{ var s = localStorage.getItem('gasItems'); if(s) return JSON.parse(s); }catch(e){}
  return defaultGas;
}
function renderGas(){
  var items = getGasItems();
  var list = document.getElementById('gasList');
  if(!list) return;
  list.innerHTML = items.map(function(g){
    return "<button onclick=\"addGas('"+g.brand+" "+g.size+"kg "+g.kind+"',"+g.price+")\" style='padding:10px;background:#fff;color:#111;border:1px solid #111;border-radius:8px;font-weight:700'>"+g.brand+" "+g.size+"kg "+g.kind+"<br>Ksh "+g.price+"</button>";
  }).join('');
}
function renderGasEdit(){
  var items = getGasItems();
  var el = document.getElementById('gasEditList');
  if(!el) return;
  el.innerHTML = items.map(function(g,i){
    return "<div style='display:grid;grid-template-columns:1fr 50px 70px 70px 30px;gap:4px;margin-bottom:5px'>"
    + "<input id='gBrand"+i+"' value='"+g.brand+"' placeholder='K-Gas' style='padding:8px;border-radius:6px;border:1px solid #333;background:#000;color:#fff'>"
    + "<input id='gSize"+i+"' value='"+g.size+"' placeholder='6' style='padding:8px;border-radius:6px;border:1px solid #333;background:#000;color:#fff'>"
    + "<select id='gKind"+i+"' style='padding:8px;border-radius:6px;background:#000;color:#fff'><option "+(g.kind=='Refill'?'selected':'')+">Refill</option><option "+(g.kind=='New'?'selected':'')+">New</option></select>"
    + "<input id='gPrice"+i+"' type='number' value='"+g.price+"' placeholder='1270' style='padding:8px;border-radius:6px;border:1px solid #333;background:#000;color:#fff'>"
    + "<button onclick='delGasItem("+i+")' style='background:#ef4444;color:#fff;border:none;border-radius:6px'>X</button></div>";
  }).join('');
}
function saveGasItems(){
  var items = getGasItems();
  var out = items.map(function(g,i){
    return {brand: document.getElementById('gBrand'+i).value || 'K-Gas', size: document.getElementById('gSize'+i).value || '6', kind: document.getElementById('gKind'+i).value, price: parseInt(document.getElementById('gPrice'+i).value)||0};
  });
  localStorage.setItem('gasItems', JSON.stringify(out));
  renderGas(); renderGasEdit();
  // saved quietly - no popup
}
function addGasItem(){
  var items = getGasItems(); items.push({brand:'K-Gas', size:'6', kind:'Refill', price:1270});
  localStorage.setItem('gasItems', JSON.stringify(items));
  renderGasEdit();
}
function delGasItem(i){
  var items = getGasItems(); items.splice(i,1);
  localStorage.setItem('gasItems', JSON.stringify(items));
  renderGas(); renderGasEdit();
}
renderGas(); renderGasEdit();
document.addEventListener('keydown', function(e){
  var el = document.activeElement;
  if(!el || el.tagName !== 'INPUT') return;

  // Find all inputs you can see on this page
  var all = Array.from(document.querySelectorAll('input')).filter(function(i){
    return i.offsetParent !== null;
  });
  var i = all.indexOf(el);
  if(i < 0) return;

  // ENTER = click the green button in same section
  if(e.key === 'Enter'){
    var container = el.closest('div.card') || el.closest('div') || document;
    var btn = container.querySelector('button.bgreen, button.btn.bgreen, button.bgold');
    // For Add Product, specifically click Add To Backroom
    if(el.id && el.id.startsWith('np')){
      var addBtn = document.querySelector("button[onclick*='quickAddProduct']");
      if(addBtn){ addBtn.click(); return; }
    }
    if(btn) btn.click();
  }

  // ARROWS = move to next / prev visible box
  if(e.key === 'ArrowDown' || e.key === 'ArrowRight'){
    if(i < all.length - 1){ e.preventDefault(); all[i+1].focus(); }
  }
  if(e.key === 'ArrowUp' || e.key === 'ArrowLeft'){
    if(i > 0){ e.preventDefault(); all[i-1].focus(); }
  }
});
</script>
<!-- SMALL CONFIRM BOX -->
<div id="confirmBox" style="display:none; position:fixed; top:0; left:0; width:100%; height:100%; background:rgba(0,0,0,0.5); z-index:9999; justify-content:center; align-items:center;">
  <div style="background:white; padding:20px; border-radius:12px; width:280px; text-align:center; box-shadow:0 5px 20px rgba(0,0,0,0.3);">
    <p id="confirmText" style="font-size:16px; margin:0 0 15px 0; color:#333;">Delete?</p>
    <button onclick="closeConfirm()" style="padding:8px 18px; border:1px solid #ccc; background:#f1f1f1; border-radius:8px; margin-right:10px;">Cancel</button>
    <button onclick="doConfirmDelete()" style="padding:8px 18px; border:none; background:#e53935; color:white; border-radius:8px;">Delete</button>
  </div>
</div>

<script>
let pendingDeleteFn = null;

function showConfirm(message, fn){
  document.getElementById('confirmText').innerText = message;
  pendingDeleteFn = fn;
  let box = document.getElementById('confirmBox');
  box.style.display = 'flex';
}
function closeConfirm(){
  document.getElementById('confirmBox').style.display = 'none';
  pendingDeleteFn = null;
}
function doConfirmDelete(){
  document.getElementById('confirmBox').style.display = 'none';
  if(pendingDeleteFn) pendingDeleteFn();
  pendingDeleteFn = null;
}
// Close if you tap outside the box
document.getElementById('confirmBox').addEventListener('click', function(e){
  if(e.target.id === 'confirmBox') closeConfirm();
});
// AUTO POPUP FOR CREDIT / MPESA - No need to edit buttons
function openPayPop(type){
  let pop = document.getElementById('payPop');
  if(!pop) return;
    if(type=='credit' || type=='mpesa'){
    pop.style.display='none';
  } else {
    pop.style.display='flex';
  }
  let c = document.getElementById('creditSellBox');
  let m = document.getElementById('mpesaBox');
  if(c) c.style.display='none';
  if(m) m.style.display='none';
  if(type=='credit' && c){
    c.style.display='block';
    c.style.position='fixed';
    c.style.top='50%'; c.style.left='50%';
    c.style.transform='translate(-50%,-50%)';
    c.style.zIndex='300';
    c.style.width='92%'; c.style.maxWidth='420px';
    c.style.background='#fff'; c.style.padding='20px'; c.style.borderRadius='16px';
  }
  if(type=='mpesa'){
    let mp = document.getElementById('mpesaSimplePop');
    if(!mp){
      mp = document.createElement('div');
      mp.id='mpesaSimplePop';
      mp.innerHTML = '<div style="background:#fff;color:#111;padding:20px;border-radius:16px;width:92%;max-width:380px;position:fixed;top:50%;left:50%;transform:translate(-50%,-50%);z-index:300"><b style="font-size:18px">M-Pesa Payment</b><br><br><label>Customer Phone</label><input id="mpesaSimplePhone" placeholder="0722..." style="width:100%;padding:14px;border:1px solid #111;border-radius:8px;font-size:16px" /><br><br><label>M-Pesa Code</label><input id="mpesaSimpleCode" placeholder="e.g QK7X123ABC" style="width:100%;padding:14px;border:1px solid #111;border-radius:8px;font-size:16px" /><p style="font-size:12px;color:#666">Customer pays to your Till first, then type the code from SMS here.</p><button onclick="sendMpesaSimple()" style="width:100%;margin-top:14px;padding:14px;background:#12B981;border:none;border-radius:8px;font-weight:800;font-size:16px">Confirm M-Pesa Payment</button><button onclick="closePayPop()" style="width:100%;margin-top:8px;padding:12px;background:#eee;border:none;border-radius:8px;font-weight:700">Cancel</button><p id="mpesaSimpleMsg" style="font-size:13px;margin-top:10px"></p></div>';
      document.body.appendChild(mp);
    }
    mp.style.display='block';
  }
}
async function sendMpesaSimple(){
  var ph = (document.getElementById('mpesaSimplePhone')||{}).value||'';
  ph = ph.trim();
  var code = (document.getElementById('mpesaSimpleCode')||{}).value||'';
  code = code.trim().toUpperCase();
  if(!ph){ alert('Enter phone number'); return; }
  if(!code || code.length < 10){ alert('Enter valid M-Pesa code e.g. QK123ABCDEF'); return; }
  if(!Object.keys(cart).length){ alert('Basket empty'); return; }
  // build items same as payNow
  var items=[]; var sub=subtotal(); var d=disc(); if(d>sub) d=sub;
  for(var k in cart){ var v=cart[k]; if(typeof v==='object'){ var pid=null; if(k.startsWith('TOT_')){ var nm=k.replace('TOT_',''); for(var ti=0;ti<DB.products.length;ti++) if(DB.products[ti].name===nm) pid=DB.products[ti].id; } items.push({product_id:pid,qty:v.qty,custom_price:v.price/v.qty}); } else { var p=findByName(k); if(p) items.push({product_id:p.id,qty:v}); } }
  var cashier = localStorage.getItem('dukaSmart_name')||(document.getElementById('cashierName')||{}).value||'Owner';
  document.getElementById('mpesaSimpleMsg').innerText = 'Saving sale...';
  try{
    var r=await fetch('/api/sell',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items:items,payment_type:'M-Pesa',customer_name:'',customer_phone:ph,mpesa_code:code,due_date:'',discount:d,cashier:cashier,shop_id:CURRENT_SHOP})});
    var dd=await r.json();
    if(!dd.ok){ document.getElementById('mpesaSimpleMsg').innerText = 'Error: '+(dd.error||'Failed'); return; }
    document.getElementById('sellMsg').innerHTML='<div style="background:#D1FAE5;color:#065F46;padding:10px;border-radius:8px">✅ Sale Complete: '+fmt(dd.total)+' | M-Pesa: '+code+' | '+dd.receipt+'</div>';
    cart={}; document.getElementById('discountAmt').value='0'; renderCart(); await refresh();
    closePayPop();
    if(document.getElementById('autoPrintChk') && document.getElementById('autoPrintChk').checked) setTimeout(function(){window.print()},600);
  }catch(e){ document.getElementById('mpesaSimpleMsg').innerText='Network: '+e; }
}
function closePayPop(){
  let pop = document.getElementById('payPop');
  if(pop) pop.style.display='none';
  let mp = document.getElementById('mpesaSimplePop');
  if(mp) mp.style.display='none';
  let c = document.getElementById('creditSellBox');
  if(c) c.style.display='none';
}
// Close when tapping outside
let _pp = document.getElementById('payPop');
if(_pp){
  _pp.addEventListener('click', function(e){
    if(e.target.id=='payPop') closePayPop();
  });
}
// Auto-attach to ALL Credit / M-Pesa buttons
document.addEventListener('click', function(e){
  let b = e.target.closest('button');
  if(!b) return;
  let t = b.innerText.toLowerCase();
  if(b.closest('#mpesaSimplePop') || b.closest('#payPop')) return;
if(t.includes('credit')) openPayPop('credit');
if(t.includes('m-pesa') || t.includes('mpesa')) openPayPop('mpesa');
});
</script>
</body></html>
"""
@app.route("/")
def home():
    return render_template_string(HTML)

# --- UNIVERSAL LOGIN - Owner / Manager / Cashier ---
from werkzeug.security import generate_password_hash, check_password_hash
from flask import session

@app.route("/api/signup", methods=["POST"])
def api_signup():
    d = request.get_json(force=True)
    shop = d.get("shop_name","").strip()
    name = d.get("name","").strip()
    phone = d.get("phone","").strip()
    shop_id = 'shop_' + phone.replace(' ', '').replace('+', '').replace('-', '')
    pw = d.get("password","").strip()
    master=d.get("master_code","").strip()
    if not shop or not name or not phone or not pw:
        return jsonify({"error":"Fill all fields"}), 400
    ex_owner = one("SELECT * FROM users WHERE shop_name=? AND role='Owner'", (shop,))
    if ex_owner:
        return jsonify({"error":"This shop already has an Owner. Ask Owner to add you."}), 400
    try:
        c = db()
        c.execute("INSERT INTO users(shop_name,shop_id,name,phone,password,role,master_code) VALUES(?,?,?,?,?,?,?)",
                    (shop, shop_id, name, phone, generate_password_hash(pw), "Owner", generate_password_hash(master)))
        c.commit()
        c.close()
    except Exception as e:
        return jsonify({"error":str(e)}), 400
    return jsonify({"ok":True, "role":"Owner"})

@app.route("/api/forgot-password", methods=["POST"])
def api_forgot_password():
  d = request.get_json(force=True)
  phone = (d.get("phone") or "").strip()
  master = (d.get("master_code") or "").strip()
  new_pw = (d.get("new_password") or "").strip()
  if not phone or not master or not new_pw:
    return jsonify({"error":"Fill all fields"}), 400
  u = one("SELECT * FROM users WHERE phone=?", (phone,))
  if not u:
    return jsonify({"error":"No account with that phone"}), 400
  if not u["master_code"]:
    c = db()
    c.execute("UPDATE users SET password=?, master_code=? WHERE phone=?", (generate_password_hash(new_pw), generate_password_hash(master), phone))
    c.commit()
    c.close()
    return jsonify({"ok":True, "msg":"Password set and Master Code saved"})
  if not check_password_hash(u["master_code"], master):
    return jsonify({"error":"Wrong Master Code"}), 400
  c = db()
  c.execute("UPDATE users SET password=? WHERE phone=?", (generate_password_hash(new_pw), phone))
  c.commit()
  c.close()
  return jsonify({"ok":True})
@app.route("/api/login", methods=["POST"])
def api_login():
    d = request.json or {}
    phone = (d.get("phone") or "").strip().replace(" ", "").replace("+", "")
    if phone.startswith("254"): phone = "0" + phone[3:]
    if len(phone) == 9 and phone.startswith("7"): phone = "0" + phone
    pw = (d.get("password") or "").strip()
    if not phone or not pw:
        return jsonify({"error":"Phone and PIN/password required"}), 400
    u = one("SELECT * FROM users WHERE phone=?", (phone,))
    if not u or not check_password_hash(u["password"], pw):
        # Fallback: try Staff PIN - 9999=Owner, 5555=Manager, 1111=Cashier
        s = one("SELECT * FROM staff WHERE pin=?", (pw,))
        if s:
            session["user_id"] = s["id"]
            session["role"] = s["role"]
            session["shop_name"] = phone
            session["name"] = s["name"]
            return jsonify({"ok":True, "role":s["role"], "name":s["name"], "shop_name":phone})
        return jsonify({"error":"Wrong phone or PIN/password"}), 401
    session["user_id"] = u["id"]
    session["role"] = u["role"]
    session["shop_name"] = u["shop_name"]
    session["shop_id"] = u["shop_id"] or ('shop_' + phone)
    session["name"] = u["name"]
    return jsonify({"ok":True, "role":u["role"], "name":u["name"], "shop_name":u["shop_name"], "shop_id":u["shop_id"] or ('shop_' + phone)})
@app.route("/api/shops", methods=["GET","POST"])
def api_shops():
    uid = session.get("user_id")
    if not uid:
        return jsonify({"error":"Login required"}), 401
    con = db()
    if request.method == "POST":
        d = request.json or {}
        name = (d.get("name") or "My Duka").strip()
        sid = (d.get("id") or "").strip() or ("shop" + str(int(datetime.now().timestamp()*1000)))
        ex = con.execute("SELECT * FROM shops WHERE id=?", (sid,)).fetchone()
        if ex and ex["owner_id"] != uid:
            con.close()
            return jsonify({"error":"Shop belongs to another account"}), 403
        if ex:
            con.execute("UPDATE shops SET name=? WHERE id=?", (name, sid))
        else:
            con.execute("INSERT INTO shops(id,name,owner_id,owner_phone,created_at) VALUES(?,?,?,?,?)",
                        (sid, name, uid, "", datetime.now().isoformat()))
        con.commit()
        session["shop_id"] = sid
        con.close()
        return jsonify({"ok":True, "id":sid, "name":name})
    rows = con.execute("SELECT id,name FROM shops WHERE owner_id=? ORDER BY created_at,id", (uid,)).fetchall()
    if not rows:
        sid = session.get("shop_id") or ("shop_" + str(uid))
        name = session.get("shop_name") or "My Duka"
        try:
            con.execute("INSERT INTO shops(id,name,owner_id,owner_phone,created_at) VALUES(?,?,?,?,?)",
                        (sid, name, uid, "", datetime.now().isoformat()))
            con.commit()
        except Exception:
            con.rollback()
        rows = con.execute("SELECT id,name FROM shops WHERE owner_id=? ORDER BY created_at,id", (uid,)).fetchall()
    con.close()
    return jsonify({"shops":[{"id":r["id"],"name":r["name"]} for r in rows],
                    "current":session.get("shop_id")})
@app.route("/api/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"ok":True})
@app.route("/api/switch-shop", methods=["POST"])
def api_switch_shop():
    if not session.get("user_id"):
        return jsonify({"error": "login required"}), 401
    sid = ((request.get_json(silent=True) or {}).get("shop_id") or "").strip()
    if not sid or sid == "all":
        return jsonify({"error": "shop_id required"}), 400
    con = db()
    ex = con.execute("SELECT * FROM shops WHERE id=?", (sid,)).fetchone()
    con.close()
    if sid != session.get("shop_id") and not (ex and ex["owner_id"] == session.get("user_id")):
        return jsonify({"error": "Not your shop"}), 403
    if ex:
        session["shop_name"] = ex["name"]
    session["shop_id"] = sid
    return jsonify({"ok": True, "shop_id": sid})
@app.route("/api/me")
def api_me():
    if "user_id" not in session:
        return jsonify({"logged":False}), 200
    return jsonify({"logged":True, "shop_id":session.get("shop_id"),"role":session.get("role"), "name":session.get("name"), "shop_name":session.get("shop_name")})

@app.route("/api/users/add", methods=["POST"])
def api_add_user():
    if session.get("role") != "Owner":
        return jsonify({"error":"Only Owner can add team"}), 403
    d = request.get_json(force=True)
    if not d.get("name") or not d.get("phone") or not d.get("password") or not d.get("role"):
        return jsonify({"error":"Fill all fields"}), 400
    if d["role"] not in ("manager","cashier","Owner"):
        return jsonify({"error":"Role must be manager, cashier or owner"}), 400
    try:
        c = db()
        c.execute("INSERT INTO users(shop_name,name,phone,password,role) VALUES(?,?,?,?,?)",
                    (session.get("shop_name"), d["name"], d["phone"], generate_password_hash(d["password"]), d["role"]))
        c.commit()
        c.close()
    except:
        return jsonify({"error":"Phone already used"}), 400
    return jsonify({"ok":True})

@app.route("/api/users/list")
def api_list_users():
    if "user_id" not in session:
        return jsonify({"error":"Login first"}), 401
    rows_list = rows("SELECT id,name,phone,role FROM users WHERE shop_name=?", (session.get("shop_name"),))
    return jsonify([dict(r) for r in rows_list])
@app.route("/api/data")
def api_data():
    if "user_id" not in session: return jsonify({"error":"Login first"}), 401
    sid = session.get("shop_id") or "shop1"
    t = date.today().isoformat()
    s = one("SELECT COALESCE(SUM(total_amount),0) s, COALESCE(SUM(total_profit),0) p, COUNT(*) c FROM sales WHERE date(sale_date)=? AND (shop_id=?)", (t, sid))
    e = one("SELECT COALESCE(SUM(amount),0) e FROM expenses WHERE date(date)=? AND (shop_id=?)", (t, sid))
    low = rows("SELECT * FROM products WHERE floor_stock<=reorder_level AND (shop_id=?)", (sid,))
    labels = []
    sa = []
    pa = []
    for i in range(6, -1, -1):
        d = (date.today() - timedelta(days=i)).isoformat()
        r = one("SELECT COALESCE(SUM(total_amount),0) s, COALESCE(SUM(total_profit),0) p FROM sales WHERE date(sale_date)=? AND (shop_id=?)", (d, sid))
        labels.append(datetime.strptime(d, "%Y-%m-%d").strftime("%a"))
        sa.append(r['s'])
        pa.append(r['p'])
    today = {"sales": s['s'], "profit": s['p'] - e['e'], "expenses": e['e'], "cost": s['s'] - s['p'], "count": s['c'], "low_names": ", ".join([x['name'] for x in low[:3]])}
    try:
        sl = rows("SELECT s.*, c.name as customer_name, GROUP_CONCAT(si.qty||'x '||p.name,', ') items FROM sales s LEFT JOIN customers c ON c.id=s.customer_id LEFT JOIN sale_items si ON si.sale_id=s.id LEFT JOIN products p ON p.id=si.product_id WHERE (s.shop_id=?) GROUP BY s.id ORDER BY s.id DESC LIMIT 30", (sid,))
    except:
        sl = rows("SELECT * FROM sales WHERE shop_id=? ORDER BY id DESC LIMIT 30", (sid,))
        for _s in sl:
            _s['customer_name'] = 'Walk-in'
            _s['items'] = '-'
    _prods = rows("SELECT * FROM products WHERE shop_id=?", (sid,))
    _sold = {r['product_id']: r['sold'] for r in rows("SELECT si.product_id, COALESCE(SUM(si.qty),0) sold FROM sale_items si JOIN sales s ON s.id=si.sale_id WHERE s.shop_id=? GROUP BY si.product_id", (sid,))}
    for _p in _prods:
        _p['sold_total'] = _sold.get(_p['id'], 0)
    return jsonify({"products": _prods, "customers": rows("SELECT * FROM customers WHERE shop_id=? ORDER BY total_owed DESC", (sid,)), "suppliers": rows("SELECT * FROM suppliers WHERE shop_id=? ORDER BY name", (sid,)), "staff": rows("SELECT * FROM staff WHERE shop_id=?", (sid,)), "sales": sl, "expenses": rows("SELECT * FROM expenses WHERE shop_id=? ORDER BY id DESC LIMIT 30", (sid,)), "payroll": rows("SELECT * FROM payroll WHERE shop_id=? ORDER BY id DESC LIMIT 30", (sid,)), "today": today, "week": {"labels": labels, "sales": sa, "profit": pa}})

@app.route("/api/closing")
def api_closing():
    con = db()
    today = date.today().isoformat()
    shop = request.args.get('shop_id', 'all')
    if shop and shop != 'all':
        rr = con.execute("SELECT * FROM sales WHERE date(sale_date)=? AND shop_id=?", (today, shop)).fetchall()
        it_row = con.execute("SELECT SUM(qty) c FROM sale_items WHERE sale_id IN (SELECT id FROM sales WHERE date(sale_date)=? AND shop_id=?)", (today, shop)).fetchone()
    else:
        rr = con.execute("SELECT * FROM sales WHERE date(sale_date)=?", (today,)).fetchall()
        it_row = con.execute("SELECT SUM(qty) c FROM sale_items WHERE sale_id IN (SELECT id FROM sales WHERE date(sale_date)=?)", (today,)).fetchone()
    total = sum([r['total_amount'] or 0 for r in rr])
    cash = sum([r['total_amount'] or 0 for r in rr if (r['payment_type'] or '').lower() == 'cash'])
    mp = sum([r['total_amount'] or 0 for r in rr if 'mpesa' in (r['payment_type'] or '').lower()])
    cr = sum([r['total_amount'] or 0 for r in rr if (r['payment_type'] or '').lower() == 'credit'])
    it = it_row['c'] or 0
    ex = con.execute("SELECT COALESCE(SUM(amount),0) e FROM expenses WHERE date(date)=?", (today,)).fetchone()['e']
    pr = sum([r['total_profit'] or 0 for r in rr]) - ex
    con.close()
    return jsonify({"total_sales": total, "cash": cash, "mpesa": mp, "credit": cr, "items": it, "orders": len(rr), "expenses": ex, "profit": pr})
@app.route("/api/deadstock")
def api_deadstock():
    con = db()
    last = {}
    rows = con.execute("SELECT si.product_id, MAX(s.sale_date) d FROM sale_items si JOIN sales s ON s.id=si.sale_id GROUP BY si.product_id").fetchall()
    for r in rows:
        pid = r['product_id'] if isinstance(r, dict) else r[0]
        last[pid] = r['d'] if isinstance(r, dict) else r[1]
    out = []
    tt = 0
    prows = con.execute("SELECT * FROM products").fetchall()
    for p in prows:
        if isinstance(p, dict):
            stock = (p.get('floor_stock') or 0) + (p.get('backroom_stock') or 0)
            buy = p.get('buying_price') or 0
            pname = p.get('name')
            pid = p.get('id')
        else:
            continue
        if stock <= 0:
            continue
        d = last.get(pid)
        days = 999
        if d:
            try:
                if isinstance(d, datetime):
                    dd = d.date()
                elif isinstance(d, date):
                    dd = d
                else:
                    dd = datetime.fromisoformat(str(d)).date()
                days = (date.today() - dd).days
            except Exception:
                pass
        if days >= 14:
            tied = float(stock) * float(buy or 0)
            tt += tied
            out.append({"id": pid, "name": pname, "stock": stock, "days": days, "tied": tied, "never": d is None})
    con.close()
    out.sort(key=lambda x: x['tied'], reverse=True)
    return jsonify({"items": out, "total_tied": tt})
@app.route("/api/export")
def api_export():
    t = request.args.get('type', 'sales')
    shop = request.args.get('shop_id', 'all')
    con = db()
    out = io.StringIO()
    w = csv.writer(out)
    if t == 'products':
        w.writerow(['Name', 'Unit', 'Category', 'Shop', 'Floor', 'Backroom', 'Buying', 'Selling', 'Expiry'])
        q = "SELECT * FROM products" + (" WHERE shop_id=?" if shop != 'all' else "")
        args = (shop,) if shop != 'all' else ()
        for r in con.execute(q, args):
            w.writerow([r['name'], r['unit'], r['category'], r['shop_id'], r['floor_stock'], r['backroom_stock'], r['buying_price'], r['selling_price'], r['expiry']])
    elif t == 'customers':
        w.writerow(['Name', 'Phone', 'Owes', 'Limit', 'Due'])
        for r in con.execute("SELECT * FROM customers"):
            w.writerow([r['name'], r['phone'], r['total_owed'], r['credit_limit'], r['due_date']])
    elif t == 'expenses':
        w.writerow(['Date', 'Title', 'Category', 'Amount'])
        for r in con.execute("SELECT * FROM expenses"):
            w.writerow([r['date'], r['title'], r['category'], r['amount']])
    else:
        w.writerow(['Date', 'CustomerID', 'Shop', 'Method', 'Total', 'Profit', 'Cashier'])
        q = "SELECT * FROM sales ORDER BY id DESC" if shop == 'all' else "SELECT * FROM sales WHERE shop_id=? ORDER BY id DESC"
        args = () if shop == 'all' else (shop,)
        for r in con.execute(q, args):
            w.writerow([r['sale_date'], r['customer_id'], r['shop_id'], r['payment_type'], r['total_amount'], r['total_profit'], r['cashier']])
    con.close()
    return Response(out.getvalue(), mimetype='text/csv', headers={'Content-Disposition': f'attachment;filename={t}.csv'})

@app.route("/api/products", methods=["POST"])
def api_add_product():
    d = request.json or {}
    con = db()
    try:
        shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
        if shop_id == 'all':
            shop_id = 'shop1'
        floor = float(d.get('stock') or 0)
        back = float(d.get('backroom') or 0)
        con.execute("INSERT INTO products(name,unit,buying_price,selling_price,floor_stock,backroom_stock,reorder_level,category,description,size,colour,expiry,image_url,shop_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (d.get('name'), d.get('unit', 'pcs'), float(d.get('buying_price') or 0), float(d.get('selling_price') or 0), floor, back, float(d.get('reorder_level') or 10), d.get('category', 'duka'), d.get('description', ''), d.get('size', ''), d.get('colour', ''), d.get('expiry', ''), d.get('image_url', ''), shop_id))
        con.commit()
        con.close()
        return jsonify({"ok": True})
    except Exception as ex:
        con.close()
        return jsonify({"ok": False, "error": str(ex)}), 400
@app.route("/api/products/edit", methods=["POST"])
def api_edit_product():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("UPDATE products SET buying_price=?, selling_price=?, floor_stock=?, backroom_stock=?, reorder_level=? WHERE id=? AND (?='all' OR shop_id=?)", (float(d.get('buying_price') or 0), float(d.get('selling_price') or 0), float(d.get('floor_stock') or 0), float(d.get('backroom_stock') or 0), float(d.get('reorder_level') or 10), d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/products/photo", methods=["POST"])
def api_photo():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("UPDATE products SET image_url=? WHERE id=? AND (?='all' OR shop_id=?)", (d.get('image_url'), d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/products/delete", methods=["POST"])
def api_del_prod():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("DELETE FROM products WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/products/backroom", methods=["POST"])
def api_backroom():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("UPDATE products SET backroom_stock=backroom_stock+? WHERE id=? AND (?='all' OR shop_id=?)", (float(d.get('qty') or 0), d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/products/move", methods=["POST"])
def api_move():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    p = con.execute("SELECT * FROM products WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id)).fetchone()
    q = float(d.get('qty') or 0)
    if not p or q > (p['backroom_stock'] or 0):
        con.close()
        return jsonify({"ok": False, "error": "Not enough in Backroom"}), 400
    con.execute("UPDATE products SET backroom_stock=backroom_stock-?, floor_stock=floor_stock+? WHERE id=?", (q, q, d.get('id')))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/customers", methods=["POST"])
def api_add_cust():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    if shop_id == 'all': shop_id = 'shop1'
    con = db()
    now = datetime.now().isoformat()
    con.execute("INSERT INTO customers(name,phone,credit_limit,total_owed,due_date,created_at,last_method,shop_id) VALUES(?,?,?,?,?,?,?,?)", (d.get('name'), d.get('phone', ''), float(d.get('limit') or 5000), float(d.get('amount') or 0), d.get('due_date'), now, 'Credit', shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/customers/delete", methods=["POST"])
def api_del_cust():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("DELETE FROM customers WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/credit/pay", methods=["POST"])
def api_pay_credit():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    c = con.execute("SELECT * FROM customers WHERE id=? AND (?='all' OR shop_id=?)", (d.get('customer_id'), shop_id, shop_id)).fetchone()
    if not c:
        con.close()
        return jsonify({"ok": False}), 400
    amt = float(d.get('amount') or 0)
    owed_before = c['total_owed'] or 0
    new = max(0, owed_before - amt)
    con.execute("UPDATE customers SET total_owed=? WHERE id=?", (new, d.get('customer_id')))
    con.execute("INSERT INTO credit_tx(customer_id,type,amount,balance_after,due_date,method,created_at) VALUES(?,?,?,?,?,?,?)", (d.get('customer_id'), 'PAY', amt, new, c['due_date'], d.get('method', 'Cash'), datetime.now().isoformat()))
    # Profit only now - realize deferred profit from credit sales
    credit_sales = con.execute("SELECT id,total_amount FROM sales WHERE customer_id=? AND payment_type='Credit'", (d.get('customer_id'),)).fetchall()
    total_credit = sum([(r['total_amount'] or 0) for r in credit_sales]) if credit_sales else 0
    total_deferred = 0
    for r in credit_sales:
        sid = r['id']
        r = con.execute("SELECT COALESCE(SUM(profit),0) FROM sale_items WHERE sale_id=?", (sid,)).fetchone()
        total_deferred += r[0] if r else 0
    already = con.execute("SELECT COALESCE(SUM(total_profit),0) FROM sales WHERE customer_id=? AND payment_type!='Credit' AND sale_date > (SELECT MIN(sale_date) FROM sales WHERE customer_id=? AND payment_type='Credit')", (d.get('customer_id'), d.get('customer_id'))).fetchone()[0] or 0
    if total_credit > 0 and total_deferred > 0:
        total_paid = (total_credit - owed_before) + amt
        realized_total = total_deferred * (total_paid / total_credit)
        realized_now = max(0, min(realized_total - already, total_deferred - already))
        if realized_now > 0:
            con.execute("INSERT INTO sales(customer_id,total_amount,total_cost,total_profit,payment_type,sale_date,discount,cashier,shop_id) VALUES(?,?,?,?,?,?,?,?,?)", (d.get('customer_id'), amt, 0, realized_now, d.get('method', 'Cash'), datetime.now().isoformat(), 0, 'Owner', c['shop_id']))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/expenses", methods=["POST"])
def api_exp():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    if shop_id == 'all': shop_id = 'shop1'
    con = db()
    con.execute("INSERT INTO expenses(title,amount,category,date,shop_id) VALUES(?,?,?,?,?)", (d.get('title'), float(d.get('amount') or 0), d.get('category', 'General'), date.today().isoformat(), shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/expenses/delete", methods=["POST"])
def api_del_exp():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("DELETE FROM expenses WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/suppliers", methods=["POST"])
def api_sup():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    if shop_id == 'all': shop_id = 'shop1'
    con = db()
    con.execute("INSERT INTO suppliers(name,phone,location,shop_id) VALUES(?,?,?,?)", (d.get('name'), d.get('phone', ''), d.get('location', ''), shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/suppliers/delete", methods=["POST"])
def api_del_sup():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("DELETE FROM suppliers WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/staff", methods=["POST"])
def api_staff():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    if shop_id == 'all': shop_id = 'shop1'
    con = db()
    con.execute("INSERT INTO staff(name,role,pin,salary,online,last_paid,shop_id) VALUES(?,?,?,?,1,'',?)", (d.get('name'), d.get('role', 'Cashier'), d.get('pin', ''), float(d.get('salary') or 0), shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/staff/delete", methods=["POST"])
def api_del_staff():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    con.execute("DELETE FROM staff WHERE id=? AND (?='all' OR shop_id=?)", (d.get('id'), shop_id, shop_id))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/staff/pay", methods=["POST"])
def api_pay_staff():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    s = con.execute("SELECT * FROM staff WHERE id=? AND (?='all' OR shop_id=?)", (d.get('staff_id'), shop_id, shop_id)).fetchone()
    if not s:
        con.close()
        return jsonify({"ok": False}), 400
    amt = float(d.get('amount') or 0)
    con.execute("INSERT INTO payroll(staff_id,staff_name,amount,method,date,shop_id) VALUES(?,?,?,?,?,?)", (d.get('staff_id'), s['name'], amt, d.get('method', 'Cash'), date.today().isoformat(), s['shop_id']))
    con.execute("UPDATE staff SET last_paid=? WHERE id=?", (date.today().isoformat(), d.get('staff_id')))
    con.execute("INSERT INTO expenses(title,amount,category,date,shop_id) VALUES(?,?,?,?,?)", (f"Salary - {s['name']}", amt, 'Salary', date.today().isoformat(), s['shop_id']))
    con.commit()
    con.close()
    return jsonify({"ok": True})

@app.route("/api/mpesa/stk", methods=["POST"])
def api_stk():
    d = request.json or {}
    if MPESA_CONSUMER_KEY.startswith("PASTE"):
        return jsonify({"ok": False, "error": "Add Daraja keys in app.py"}), 400
    token = mpesa_token()
    if not token:
        return jsonify({"ok": False, "error": "Could not get token"}), 400
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    pwd = base64.b64encode(f"{MPESA_SHORTCODE}{MPESA_PASSKEY}{ts}".encode()).decode()
    url = "https://sandbox.safaricom.co.ke/mpesa/stkpush/v1/processrequest" if MPESA_MODE == "SANDBOX" else "https://api.safaricom.co.ke/mpesa/stkpush/v1/processrequest"
    if not HAS_REQUESTS:
        return jsonify({"ok": False, "error": "pip install requests"}), 400
    try:
        r = requests.post(url, json={"BusinessShortCode": MPESA_SHORTCODE, "Password": pwd, "Timestamp": ts, "TransactionType": "CustomerPayBillOnline", "Amount": int(float(d.get('amount') or 1)), "PartyA": d.get('phone'), "PartyB": MPESA_SHORTCODE, "PhoneNumber": d.get('phone'), "CallBackURL": MPESA_CALLBACK_URL, "AccountReference": "DukaSmart", "TransactionDesc": "DukaSmart Sale"}, headers={"Authorization": f"Bearer {token}"}, timeout=20)
        return jsonify(r.json())
    except Exception as ex:
        return jsonify({"ok": False, "error": str(ex)}), 400

@app.route("/api/sell", methods=["POST"])
def sell():
    d = request.json or {}
    shop_id = session.get('shop_id') or d.get('shop_id') or 'shop1'
    con = db()
    try:
        items = d.get('items', [])
        for it in items:
            p = con.execute("SELECT * FROM products WHERE id=? AND (?='all' OR shop_id=?)", (it['product_id'], shop_id, shop_id)).fetchone()
            if not p:
                return jsonify({"ok": False, "error": "Product not found"}), 400
            if it['qty'] > (p['floor_stock'] or 0):
                return jsonify({"ok": False, "error": f"Only {p['floor_stock']} left for {p['name']}"}), 400
            if p['expiry']:
                try:
                    if datetime.fromisoformat(p['expiry']).date() < date.today():
                        return jsonify({"ok": False, "error": f"BLOCKED EXPIRED: {p['name']}"}), 400
                except:
                    pass
        sub = 0
        cost = 0
        for it in items:
            p = con.execute("SELECT * FROM products WHERE id=? AND (?='all' OR shop_id=?)", (it['product_id'], shop_id, shop_id)).fetchone()
            if it.get('custom_price'):
                sub += it['custom_price'] * it['qty']
                cost += (p['buying_price'] or 0) * it['qty']
            else:
                sub += (p['selling_price'] or 0) * it['qty']
                cost += (p['buying_price'] or 0) * it['qty']
        disc = float(d.get('discount') or 0)
        if disc > sub:
            disc = sub
        tot = sub - disc
        is_cr_tmp = d.get('payment_type') == 'Credit'
        prof = 0 if is_cr_tmp else tot - cost
        now = datetime.now().isoformat()
        is_cr = d.get('payment_type') == 'Credit'
        cid = None
        cn = (d.get('customer_name') or '').strip()
        cp = (d.get('customer_phone') or '').strip()
        due = d.get('due_date') or (date.today() + timedelta(days=7)).isoformat()
        shop_id = session.get('shop_id') or shop_id
        if shop_id == 'all':
            shop_id = 'shop1'
        if is_cr:
            if not cn:
                return jsonify({"ok": False, "error": "Type Customer Name"}), 400
            ex = None
            if cp:
                ex = con.execute("SELECT * FROM customers WHERE phone=? AND shop_id=?", (cp, shop_id)).fetchone()
            if not ex and cn:
                ex = con.execute("SELECT * FROM customers WHERE LOWER(name)=LOWER(?) AND shop_id=?", (cn, shop_id)).fetchone()
            if ex:
                cid = ex['id']
                if (ex['total_owed'] or 0) + tot > (ex['credit_limit'] or 999999):
                    con.close()
                    return jsonify({"ok": False, "error": "Credit limit exceeded"}), 400
                con.execute("UPDATE customers SET total_owed=total_owed+?, due_date=?, last_method='Credit' WHERE id=?", (tot, due, cid))
            else:
                cur = con.execute("INSERT INTO customers(name,phone,credit_limit,total_owed,due_date,created_at,last_method,shop_id) VALUES(?,?,?,?,?,?,?,?)", (cn, cp, 5000, tot, due, now, 'Credit', shop_id))
                if USE_PG:
                    cid = con.execute("SELECT MAX(id) as id FROM customers").fetchone()['id']
                else:
                    cid = cur.lastrowid
            bal = (ex['total_owed'] if ex else 0) + tot
            con.execute("INSERT INTO credit_tx(customer_id,type,amount,balance_after,due_date,method,created_at,shop_id) VALUES(?,?,?,?,?,?,?,?)", (cid, 'CREDIT', tot, bal, due, 'Credit', now, shop_id))
        cur = con.execute("INSERT INTO sales(customer_id,total_amount,total_cost,total_profit,payment_type,sale_date,discount,cashier,shop_id) VALUES(?,?,?,?,?,?,?,?,?)", (cid, tot, cost, prof, d.get('payment_type', 'Cash'), now, disc, d.get('cashier', 'Owner'), shop_id))
        if USE_PG:
            sid = con.execute("SELECT MAX(id) as id FROM sales").fetchone()['id']
        else:
            sid = cur.lastrowid
        for it in items:
            p = con.execute("SELECT * FROM products WHERE id=? AND shop_id=?", (it['product_id'], shop_id)).fetchone()
            sp = it.get('custom_price') or p['selling_price']
            con.execute("INSERT INTO sale_items(sale_id,product_id,qty,selling_price,buying_price,profit,shop_id) VALUES(?,?,?,?,?,?,?)", (sid, it['product_id'], it['qty'], sp, p['buying_price'], (sp - p['buying_price']) * it['qty'], shop_id))
            con.execute("UPDATE products SET floor_stock=floor_stock-? WHERE id=? AND shop_id=?", (it['qty'], it['product_id'], shop_id))
        code = f"DS-{sid:04d}"
        con.execute("INSERT INTO receipts(sale_id,code,total,method,customer,items_json,date,shop_id) VALUES(?,?,?,?,?,?,?,?)", (sid, code, tot, d.get('payment_type'), cn or 'Walk-in', json.dumps(items), now, shop_id))
        con.commit()
        con.close()
        return jsonify({"ok": True, "total": tot, "receipt": code})
    except Exception as ex:
        con.close()
        return jsonify({"ok": False, "error": str(ex)}), 400

import requests, base64, os

# --- MPESA STK PUSH ---
def get_mpesa_token():
    url = "https://sandbox.safaricom.co.ke/oauth/v1/generate?grant_type=client_credentials"
    # Use your keys from your config photo
    r = requests.get(url, auth=(MPESA_CONSUMER_KEY, MPESA_CONSUMER_SECRET))
    return r.json().get('access_token')

@app.route('/api/mpesa/stk', methods=['POST'])
def mpesa_stk():
    data = request.get_json()
    phone = data.get('phone') # 254708374149
    amount = int(data.get('amount', 1))

    # Format phone: 07... -> 2547...
    if phone.startswith('0'):
        phone = '254' + phone[1:]
    if phone.startswith('+'):
        phone = phone[1:]

    token = get_mpesa_token()
    import time
    timestamp = time.strftime('%Y%m%d%H%M%S')
    password = base64.b64encode(f"{MPESA_SHORTCODE}{MPESA_PASSKEY}{timestamp}".encode()).decode()

    payload = {
        "BusinessShortCode": MPESA_SHORTCODE,
        "Password": password,
        "Timestamp": timestamp,
        "TransactionType": "CustomerPayBillOnline",
        "Amount": amount,
        "PartyA": phone,
        "PartyB": MPESA_SHORTCODE,
        "PhoneNumber": phone,
        "CallBackURL": MPESA_CALLBACK_URL,
        "AccountReference": "Store Sale",
        "TransactionDesc": "Payment for goods"
    }
    headers = {"Authorization": f"Bearer {token}"}
    url = "https://sandbox.safaricom.co.ke/mpesa/stkpush/v1/processrequest"
    resp = requests.post(url, json=payload, headers=headers)
    print("STK RESPONSE:", resp.json())
    return jsonify(resp.json())

@app.route('/mpesa/callback', methods=['POST'])
def mpesa_callback():
    try:
        data = request.get_json(force=True)
        print("CALLBACK RECEIVED:", data)
        stk = data.get('Body', {}).get('stkCallback', {})
        checkout_id = stk.get('CheckoutRequestID')
        result_code = stk.get('ResultCode')
        con = db()
        if result_code == 0:
            mpesa_code = ""
            for item in stk.get('CallbackMetadata', {}).get('Item', []):
                if item.get('Name') == 'MpesaReceiptNumber':
                    mpesa_code = str(item.get('Value', ''))
            row = con.execute("SELECT * FROM mpesa_pending WHERE checkout_id=?", (checkout_id,)).fetchone()
            if row and row['status'] == 'PENDING':
                items = json.loads(row['items_json'] or '[]')
                sub = 0; cost = 0
                for it in items:
                    p = con.execute("SELECT * FROM products WHERE id=? AND (?='all' OR shop_id=?)", (it['product_id'], row['shop_id'], row['shop_id'])).fetchone()
                    if not p: continue
                    sp = it.get('custom_price') or p['selling_price']
                    sub += sp * it['qty']; cost += (p['buying_price'] or 0) * it['qty']
                disc = float(row['discount'] or 0)
                if disc > sub: disc = sub
                tot = sub - disc
                prof = tot - cost
                now = datetime.now().isoformat()
                shop_id = row['shop_id'] if row['shop_id'] and row['shop_id'] != 'all' else 'shop1'
                cur = con.execute("INSERT INTO sales(customer_id,total_amount,total_cost,total_profit,payment_type,sale_date,discount,cashier,shop_id) VALUES(?,?,?,?,?,?,?,?,?)", (None, tot, cost, prof, 'M-Pesa', now, disc, row['cashier'], shop_id))
                sid = cur.lastrowid
                for it in items:
                    p = con.execute("SELECT * FROM products WHERE id=? AND shop_id=?", (it['product_id'], shop_id)).fetchone()
                    if not p: continue
                    sp = it.get('custom_price') or p['selling_price']
                    con.execute("INSERT INTO sale_items(sale_id,product_id,qty,selling_price,buying_price,profit,shop_id) VALUES(?,?,?,?,?,?,?)", (sid, it['product_id'], it['qty'], sp, p['buying_price'], (sp - p['buying_price']) * it['qty'], shop_id))
                    con.execute("UPDATE products SET floor_stock=floor_stock-? WHERE id=? AND shop_id=?", (it['qty'], it['product_id'], shop_id))
                con.execute("INSERT INTO receipts(sale_id,code,total,method,customer,items_json,date,shop_id) VALUES(?,?,?,?,?,?,?,?)", (sid, mpesa_code, tot, 'M-Pesa', 'Walk-in', json.dumps(items), now, shop_id))
                con.execute("UPDATE mpesa_pending SET status='PAID', mpesa_code=? WHERE checkout_id=?", (mpesa_code, checkout_id))
            else:
                con.execute("UPDATE mpesa_pending SET status='PAID', mpesa_code=? WHERE checkout_id=?", (mpesa_code, checkout_id))
        else:
            con.execute("UPDATE mpesa_pending SET status='CANCELLED' WHERE checkout_id=?", (checkout_id,))
        con.commit(); con.close()
    except Exception as e:
        print("CALLBACK ERROR:", e)
    return jsonify({"ResultCode": 0, "ResultDesc": "Accepted"})

@app.route('/api/mpesa/create_pending', methods=['POST'])
def create_pending():
    d = request.json or {}
    con = db()
    con.execute("INSERT OR REPLACE INTO mpesa_pending(checkout_id,phone,amount,items_json,discount,cashier,shop_id,status,mpesa_code,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (d.get('checkout_id'), d.get('phone'), d.get('amount'), json.dumps(d.get('items', [])), float(d.get('discount') or 0), d.get('cashier','Owner'), (d.get('shop_id') if d.get('shop_id') not in (None,'','all') else 'shop1'), 'PENDING', '', datetime.now().isoformat()))
    con.commit(); con.close()
    return jsonify({"ok": True})

@app.route('/api/mpesa/status/<checkout_id>')
def mpesa_status(checkout_id):
    r = one("SELECT * FROM mpesa_pending WHERE checkout_id=?", (checkout_id,))
    if not r: return jsonify({"status": "NOT_FOUND"})
    return jsonify({"status": r['status'], "mpesa_code": r.get('mpesa_code','')})
@app.route("/api/debug/shop-ids")
def debug_shop_ids():
    if session.get("role") != "Owner":
        return jsonify({"error": "Owner only"}), 403
    con = db()
    out = {}
    for t in ("products", "sales", "customers", "expenses", "suppliers", "staff"):
        try:
            rows_ = con.execute(f"SELECT shop_id, COUNT(*) c FROM {t} GROUP BY shop_id").fetchall()
            out[t] = [{"shop_id": r["shop_id"], "count": r["c"]} for r in rows_]
        except Exception as e:
            out[t] = str(e)
    out["shops_table"] = [dict(r) for r in con.execute("SELECT id, name, owner_id FROM shops").fetchall()]
    out["session_shop_id"] = session.get("shop_id")
    con.close()
    return jsonify(out)
@app.route("/api/debug/claim")
def debug_claim():
    if session.get("role") != "Owner":
        return jsonify({"error": "Owner only"}), 403
    con = db()
    for sid, name in [("shop1", "My Duka"), ("shop1213", "Shop 1213")]:
        ex = con.execute("SELECT * FROM shops WHERE id=?", (sid,)).fetchone()
        if not ex:
            con.execute("INSERT INTO shops(id,name,owner_id,owner_phone,created_at) VALUES(?,?,?,?,?)",
                        (sid, name, session.get("user_id"), "", datetime.now().isoformat()))
    con.commit()
    con.close()
    return jsonify({"ok": True, "claimed": ["shop1", "shop1213"]})
@app.route("/api/debug/wipe")
def debug_wipe():
    if session.get("role") != "Owner":
        return jsonify({"error": "Owner only"}), 403
    con = db()
    mine = ("shop1", "shop1213", "shop_0792408353")
    for t in ("sale_items", "receipts", "sales", "credit_tx", "products",
              "customers", "expenses", "suppliers", "staff", "payroll", "mpesa_pending"):
        try:
            con.execute(f"DELETE FROM {t} WHERE shop_id IN (?,?,?)", mine)
        except Exception as e:
            print("wipe", t, e)
    con.execute("DELETE FROM shops WHERE owner_id=?", (session.get("user_id"),))
    con.commit()
    con.close()
    session.pop("shop_id", None)
    session.pop("shop_name", None)
    return jsonify({"ok": True, "wiped": list(mine)})
if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=True)
