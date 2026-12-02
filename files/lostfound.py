"""Campus Lost & Found - backend + frontend in ONE file (Flask + SQLite).

Run:  pip install flask  &&  python lostfound.py
Open: http://localhost:5000

Optional email alerts: set SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASS, SMTP_FROM
(for Gmail use smtp.gmail.com, 587 and an App Password).
"""
import json, os, queue, smtplib, sqlite3, threading, uuid
from email.message import EmailMessage

from flask import Flask, Response, jsonify, request, send_from_directory

BASE = os.path.dirname(os.path.abspath(__file__))
UPLOADS = os.path.join(BASE, "uploads")
DB_PATH = os.path.join(BASE, "lostfound.db")
ALLOWED_EXT = {"png", "jpg", "jpeg", "webp", "gif"}
os.makedirs(UPLOADS, exist_ok=True)

app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 5 * 1024 * 1024  # 5 MB per upload


# ---------- database ----------
def db():
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL, email TEXT NOT NULL UNIQUE, phone TEXT NOT NULL,
            department TEXT NOT NULL, year TEXT NOT NULL, roll_no TEXT NOT NULL,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS items(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL REFERENCES users(id),
            kind TEXT NOT NULL CHECK(kind IN ('lost','found')),
            title TEXT NOT NULL, description TEXT, category TEXT, location TEXT NOT NULL,
            event_date TEXT, image TEXT, status TEXT DEFAULT 'open',
            created_at TEXT DEFAULT CURRENT_TIMESTAMP);
        CREATE TABLE IF NOT EXISTS notifications(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER NOT NULL REFERENCES users(id),
            item_id INTEGER NOT NULL REFERENCES items(id),
            message TEXT NOT NULL, is_read INTEGER DEFAULT 0,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP);
        """)


def error(msg, code=400):
    return jsonify({"error": msg}), code


# ---------- live push (Server-Sent Events) ----------
listeners, lock = {}, threading.Lock()


def push(user_id, payload):
    with lock:
        for q in listeners.get(user_id, []):
            q.put(payload)


@app.get("/api/stream")
def stream():
    uid = request.args.get("user_id", type=int)
    if not uid:
        return error("user_id required")
    q = queue.Queue()
    with lock:
        listeners.setdefault(uid, []).append(q)

    def gen():
        try:
            yield "retry: 3000\n\n"
            while True:
                try:
                    yield f"data: {json.dumps(q.get(timeout=20))}\n\n"
                except queue.Empty:
                    yield ": keep-alive\n\n"
        finally:
            with lock:
                listeners[uid].remove(q)

    return Response(gen(), mimetype="text/event-stream",
                    headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


# ---------- email (optional) ----------
def send_emails(recipients, subject, body):
    host = os.getenv("SMTP_HOST")
    if not host or not recipients:
        return
    try:
        msg = EmailMessage()
        msg["Subject"], msg["From"] = subject, os.getenv("SMTP_FROM", os.getenv("SMTP_USER"))
        msg["To"] = msg["From"]
        msg["Bcc"] = ", ".join(recipients)
        msg.set_content(body)
        with smtplib.SMTP(host, int(os.getenv("SMTP_PORT", 587))) as s:
            s.starttls()
            s.login(os.getenv("SMTP_USER"), os.getenv("SMTP_PASS"))
            s.send_message(msg)
    except Exception as e:  # never break a post because email failed
        print("Email failed:", e)


# ---------- users ----------
@app.post("/api/register")
def register():
    d = request.get_json(silent=True) or {}
    fields = ["name", "email", "phone", "department", "year", "roll_no"]
    clean = {k: str(d.get(k, "")).strip() for k in fields}
    if not all(clean.values()):
        return error("Please fill in every field.")
    clean["email"] = clean["email"].lower()
    if "@" not in clean["email"]:
        return error("Enter a valid email address.")
    if not clean["phone"].replace("+", "").replace(" ", "").isdigit() or len(clean["phone"]) < 10:
        return error("Enter a valid phone number.")
    with db() as c:
        row = c.execute("SELECT * FROM users WHERE email=?", (clean["email"],)).fetchone()
        if row:  # same email = welcome back, refresh details
            c.execute("""UPDATE users SET name=?,phone=?,department=?,year=?,roll_no=? WHERE id=?""",
                      (clean["name"], clean["phone"], clean["department"], clean["year"], clean["roll_no"], row["id"]))
            uid = row["id"]
        else:
            uid = c.execute("""INSERT INTO users(name,email,phone,department,year,roll_no)
                               VALUES(?,?,?,?,?,?)""", tuple(clean[k] for k in fields)).lastrowid
    return jsonify({"id": uid, **clean})


# ---------- items ----------
ITEM_SQL = """SELECT i.*, u.name AS poster_name, u.department AS poster_dept, u.year AS poster_year,
              u.phone AS poster_phone, u.email AS poster_email
              FROM items i JOIN users u ON u.id = i.user_id"""


@app.get("/api/items")
def list_items():
    kind, cat, q = request.args.get("kind"), request.args.get("category"), request.args.get("q", "").strip()
    sql, args = ITEM_SQL + " WHERE 1=1", []
    if kind in ("lost", "found"):
        sql += " AND i.kind=?"; args.append(kind)
    if cat:
        sql += " AND i.category=?"; args.append(cat)
    if q:
        sql += " AND (i.title LIKE ? OR i.description LIKE ? OR i.location LIKE ?)"
        args += [f"%{q}%"] * 3
    sql += " ORDER BY (i.status='resolved'), i.created_at DESC LIMIT 200"
    with db() as c:
        return jsonify([dict(r) for r in c.execute(sql, args)])


@app.post("/api/items")
def create_item():
    f = request.form
    uid = f.get("user_id", type=int)
    kind, title, location = f.get("kind"), f.get("title", "").strip(), f.get("location", "").strip()
    if kind not in ("lost", "found") or not title or not location:
        return error("Choose lost or found, and add a title and location.")
    with db() as c:
        poster = c.execute("SELECT * FROM users WHERE id=?", (uid,)).fetchone()
    if not poster:
        return error("Register before posting.", 401)

    image = None
    file = request.files.get("image")
    if file and file.filename:
        ext = file.filename.rsplit(".", 1)[-1].lower()
        if ext not in ALLOWED_EXT:
            return error("Photo must be a PNG, JPG, WEBP or GIF.")
        image = f"{uuid.uuid4().hex}.{ext}"
        file.save(os.path.join(UPLOADS, image))

    with db() as c:
        item_id = c.execute(
            """INSERT INTO items(user_id,kind,title,description,category,location,event_date,image)
               VALUES(?,?,?,?,?,?,?,?)""",
            (uid, kind, title[:120], f.get("description", "").strip()[:1000], f.get("category", "Other"),
             location[:120], f.get("event_date"), image)).lastrowid
        others = c.execute("SELECT id, email FROM users WHERE id != ?", (uid,)).fetchall()
        verb = "lost" if kind == "lost" else "found"
        msg = f"{poster['name']} {verb} {title} near {location}"
        c.executemany("INSERT INTO notifications(user_id,item_id,message) VALUES(?,?,?)",
                      [(u["id"], item_id, msg) for u in others])

    for u in others:  # live toast for anyone who has the site open
        push(u["id"], {"item_id": item_id, "kind": kind, "message": msg})
    threading.Thread(target=send_emails, daemon=True, args=(
        [u["email"] for u in others], f"Campus Lost & Found: {title} ({kind})",
        f"{msg}.\n\nOpen the portal to see details and contact {poster['name']}.")).start()
    return jsonify({"id": item_id}), 201


@app.post("/api/items/<int:item_id>/resolve")
def resolve(item_id):
    uid = (request.get_json(silent=True) or {}).get("user_id")
    with db() as c:
        cur = c.execute("UPDATE items SET status='resolved' WHERE id=? AND user_id=?", (item_id, uid))
    return jsonify({"ok": True}) if cur.rowcount else error("Only the person who posted can do this.", 403)


# ---------- notifications ----------
@app.get("/api/notifications")
def notifications():
    uid = request.args.get("user_id", type=int)
    with db() as c:
        rows = c.execute("""SELECT n.*, i.kind FROM notifications n JOIN items i ON i.id=n.item_id
                            WHERE n.user_id=? ORDER BY n.id DESC LIMIT 30""", (uid,)).fetchall()
        unread = c.execute("SELECT COUNT(*) FROM notifications WHERE user_id=? AND is_read=0", (uid,)).fetchone()[0]
    return jsonify({"unread": unread, "items": [dict(r) for r in rows]})


@app.post("/api/notifications/read")
def mark_read():
    uid = (request.get_json(silent=True) or {}).get("user_id")
    with db() as c:
        c.execute("UPDATE notifications SET is_read=1 WHERE user_id=?", (uid,))
    return jsonify({"ok": True})


# ---------- pages & files ----------
PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Campus Lost & Found</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Bricolage+Grotesque:wght@600;800&family=Figtree:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root{--bg:#e6ecef;--ink:#16202a;--mute:#5d6b78;--line:#c9d3da;--card:#fff;--yellow:#f5c518;--lost:#c8412f;--found:#1d7a68;
--head:'Bricolage Grotesque',Georgia,serif;--body:'Figtree',system-ui,sans-serif}
*{box-sizing:border-box;margin:0}
body{background:var(--bg);color:var(--ink);font:400 16px/1.5 var(--body);min-height:100vh}
button,input,select,textarea{font:inherit;color:inherit}
:focus-visible{outline:3px solid var(--ink);outline-offset:2px}
.wrap{max-width:1120px;margin:0 auto;padding:0 20px}
header{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:16px 0}
.brand{font:800 22px var(--head);letter-spacing:-.02em}
.brand i{display:inline-block;width:14px;height:14px;border-radius:50%;border:4px solid var(--ink);margin-right:8px;vertical-align:-1px;background:var(--yellow)}
.actions{display:flex;gap:10px;align-items:center}
.btn{border:2px solid var(--ink);background:transparent;border-radius:8px;padding:9px 16px;font-weight:700;cursor:pointer}
.btn.primary{background:var(--yellow)}
.btn:active{transform:translateY(1px)}
.bell{position:relative;width:44px;height:44px;padding:0;display:grid;place-items:center}
.bell b{position:absolute;top:-8px;right:-8px;min-width:22px;height:22px;border-radius:11px;background:var(--lost);color:#fff;font-size:12px;display:grid;place-items:center;padding:0 5px}
.bell b[hidden]{display:none}
.hero{padding:34px 0 22px;max-width:680px}
h1{font:800 clamp(32px,6vw,52px)/1.05 var(--head);letter-spacing:-.03em}
.hero p{color:var(--mute);margin-top:12px;font-size:18px}
.bar{display:flex;flex-wrap:wrap;gap:10px;margin:8px 0 26px}
.seg{display:flex;border:2px solid var(--ink);border-radius:8px;overflow:hidden;background:var(--card)}
.seg button{border:0;background:none;padding:9px 16px;font-weight:700;cursor:pointer}
.seg button[aria-pressed=true]{background:var(--ink);color:#fff}
.bar input,.bar select{border:2px solid var(--line);background:var(--card);border-radius:8px;padding:9px 12px}
.bar input{flex:1;min-width:200px}
.grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(250px,1fr));gap:26px 22px;padding-bottom:60px}
.tag{background:var(--card);border-radius:6px 6px 14px 14px;position:relative;padding-top:30px;box-shadow:0 1px 0 var(--line),0 8px 16px -10px rgba(22,32,42,.35);display:flex;flex-direction:column}
.tag::before{content:"";position:absolute;top:9px;left:50%;width:14px;height:14px;margin-left:-7px;border-radius:50%;background:var(--bg);box-shadow:inset 0 1px 2px rgba(0,0,0,.25)}
.tag.lost{border-top:6px solid var(--lost)}.tag.found{border-top:6px solid var(--found)}
.tag.done{opacity:.55}
.kind{position:absolute;top:8px;right:12px;font-weight:700;font-size:13px}
.lost .kind{color:var(--lost)}.found .kind{color:var(--found)}
.pic{aspect-ratio:4/3;background:#dfe6ea;display:grid;place-items:center;color:var(--mute);font:800 44px var(--head);overflow:hidden}
.pic img{width:100%;height:100%;object-fit:cover}
.body{padding:14px 16px 16px;display:flex;flex-direction:column;gap:6px;flex:1}
.body h3{font:700 19px/1.2 var(--head)}
.body p{color:var(--mute);font-size:14px;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden}
.meta{font-size:14px}.meta span{display:block}
.by{font-size:13px;color:var(--mute);margin-top:auto;padding-top:8px;border-top:1px dashed var(--line)}
.row{display:flex;gap:8px;margin-top:8px}
.row .btn{padding:7px 12px;font-size:14px;flex:1}
.contact{font-size:14px;background:#f1f5f7;border-radius:8px;padding:10px;display:none}
.contact.open{display:block}.contact a{color:var(--ink);font-weight:700}
.empty{grid-column:1/-1;padding:50px 0;color:var(--mute);text-align:center}
dialog{border:0;border-radius:14px;padding:0;width:min(520px,94vw);max-height:92vh;box-shadow:0 30px 80px rgba(22,32,42,.45)}
dialog::backdrop{background:rgba(22,32,42,.55)}
form{padding:24px;display:grid;gap:14px}
form h2{font:800 26px var(--head);letter-spacing:-.02em}
form .sub{color:var(--mute);margin-top:-8px;font-size:15px}
label{display:grid;gap:5px;font-weight:700;font-size:14px}
label input,label select,label textarea{border:2px solid var(--line);border-radius:8px;padding:9px 11px;font-weight:400}
label input:focus,label select:focus,label textarea:focus{border-color:var(--ink);outline:0}
.two{display:grid;grid-template-columns:1fr 1fr;gap:12px}
.err{color:var(--lost);font-size:14px;min-height:20px}
.fr{display:flex;gap:10px;justify-content:flex-end}
.panel{position:absolute;right:20px;top:68px;width:min(380px,92vw);background:var(--card);border-radius:12px;box-shadow:0 20px 50px rgba(22,32,42,.35);z-index:20;max-height:70vh;overflow:auto}
.panel[hidden]{display:none}
.panel h4{padding:14px 16px;border-bottom:1px solid var(--line);font:700 17px var(--head)}
.note{padding:12px 16px;border-bottom:1px solid #eef2f4;font-size:15px;cursor:pointer;display:flex;gap:10px}
.note.new{background:#fff8dc}.dot{width:10px;height:10px;border-radius:50%;margin-top:6px;flex:none}
.toasts{position:fixed;left:50%;bottom:20px;transform:translateX(-50%);display:grid;gap:8px;z-index:50;width:min(420px,92vw)}
.toast{background:var(--ink);color:#fff;padding:13px 16px;border-radius:10px;animation:in .25s}
@keyframes in{from{opacity:0;transform:translateY(12px)}}
@media(prefers-reduced-motion:reduce){.toast{animation:none}}
@media(max-width:520px){.two{grid-template-columns:1fr}.brand{font-size:19px}}
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div class="brand"><i></i>Campus Lost &amp; Found</div>
    <div class="actions">
      <button class="btn bell" id="bell" aria-label="Notifications">
        <svg width="20" height="20" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M6 8a6 6 0 0 1 12 0c0 7 3 9 3 9H3s3-2 3-9"/><path d="M10 21a2 2 0 0 0 4 0"/></svg>
        <b id="badge" hidden>0</b>
      </button>
      <button class="btn primary" id="postBtn">Post an item</button>
    </div>
  </header>
  <div class="panel" id="panel" hidden><h4>Recent posts</h4><div id="notes"></div></div>

  <section class="hero">
    <h1>Lost something on campus? Someone may have already found it.</h1>
    <p>Post what you lost or found. Every student gets notified the moment it goes up.</p>
  </section>

  <div class="bar">
    <div class="seg" id="seg">
      <button aria-pressed="true" data-k="">All</button><button aria-pressed="false" data-k="lost">Lost</button><button aria-pressed="false" data-k="found">Found</button>
    </div>
    <input id="q" type="search" placeholder="Search by item, place or detail" aria-label="Search">
    <select id="cat" aria-label="Category"><option value="">All categories</option></select>
  </div>
  <main class="grid" id="grid"></main>
</div>

<dialog id="regDlg">
  <form id="regForm">
    <h2>Before you start</h2>
    <p class="sub">We share these with other students only when they open an item you posted, so they can reach you.</p>
    <label>Full name<input name="name" required autocomplete="name"></label>
    <div class="two">
      <label>College email<input name="email" type="email" required autocomplete="email"></label>
      <label>Phone number<input name="phone" type="tel" required autocomplete="tel" placeholder="10 digits"></label>
    </div>
    <div class="two">
      <label>Department<input name="department" required placeholder="e.g. CSE"></label>
      <label>Year<select name="year" required><option>1st year</option><option>2nd year</option><option>3rd year</option><option>4th year</option></select></label>
    </div>
    <label>Roll number<input name="roll_no" required></label>
    <div class="err" id="regErr"></div>
    <div class="fr"><button class="btn primary" type="submit">Save and continue</button></div>
  </form>
</dialog>

<dialog id="postDlg">
  <form id="postForm">
    <h2>Post an item</h2>
    <div class="seg" id="kindSeg" style="justify-self:start">
      <button type="button" aria-pressed="true" data-k="lost">I lost it</button><button type="button" aria-pressed="false" data-k="found">I found it</button>
    </div>
    <label>What is it?<input name="title" required maxlength="120" placeholder="Black Boat headphones"></label>
    <div class="two">
      <label>Category<select name="category" id="postCat"></select></label>
      <label>Date<input name="event_date" type="date" required></label>
    </div>
    <label>Where?<input name="location" required maxlength="120" placeholder="Library, 2nd floor"></label>
    <label>Details<textarea name="description" rows="3" maxlength="1000" placeholder="Colour, marks, what is inside, where it is now"></textarea></label>
    <label>Photo (optional)<input name="image" type="file" accept="image/*"></label>
    <div class="err" id="postErr"></div>
    <div class="fr"><button class="btn" type="button" id="cancelPost">Cancel</button><button class="btn primary" type="submit">Post item</button></div>
  </form>
</dialog>
<div class="toasts" id="toasts"></div>

<script>
const CATS=['ID card','Wallet','Phone','Keys','Bag','Books','Electronics','Clothing','Other'];
const $=s=>document.querySelector(s);
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let me=null,kind='',postKind='lost',timer,es;
try{me=JSON.parse(localStorage.getItem('lf_user'))}catch(e){}

CATS.forEach(c=>{$('#cat').add(new Option(c,c));$('#postCat').add(new Option(c,c))});
$('#postForm [name=event_date]').value=new Date().toISOString().slice(0,10);

async function api(url,opt){
  const r=await fetch(url,opt);const d=await r.json().catch(()=>({}));
  if(!r.ok)throw new Error(d.error||'Something went wrong. Try again.');return d;
}
const post=(url,body)=>api(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});

function toast(msg){
  const t=document.createElement('div');t.className='toast';t.textContent=msg;$('#toasts').append(t);setTimeout(()=>t.remove(),5000);
}
function segment(root,cb){
  root.addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;
    root.querySelectorAll('button').forEach(x=>x.setAttribute('aria-pressed',x===b));cb(b.dataset.k)});
}

/* ---- registration ---- */
function needRegister(){if(!me)$('#regDlg').showModal()}
$('#regDlg').addEventListener('cancel',e=>e.preventDefault());
$('#regForm').addEventListener('submit',async e=>{
  e.preventDefault();$('#regErr').textContent='';
  try{
    me=await post('/api/register',Object.fromEntries(new FormData(e.target)));
    localStorage.setItem('lf_user',JSON.stringify(me));
    $('#regDlg').close();toast('Welcome, '+me.name.split(' ')[0]+'.');start();
  }catch(err){$('#regErr').textContent=err.message}
});

/* ---- items ---- */
const fmt=d=>d?new Date(d).toLocaleDateString('en-IN',{day:'numeric',month:'short'}):'';
async function load(){
  const p=new URLSearchParams({kind,q:$('#q').value,category:$('#cat').value});
  const items=await api('/api/items?'+p);
  $('#grid').innerHTML=items.length?items.map(card).join(''):'<div class="empty">Nothing here yet. Be the first to post an item.</div>';
}
function card(i){
  const mine=me&&i.user_id===me.id,done=i.status==='resolved';
  const pic=i.image?`<img src="/uploads/${esc(i.image)}" alt="${esc(i.title)}" loading="lazy">`:esc(i.category?.[0]||'?');
  return `<article class="tag ${i.kind} ${done?'done':''}">
    <span class="kind">${done?'Returned':i.kind==='lost'?'Lost':'Found'}</span>
    <div class="pic">${pic}</div>
    <div class="body"><h3>${esc(i.title)}</h3>
      ${i.description?`<p>${esc(i.description)}</p>`:''}
      <div class="meta"><span>${esc(i.location)}</span><span>${esc(i.category)}, ${fmt(i.event_date)}</span></div>
      <div class="by">Posted by ${esc(i.poster_name)}, ${esc(i.poster_dept)} ${esc(i.poster_year)}</div>
      <div class="contact" id="c${i.id}">Call <a href="tel:${esc(i.poster_phone)}">${esc(i.poster_phone)}</a><br>Email <a href="mailto:${esc(i.poster_email)}">${esc(i.poster_email)}</a></div>
      ${done?'':`<div class="row"><button class="btn" data-contact="${i.id}">Contact</button>${mine?`<button class="btn primary" data-done="${i.id}">Mark returned</button>`:''}</div>`}
    </div></article>`;
}
$('#grid').addEventListener('click',async e=>{
  const c=e.target.closest('[data-contact]'),d=e.target.closest('[data-done]');
  if(c)$('#c'+c.dataset.contact).classList.toggle('open');
  if(d&&confirm('Mark this item as returned?')){
    try{await post(`/api/items/${d.dataset.done}/resolve`,{user_id:me.id});load()}catch(err){toast(err.message)}
  }
});
segment($('#seg'),k=>{kind=k;load()});
$('#cat').onchange=load;
$('#q').oninput=()=>{clearTimeout(timer);timer=setTimeout(load,250)};

/* ---- posting ---- */
$('#postBtn').onclick=()=>{me?$('#postDlg').showModal():needRegister()};
$('#cancelPost').onclick=()=>$('#postDlg').close();
segment($('#kindSeg'),k=>postKind=k);
$('#postForm').addEventListener('submit',async e=>{
  e.preventDefault();$('#postErr').textContent='';
  const fd=new FormData(e.target);fd.append('kind',postKind);fd.append('user_id',me.id);
  try{
    await api('/api/items',{method:'POST',body:fd});
    e.target.reset();$('#postDlg').close();toast('Posted. Everyone has been notified.');load();
  }catch(err){$('#postErr').textContent=err.message}
});

/* ---- notifications ---- */
async function loadNotes(markRead){
  const d=await api('/api/notifications?user_id='+me.id);
  $('#badge').textContent=d.unread;$('#badge').hidden=!d.unread;
  $('#notes').innerHTML=d.items.length?d.items.map(n=>`<div class="note ${n.is_read?'':'new'}">
    <span class="dot" style="background:var(--${n.kind})"></span><span>${esc(n.message)}</span></div>`).join(''):'<div class="note">No posts yet.</div>';
  if(markRead&&d.unread){await post('/api/notifications/read',{user_id:me.id});$('#badge').hidden=true}
}
$('#bell').onclick=async()=>{
  const p=$('#panel');p.hidden=!p.hidden;if(!p.hidden)await loadNotes(true);
};
document.addEventListener('click',e=>{if(!e.target.closest('#panel,#bell'))$('#panel').hidden=true});

function listen(){
  if(es)es.close();
  es=new EventSource('/api/stream?user_id='+me.id);
  es.onmessage=e=>{const n=JSON.parse(e.data);toast(n.message);loadNotes(false);load()};
}
function start(){loadNotes(false);listen();load()}

load();
if(me)start();else needRegister();
</script>
</body>
</html>
"""

@app.get("/")
def home():
    return Response(PAGE, mimetype="text/html")


@app.get("/uploads/<path:name>")
def uploaded(name):
    return send_from_directory(UPLOADS, name)


init_db()
if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000, threaded=True, debug=False)