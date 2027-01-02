"""Buat akun admin, koneksi ClickHouse, 11 kartu, dan dashboard lewat API Metabase."""
import json, os, urllib.error, urllib.request, uuid

URL = "http://metabase:3000"
EMAIL, SANDI = "admin@kantin.local", "KantinLab#2026x"
sesi_token = None

def api(method, path, data=None):
    headers = {"Content-Type": "application/json"}
    if sesi_token:
        headers["X-Metabase-Session"] = sesi_token
    req = urllib.request.Request(URL + path, method=method, headers=headers,
                                 data=None if data is None else json.dumps(data).encode())
    try:
        body = urllib.request.urlopen(req, timeout=120).read()
    except urllib.error.HTTPError as e:
        raise SystemExit(f"GAGAL {method} {path}: {e.code} {e.read().decode()[:600]}")
    return json.loads(body) if body else None

props = api("GET", "/api/session/properties")
if not props.get("has-user-setup"):
    sesi_token = api("POST", "/api/setup", {
        "token": props["setup-token"],
        "user": {"first_name": "Admin", "last_name": "Kantin", "email": EMAIL, "password": SANDI},
        "prefs": {"site_name": "Kelompok Kantin", "allow_tracking": False}})["id"]
else:
    sesi_token = api("POST", "/api/session", {"username": EMAIL, "password": SANDI})["id"]
api("PUT", "/api/setting/report-timezone", {"value": "Asia/Makassar"})

semua = api("GET", "/api/database")
semua = semua.get("data", []) if isinstance(semua, dict) else semua
db = next((d["id"] for d in semua if d["name"] == "Kantin"), None)
if db is None:
    db = api("POST", "/api/database", {"engine": "clickhouse", "name": "Kantin", "details": {
        "host": "clickhouse", "port": 8123, "dbname": "kantin", "user": "dashboard", "ssl": False,
        "password": os.getenv("DASHBOARD_PASSWORD", "dashboard-lab-only")}})["id"]

F = "FROM kantin.penjualan FINAL WHERE sesi = {{sesi}} [[AND gerai = {{gerai}}]]"
def xy(x, y):
    return {"graph.dimensions": [x], "graph.metrics": [y]}

# nama, jenis, SQL, pengaturan, baris, kolom, lebar, tinggi
KARTU = [
    ("Transaksi valid", "scalar", f"SELECT sum(sukses)+sum(gagal) {F}", {}, 0, 0, 5, 3),
    ("Pembayaran sukses", "scalar", f"SELECT sum(sukses) {F}", {}, 0, 5, 5, 3),
    ("Barang terjual", "scalar", f"SELECT sum(unit) {F}", {}, 0, 10, 4, 3),
    ("Pendapatan (Rp)", "scalar", f"SELECT sum(pendapatan) {F}", {}, 0, 14, 5, 3),
    ("Persen gagal (%)", "scalar", f"SELECT round(100*sum(gagal)/(sum(sukses)+sum(gagal)),2) {F}", {}, 0, 19, 5, 3),
    ("Pendapatan per menit", "line", f"SELECT menit, sum(pendapatan) AS total {F} GROUP BY menit ORDER BY menit",
     xy("menit", "total"), 3, 0, 16, 6),
    ("Status pembayaran", "pie",
     f"SELECT 'sukses' AS status, sum(sukses) AS n {F} UNION ALL SELECT 'gagal', sum(gagal) {F}",
     {"pie.dimension": "status", "pie.metric": "n"}, 3, 16, 8, 6),
    ("Unit per menu", "bar", f"SELECT nama_menu, sum(unit) AS total_unit {F} GROUP BY nama_menu",
     xy("nama_menu", "total_unit"), 9, 0, 8, 6),
    ("Pendapatan per gerai", "bar", f"SELECT gerai, sum(pendapatan) AS total {F} GROUP BY gerai ORDER BY gerai",
     xy("gerai", "total"), 9, 8, 8, 6),
    ("Transaksi per cara bayar", "bar", f"SELECT pembayaran, sum(sukses)+sum(gagal) AS n {F} GROUP BY pembayaran",
     xy("pembayaran", "n"), 9, 16, 8, 6),
    ("Peringatan: gagal di atas 10%", "table",
     f"SELECT gerai, round(100*sum(gagal)/(sum(sukses)+sum(gagal)),2) AS persen_gagal {F} "
     "GROUP BY gerai HAVING persen_gagal > 10", {}, 15, 0, 24, 4),
]

def tag(nama, label, default=None):
    t = {"id": str(uuid.uuid4()), "name": nama, "display-name": label, "type": "text"}
    if default:
        t["default"] = default
    return t

isi = []
for n, (nama, jenis, sql, atur, baris, kolom, lebar, tinggi) in enumerate(KARTU, 1):
    card = api("POST", "/api/card", {
        "name": nama, "display": jenis, "visualization_settings": atur,
        "dataset_query": {"type": "native", "database": db, "native": {"query": sql, "template-tags": {
            "sesi": tag("sesi", "Sesi", "latihan"), "gerai": tag("gerai", "Gerai")}}}})["id"]
    isi.append({"id": -n, "card_id": card, "row": baris, "col": kolom, "size_x": lebar, "size_y": tinggi,
                "parameter_mappings": [{"parameter_id": "p_" + v, "card_id": card,
                                        "target": ["variable", ["template-tag", v]]} for v in ("sesi", "gerai")]})
    print("kartu dibuat:", nama)

filter_ = [{"id": "p_sesi", "name": "Sesi", "slug": "sesi", "type": "category", "default": "latihan"},
           {"id": "p_gerai", "name": "Gerai", "slug": "gerai", "type": "category"}]
dash = api("POST", "/api/dashboard", {"name": "Dashboard Kantin", "parameters": filter_})["id"]
api("PUT", f"/api/dashboard/{dash}", {"dashcards": isi, "parameters": filter_})
print(f"\nSELESAI: http://localhost:3000/dashboard/{dash}")
print(f"Login: {EMAIL} / {SANDI}")
