#!/usr/bin/env python3
"""
Mercado Público Explorer — Servidor Local v3
=============================================
Estrategia de caché elegida tras análisis de costos:

  DESCARGAR TODO el sistema: ~52 MB/día × 365 = 450 GB/año → DESCARTADO
  SOLO bajo demanda:         30 días × 2s = 60s de espera por rango → DESCARTADO
  ✓ CACHÉ SELECTIVA:         por organismo elegido, 5 workers paralelos,
                             SQLite local, ~500 KB/mes, respuesta < 50ms

Lógica:
  - Al seleccionar un organismo → precarga últimos 30 días en background (5 hilos).
  - Datos históricos (días pasados) se cachean para siempre (no cambian).
  - Datos del día actual → siempre frescos desde la API.
  - Rangos de fecha → servidos desde SQLite sin tocar la API.

Uso:
    pip install flask flask-cors requests
    python server.py
    # Con ticket propio:
    MP_TICKET=TU-TICKET python server.py
"""

import os
import sqlite3
import threading
import json
import time
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from flask import Flask, jsonify, request, send_from_directory
from flask_cors import CORS

# ── Config ─────────────────────────────────────────────────────
TICKET = os.environ.get("MP_TICKET")
if not TICKET:
    raise RuntimeError("Falta MP_TICKET")
DB_PATH   = "cache_mp.db"
TIMEOUT   = 14
MAX_ROWS  = 300
PREFETCH_DIAS = 30       # días a precargar al seleccionar organismo
PREFETCH_WORKERS = 5     # peticiones paralelas a la API

BASE_LICIT = "https://api.mercadopublico.cl/servicios/v1/publico/licitaciones.json"
BASE_OC    = "https://api.mercadopublico.cl/servicios/v1/publico/ordenesdecompra.json"
BASE_PROV  = "https://api.mercadopublico.cl/servicios/v1/Publico/Empresas/BuscarProveedor"
BASE_COMP  = "https://api.mercadopublico.cl/servicios/v1/Publico/Empresas/BuscarComprador"

app = Flask(__name__, static_folder=".")
CORS(app)

# ── SQLite ─────────────────────────────────────────────────────
_db_lock = threading.Lock()

def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with get_db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS ordenes_compra (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                organismo   TEXT NOT NULL,
                fecha       TEXT NOT NULL,   -- DDMMAAAA
                codigo      TEXT,
                nombre      TEXT,
                proveedor   TEXT,
                estado      TEXT,
                monto       REAL,
                json_raw    TEXT NOT NULL,
                cached_at   TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_oc_codigo
                ON ordenes_compra(codigo) WHERE codigo IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_oc_org_fecha
                ON ordenes_compra(organismo, fecha);

            CREATE TABLE IF NOT EXISTS licitaciones (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                organismo   TEXT NOT NULL,
                fecha       TEXT NOT NULL,
                codigo      TEXT,
                nombre      TEXT,
                estado      TEXT,
                tipo        TEXT,
                fecha_cierre TEXT,
                json_raw    TEXT NOT NULL,
                cached_at   TEXT NOT NULL
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_lit_codigo
                ON licitaciones(codigo) WHERE codigo IS NOT NULL;
            CREATE INDEX IF NOT EXISTS idx_lit_org_fecha
                ON licitaciones(organismo, fecha);

            CREATE TABLE IF NOT EXISTS dias_cacheados (
                tabla       TEXT NOT NULL,
                organismo   TEXT NOT NULL,
                fecha       TEXT NOT NULL,
                total       INTEGER DEFAULT 0,
                cached_at   TEXT NOT NULL,
                PRIMARY KEY (tabla, organismo, fecha)
            );

            CREATE TABLE IF NOT EXISTS organismos (
                codigo      TEXT PRIMARY KEY,
                nombre      TEXT NOT NULL,
                cached_at   TEXT NOT NULL
            );
        """)
    print("  ✓ Base de datos SQLite lista:", DB_PATH, flush=True)

# ── Estado de precarga ─────────────────────────────────────────
_prefetch_status: dict = {}   # organismo_codigo → {estado, progreso, total}
_prefetch_lock = threading.Lock()

def set_prefetch(org, estado, prog=0, total=0):
    with _prefetch_lock:
        _prefetch_status[org] = {"estado": estado, "progreso": prog, "total": total}

# ── Utilidades de fecha ────────────────────────────────────────
def hoy_api() -> str:
    return datetime.now().strftime("%d%m%Y")

def ayer_api() -> str:
    return (datetime.now() - timedelta(days=1)).strftime("%d%m%Y")

def fecha_a_iso(f: str) -> str:
    """DDMMAAAA → YYYY-MM-DD para comparaciones."""
    return f"{f[4:]}-{f[2:4]}-{f[:2]}"

def iso_a_api(f: str) -> str:
    """YYYY-MM-DD → DDMMAAAA"""
    y, m, d = f.split("-")
    return f"{d}{m}{y}"

def rango_fechas_api(desde: str, hasta: str) -> list[str]:
    """Genera lista de fechas DDMMAAAA entre dos fechas DDMMAAAA."""
    d = datetime.strptime(fecha_a_iso(desde), "%Y-%m-%d")
    h = datetime.strptime(fecha_a_iso(hasta),  "%Y-%m-%d")
    dias = []
    while d <= h:
        dias.append(d.strftime("%d%m%Y"))
        d += timedelta(days=1)
    return dias

# ── API externa ────────────────────────────────────────────────
def api_get(url: str, params: dict) -> dict:
    r = requests.get(url, params={**params, "ticket": TICKET}, timeout=TIMEOUT)
    r.raise_for_status()
    return r.json()

def normalizar_lista(data, key="Listado") -> list:
    if isinstance(data, list):
        return data
    for k in [key, "listaorganismos", "listaOrganismos", "Listado"]:
        v = data.get(k)
        if v:
            return [v] if isinstance(v, dict) else list(v)
    return []

# ── Guardar en SQLite ──────────────────────────────────────────
def guardar_ordenes(organismo: str, fecha: str, lista: list):
    ahora = datetime.now().isoformat()
    with _db_lock:
        with get_db() as conn:
            for o in lista:
                codigo = o.get("CodigoOrdenCompra") or o.get("Codigo")
                conn.execute("""
                    INSERT OR REPLACE INTO ordenes_compra
                    (organismo, fecha, codigo, nombre, proveedor, estado, monto, json_raw, cached_at)
                    VALUES (?,?,?,?,?,?,?,?,?)
                """, (
                    organismo, fecha, codigo,
                    o.get("Nombre") or o.get("NombreOrdenCompra"),
                    o.get("NombreProveedor") or (o.get("Proveedor") or {}).get("NombreProveedor"),
                    o.get("EstadoOrdenCompra") or o.get("Estado"),
                    o.get("Monto"),
                    json.dumps(o, ensure_ascii=False),
                    ahora
                ))
            conn.execute("""
                INSERT OR REPLACE INTO dias_cacheados (tabla, organismo, fecha, total, cached_at)
                VALUES ('ordenes', ?,?,?,?)
            """, (organismo, fecha, len(lista), ahora))

def guardar_licitaciones(organismo: str, fecha: str, lista: list):
    ahora = datetime.now().isoformat()
    with _db_lock:
        with get_db() as conn:
            for l in lista:
                codigo = l.get("CodigoLicitacion") or l.get("Codigo")
                conn.execute("""
                    INSERT OR REPLACE INTO licitaciones
                    (organismo, fecha, codigo, nombre, estado, tipo, fecha_cierre, json_raw, cached_at)
                    VALUES (?,?,?,?,?,?,?,?,?)
                """, (
                    organismo, fecha, codigo,
                    l.get("Nombre") or l.get("NombreLicitacion"),
                    l.get("EstadoLicitacion") or l.get("Estado"),
                    l.get("TipoLicitacion") or l.get("Tipo"),
                    l.get("FechaCierre"),
                    json.dumps(l, ensure_ascii=False),
                    ahora
                ))
            conn.execute("""
                INSERT OR REPLACE INTO dias_cacheados (tabla, organismo, fecha, total, cached_at)
                VALUES ('licitaciones', ?,?,?,?)
            """, (organismo, fecha, len(lista), ahora))

def dia_en_cache(tabla: str, organismo: str, fecha: str) -> bool:
    """Retorna True si el día ya está cacheado (nunca re-cachear días pasados)."""
    if fecha == hoy_api():
        return False   # el día actual siempre se refresca
    with _db_lock:
        with get_db() as conn:
            row = conn.execute(
                "SELECT 1 FROM dias_cacheados WHERE tabla=? AND organismo=? AND fecha=?",
                (tabla, organismo, fecha)
            ).fetchone()
            return row is not None

# ── Precarga en background ─────────────────────────────────────
def _fetch_un_dia_oc(organismo: str, fecha: str) -> tuple[str, list]:
    """Descarga un día de OC para un organismo. Retorna (fecha, lista)."""
    if dia_en_cache("ordenes", organismo, fecha):
        return fecha, None   # None = ya estaba, no hay que guardar
    try:
        data  = api_get(BASE_OC, {"CodigoOrganismo": organismo, "fecha": fecha})
        lista = normalizar_lista(data)
        guardar_ordenes(organismo, fecha, lista)
        return fecha, lista
    except Exception:
        return fecha, []

def _fetch_un_dia_lit(organismo: str, fecha: str) -> tuple[str, list]:
    if dia_en_cache("licitaciones", organismo, fecha):
        return fecha, None
    try:
        data  = api_get(BASE_LICIT, {"CodigoOrganismo": organismo, "fecha": fecha})
        lista = normalizar_lista(data)
        guardar_licitaciones(organismo, fecha, lista)
        return fecha, lista
    except Exception:
        return fecha, []

def precargar_organismo(organismo: str):
    """Precarga los últimos PREFETCH_DIAS días para el organismo dado.
    Corre en un hilo de background — no bloquea el servidor."""
    hoy = datetime.now()
    fechas = [
        (hoy - timedelta(days=i)).strftime("%d%m%Y")
        for i in range(PREFETCH_DIAS)
    ]
    # Filtrar las que ya están en caché
    pendientes = [f for f in fechas if not dia_en_cache("ordenes", organismo, f)]

    if not pendientes:
        set_prefetch(organismo, "listo", PREFETCH_DIAS, PREFETCH_DIAS)
        return

    total = len(pendientes)
    completados = 0
    set_prefetch(organismo, "cargando", 0, total)

    with ThreadPoolExecutor(max_workers=PREFETCH_WORKERS) as ex:
        futuros = {ex.submit(_fetch_un_dia_oc, organismo, f): f for f in pendientes}
        for fut in as_completed(futuros):
            completados += 1
            set_prefetch(organismo, "cargando", completados, total)

    # También precargar licitaciones (más rápido, menos volumen)
    pendientes_lit = [f for f in fechas if not dia_en_cache("licitaciones", organismo, f)]
    if pendientes_lit:
        with ThreadPoolExecutor(max_workers=PREFETCH_WORKERS) as ex:
            for _ in as_completed({ex.submit(_fetch_un_dia_lit, organismo, f): f for f in pendientes_lit}):
                pass

    set_prefetch(organismo, "listo", PREFETCH_DIAS, PREFETCH_DIAS)
    print(f"  ✓ Precarga completa: organismo {organismo} ({total} días)", flush=True)

# ── Caché de organismos ────────────────────────────────────────
_orgs_lock = threading.Lock()
_orgs_cache: list = []

def cargar_organismos():
    global _orgs_cache
    # Intentar desde SQLite primero
    with _orgs_lock:
        with get_db() as conn:
            rows = conn.execute("SELECT codigo, nombre FROM organismos ORDER BY nombre").fetchall()
            if rows:
                _orgs_cache = [{"CodigoEmpresa": r["codigo"], "NombreEmpresa": r["nombre"]} for r in rows]
                print(f"  ✓ {len(_orgs_cache)} organismos desde SQLite.", flush=True)
                return

    # Si no, descargar de la API
    print("  → Descargando organismos desde API…", flush=True)
    try:
        data = api_get(BASE_COMP, {})
        lista = (data.get("listaorganismos") or data.get("Listado") or data.get("listaOrganismos") or [])
        if isinstance(lista, dict):
            lista = [lista]
        ahora = datetime.now().isoformat()
        with _orgs_lock:
            with get_db() as conn:
                for o in lista:
                    cod = o.get("CodigoEmpresa") or o.get("codigo") or ""
                    nom = o.get("NombreEmpresa") or o.get("nombre") or ""
                    if cod:
                        conn.execute(
                            "INSERT OR REPLACE INTO organismos (codigo, nombre, cached_at) VALUES (?,?,?)",
                            (cod, nom, ahora)
                        )
            _orgs_cache = lista
        print(f"  ✓ {len(lista)} organismos guardados.", flush=True)
    except Exception as e:
        print(f"  ⚠ Error cargando organismos: {e}", flush=True)

# ── Rutas API ──────────────────────────────────────────────────

def ok(data, total=None, **kw):
    n = total if total is not None else (len(data) if isinstance(data, list) else 1)
    return jsonify({"ok": True, "total": n, "data": data, **kw})

def err(msg, status=400):
    return jsonify({"ok": False, "error": msg}), status


@app.route("/api/status")
def status():
    with _db_lock:
        with get_db() as conn:
            n_oc  = conn.execute("SELECT COUNT(*) FROM ordenes_compra").fetchone()[0]
            n_lit = conn.execute("SELECT COUNT(*) FROM licitaciones").fetchone()[0]
            n_dias = conn.execute("SELECT COUNT(*) FROM dias_cacheados").fetchone()[0]
    with _orgs_lock:
        n_orgs = len(_orgs_cache)
    return jsonify({
        "ok": True, "version": "3.0",
        "organismos_cache": n_orgs,
        "ordenes_db": n_oc,
        "licitaciones_db": n_lit,
        "dias_cacheados": n_dias,
        "hora": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "db": DB_PATH
    })


@app.route("/api/prefetch_status")
def prefetch_status_route():
    organismo = request.args.get("organismo", "").strip()
    with _prefetch_lock:
        st = _prefetch_status.get(organismo, {"estado": "sin_iniciar", "progreso": 0, "total": 0})
    return jsonify({"ok": True, **st})


@app.route("/api/precargar")
def precargar():
    organismo = request.args.get("organismo", "").strip()
    if not organismo:
        return err("Parámetro 'organismo' requerido")
    with _prefetch_lock:
        ya = _prefetch_status.get(organismo, {}).get("estado")
    if ya == "cargando":
        return jsonify({"ok": True, "mensaje": "ya_en_proceso"})
    threading.Thread(target=precargar_organismo, args=(organismo,), daemon=True).start()
    return jsonify({"ok": True, "mensaje": "iniciado"})


@app.route("/api/ordenes")
def ordenes():
    """
    Prioridad:
      1. codigo=XXX                       → OC exacta (API directa)
      2. organismo + desde + hasta        → rango desde SQLite (+ fetch si falta)
      3. organismo + fecha                → día desde SQLite (+ fetch si falta)
      4. organismo solo                   → ayer desde SQLite
    """
    codigo    = request.args.get("codigo", "").strip()
    organismo = request.args.get("organismo", "").strip()
    fecha     = request.args.get("fecha", "").strip()       # DDMMAAAA
    desde     = request.args.get("desde", "").strip()       # DDMMAAAA
    hasta     = request.args.get("hasta", "").strip()       # DDMMAAAA
    estado    = request.args.get("estado", "").strip().lower()

    # 1. Código exacto → API directa
    if codigo:
        try:
            data = api_get(BASE_OC, {"codigo": codigo})
            lista = normalizar_lista(data)
            if not lista and data.get("CodigoOrdenCompra"):
                lista = [data]
            return ok(lista, fuente="api_directa")
        except Exception as e:
            return err(str(e), 502)

    # 2. Rango de fechas
    if organismo and desde and hasta:
        fechas = rango_fechas_api(desde, hasta)
        # Descargar días que falten en caché
        faltantes = [f for f in fechas if not dia_en_cache("ordenes", organismo, f)]
        if faltantes:
            with ThreadPoolExecutor(max_workers=PREFETCH_WORKERS) as ex:
                list(as_completed({ex.submit(_fetch_un_dia_oc, organismo, f): f for f in faltantes}))
        # Leer desde SQLite
        with _db_lock:
            with get_db() as conn:
                placeholders = ",".join("?" * len(fechas))
                rows = conn.execute(
                    f"SELECT json_raw FROM ordenes_compra WHERE organismo=? AND fecha IN ({placeholders})",
                    [organismo] + fechas
                ).fetchall()
        lista = [json.loads(r["json_raw"]) for r in rows]
        if estado:
            lista = [o for o in lista if (o.get("EstadoOrdenCompra") or o.get("Estado") or "").lower() == estado]
        lista.sort(key=lambda x: x.get("FechaCreacion") or "", reverse=True)
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="cache_sqlite")

    # 3. Un día específico
    fecha_consulta = fecha if fecha else ayer_api()
    if organismo:
        if not dia_en_cache("ordenes", organismo, fecha_consulta):
            _fetch_un_dia_oc(organismo, fecha_consulta)
        with _db_lock:
            with get_db() as conn:
                rows = conn.execute(
                    "SELECT json_raw FROM ordenes_compra WHERE organismo=? AND fecha=?",
                    (organismo, fecha_consulta)
                ).fetchall()
        lista = [json.loads(r["json_raw"]) for r in rows]
        if estado:
            lista = [o for o in lista if (o.get("EstadoOrdenCompra") or o.get("Estado") or "").lower() == estado]
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="cache_sqlite")

    # Sin organismo → API directa
    try:
        params = {"fecha": fecha_consulta}
        if estado:
            params["estado"] = estado
        data  = api_get(BASE_OC, params)
        lista = normalizar_lista(data)
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="api_directa")
    except Exception as e:
        return err(str(e), 502)


@app.route("/api/licitaciones")
def licitaciones():
    codigo    = request.args.get("codigo", "").strip()
    organismo = request.args.get("organismo", "").strip()
    fecha     = request.args.get("fecha", "").strip()
    desde     = request.args.get("desde", "").strip()
    hasta     = request.args.get("hasta", "").strip()
    estado    = request.args.get("estado", "").strip().lower()

    if codigo:
        try:
            data = api_get(BASE_LICIT, {"codigo": codigo})
            lista = normalizar_lista(data)
            if not lista and data.get("CodigoLicitacion"):
                lista = [data]
            return ok(lista, fuente="api_directa")
        except Exception as e:
            return err(str(e), 502)

    if organismo and desde and hasta:
        fechas = rango_fechas_api(desde, hasta)
        faltantes = [f for f in fechas if not dia_en_cache("licitaciones", organismo, f)]
        if faltantes:
            with ThreadPoolExecutor(max_workers=PREFETCH_WORKERS) as ex:
                list(as_completed({ex.submit(_fetch_un_dia_lit, organismo, f): f for f in faltantes}))
        with _db_lock:
            with get_db() as conn:
                placeholders = ",".join("?" * len(fechas))
                rows = conn.execute(
                    f"SELECT json_raw FROM licitaciones WHERE organismo=? AND fecha IN ({placeholders})",
                    [organismo] + fechas
                ).fetchall()
        lista = [json.loads(r["json_raw"]) for r in rows]
        if estado:
            lista = [l for l in lista if (l.get("EstadoLicitacion") or l.get("Estado") or "").lower() == estado]
        lista.sort(key=lambda x: x.get("FechaPublicacion") or x.get("FechaCreacion") or "", reverse=True)
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="cache_sqlite")

    fecha_consulta = fecha if fecha else ayer_api()
    if organismo:
        if not dia_en_cache("licitaciones", organismo, fecha_consulta):
            _fetch_un_dia_lit(organismo, fecha_consulta)
        with _db_lock:
            with get_db() as conn:
                rows = conn.execute(
                    "SELECT json_raw FROM licitaciones WHERE organismo=? AND fecha=?",
                    (organismo, fecha_consulta)
                ).fetchall()
        lista = [json.loads(r["json_raw"]) for r in rows]
        if estado:
            lista = [l for l in lista if (l.get("EstadoLicitacion") or l.get("Estado") or "").lower() == estado]
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="cache_sqlite")

    try:
        params = {"fecha": fecha_consulta}
        if estado:
            params["estado"] = estado
        data  = api_get(BASE_LICIT, params)
        lista = normalizar_lista(data)
        return ok(lista[:MAX_ROWS], total=len(lista), fuente="api_directa")
    except Exception as e:
        return err(str(e), 502)


@app.route("/api/organismos")
def organismos():
    q = request.args.get("q", "").strip().lower()
    with _orgs_lock:
        lista = list(_orgs_cache)
    if not lista:
        try:
            data = api_get(BASE_COMP, {})
            lista = data.get("listaorganismos") or data.get("Listado") or []
            if isinstance(lista, dict):
                lista = [lista]
        except Exception as e:
            return err(str(e), 502)
    if q:
        lista = [o for o in lista if q in (o.get("NombreEmpresa") or o.get("nombre") or "").lower()]
    return ok(lista, total=len(lista))


@app.route("/api/proveedor")
def proveedor():
    rut = request.args.get("rut", "").strip()
    if not rut:
        return err("Parámetro 'rut' requerido.")
    try:
        data = api_get(BASE_PROV, {"rutempresaproveedor": rut})
        return ok(data)
    except Exception as e:
        return err(str(e), 500)


@app.route("/api/cache_info")
def cache_info():
    organismo = request.args.get("organismo", "").strip()
    with _db_lock:
        with get_db() as conn:
            if organismo:
                rows = conn.execute("""
                    SELECT tabla, COUNT(*) as dias, SUM(total) as registros
                    FROM dias_cacheados WHERE organismo=? GROUP BY tabla
                """, (organismo,)).fetchall()
            else:
                rows = conn.execute("""
                    SELECT tabla, COUNT(DISTINCT organismo) as orgs,
                           COUNT(*) as dias, SUM(total) as registros
                    FROM dias_cacheados GROUP BY tabla
                """).fetchall()
    return jsonify({"ok": True, "data": [dict(r) for r in rows]})


@app.route("/")
def index():
    return send_from_directory(".", "index.html")


# ── Arranque ───────────────────────────────────────────────────
if __name__ == "__main__":
    init_db()
    print("=" * 60)
    print("  Mercado Público Explorer v3 — Servidor Local")
    print("=" * 60)
    print(f"  URL    : http://localhost:5000")
    print(f"  Ticket : {TICKET[:8]}…  (MP_TICKET=... para cambiar)")
    print(f"  DB     : {DB_PATH}")
    print(f"  Caché  : selectiva por organismo, {PREFETCH_DIAS} días, {PREFETCH_WORKERS} workers")
    print("=" * 60)
    threading.Thread(target=cargar_organismos, daemon=True).start()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))