#!/usr/bin/env python3
"""Página pública (sin login) para consultar el estado de coberturas por rango de trámites.

- Solo lectura. Nunca muestra cédulas ni nombres.
- Oracle se consulta cada REFRESCO segundos; las visitas se responden desde memoria.
- El orden de la cola replica el ORDER BY del worker (src/cobertura_pdf.py). Si cambia allá, cambiarlo aquí.
"""
from __future__ import annotations

import html
import json
import os
import sys
import threading
import time
from datetime import datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

REFRESCO = 300
MAX_RANGO = 5000
DATO_VIEJO = 1800
WORKER_DETENIDO = 7200
ESTADO_WORKER = ROOT / "logs" / "cobertura_auto_resume_state.json"

SQL_FILAS = """
    SELECT TRIM(TO_CHAR(DIG_TRAMITE)) || '|' || TRIM(TO_CHAR(FE_PLA_ANIOMES)) || '|' ||
           NVL(TO_CHAR(DIG_FECHA_HASTA, 'YYYY-MM-DD'), '1900-01-01') || '|' ||
           NVL(TRIM(DIG_PLANILLADO), 'N') || '|' || NVL(TRIM(DIG_COBERTURA), 'N') || '|' ||
           TRIM(TO_CHAR(DIG_ID_TRAMITE)) || '|' || TO_CHAR(DIG_FECHA_COBERTURA, 'YYYY-MM-DD')
    FROM DIGITALIZACION.DIGITALIZACION
    WHERE DIG_TRAMITE IS NOT NULL
      AND TRIM(TO_CHAR(FE_PLA_ANIOMES)) IN (
            TO_CHAR(SYSDATE, 'YYYYMM'), TO_CHAR(ADD_MONTHS(SYSDATE, -1), 'YYYYMM'))
"""
SQL_RITMO = """
    SELECT COUNT(*) / 7 FROM DIGITALIZACION.DIGITALIZACION
    WHERE TRIM(DIG_COBERTURA) = 'S'
      AND DIG_FECHA_COBERTURA >= TRUNC(SYSDATE) - 7 AND DIG_FECHA_COBERTURA < TRUNC(SYSDATE)
"""


def armar_foto(lineas: list[str], ritmo: float, momento: datetime) -> dict:
    """Convierte las filas de Oracle en {tramite: (estado, fecha_hasta, posicion, fecha_generada)}."""
    filas = [linea.split("|") for linea in lineas]
    cola = [f for f in filas if f[3] == "S" and f[4] == "N"]
    # Mes, fecha hasta, trámite e id como texto, todos descendentes; Oracle pone NULL primero en DESC.
    cola.sort(key=lambda f: (f[1], f[2], f[0], f[5] == "", f[5]), reverse=True)
    posicion: dict[str, int] = {}
    for i, f in enumerate(cola, 1):
        posicion[f[0]] = i

    tramites: dict[int, tuple[str, str, int, str]] = {}
    for tramite, _mes, hasta, planillado, cobertura, _id, generada in filas:
        if not tramite.isdigit():
            continue
        if tramite in posicion:
            estado = "PENDIENTE"
        elif cobertura == "S":
            estado = "GENERADA"
        elif cobertura == "X":
            estado = "REVISION"
        else:
            estado = "SIN_PLANILLAR"
        tramites[int(tramite)] = (estado, hasta, posicion.get(tramite, 0), generada)
    return {"tramites": tramites, "ritmo": ritmo, "momento": momento, "cola": len(cola)}


def fecha_estimada(posicion: int, ritmo: float, desde: datetime) -> datetime | None:
    return desde + timedelta(days=posicion / ritmo) if ritmo >= 1 else None


def validar_rango(desde: str, hasta: str) -> tuple[int, int]:
    desde, hasta = desde.strip(), (hasta.strip() or desde.strip())
    for valor in (desde, hasta):
        if not (valor.isascii() and valor.isdigit() and len(valor) <= 10):
            raise ValueError("Escriba solo números en «desde» y «hasta».")
    a, b = sorted((int(desde), int(hasta)))
    if b - a + 1 > MAX_RANGO:
        raise ValueError(f"El rango es muy grande. Consulte hasta {MAX_RANGO:,} trámites a la vez.")
    return a, b


def leer_oracle() -> dict:
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")
    from src.oracle_jdbc import oracle_connect

    conn = oracle_connect(os.environ["ORACLE_AUTO_USER"], os.environ["ORACLE_AUTO_PASSWORD"])
    try:
        st = conn.jconn.createStatement()
        st.setQueryTimeout(60)
        st.setFetchSize(2000)
        rs = st.executeQuery(SQL_FILAS)
        lineas = []
        while rs.next():
            lineas.append(str(rs.getString(1)))
        rs = st.executeQuery(SQL_RITMO)
        rs.next()
        ritmo = float(rs.getDouble(1))
        return armar_foto(lineas, ritmo, datetime.now())
    finally:
        conn.close()


FOTO: dict | None = None


def refrescar_siempre() -> None:
    global FOTO
    while True:
        inicio = time.monotonic()
        try:
            FOTO = leer_oracle()
            print(f"Foto: {len(FOTO['tramites'])} trámites, {FOTO['cola']} en cola, "
                  f"{FOTO['ritmo']:.0f}/día, {time.monotonic() - inicio:.1f}s", flush=True)
            espera = REFRESCO
        except Exception as exc:
            print(f"No se pudo leer Oracle: {type(exc).__name__}: {exc}", flush=True)
            espera = 60
        time.sleep(espera)


def worker_detenido() -> bool:
    try:
        ultimo = datetime.fromisoformat(json.loads(ESTADO_WORKER.read_text())["last_progress_at"])
        return time.time() - ultimo.timestamp() > WORKER_DETENIDO
    except Exception:
        return False  # sin dato no se afirma que esté detenido


CSS = """
:root{color-scheme:light dark;--f:#f5f7f9;--c:#fff;--t:#17212b;--s:#566472;--b:#d5dce3;--a:#0b5c8a;--at:#fff;--w:#fff4d6;--wt:#5c4300}
@media(prefers-color-scheme:dark){:root{--f:#12181e;--c:#1b232b;--t:#e8edf2;--s:#a3b0bd;--b:#34404b;--a:#7cc4ee;--at:#0c1a24;--w:#40330f;--wt:#ffe6a3}}
*{box-sizing:border-box}body{margin:0;background:var(--f);color:var(--t);font:16px/1.5 system-ui,sans-serif}
main{max-width:820px;margin:auto;padding:28px 16px}h1{font-size:1.5rem;margin:0 0 4px}h2{font-size:1.1rem;margin:28px 0 8px}
p{margin:6px 0}.s{color:var(--s);font-size:.92rem}form{display:flex;flex-wrap:wrap;gap:12px;align-items:end;margin:20px 0}
label{flex:1 1 180px;font-weight:600}input{display:block;width:100%;margin-top:4px;padding:10px;font:inherit;border:1px solid var(--b);border-radius:6px;background:var(--c);color:var(--t)}
button{padding:11px 22px;font:inherit;font-weight:600;border:0;border-radius:6px;background:var(--a);color:var(--at);cursor:pointer}
.r{background:var(--c);border:1px solid var(--b);border-radius:8px;padding:16px 18px}.r strong{font-size:1.2rem}
.w{background:var(--w);color:var(--wt);border-radius:6px;padding:10px 14px;margin:12px 0}
details{margin:16px 0}summary{cursor:pointer;font-weight:600;color:var(--a);padding:8px 0}
.x{overflow-x:auto}table{width:100%;border-collapse:collapse;background:var(--c)}th,td{text-align:left;padding:8px 10px;border-bottom:1px solid var(--b);font-variant-numeric:tabular-nums}
"""
NOMBRES = {
    "GENERADA": "Generada",
    "PENDIENTE": "En cola",
    "REVISION": "Requiere revisión",
    "SIN_PLANILLAR": "Aún no planillada",
}


def dia(f: datetime) -> str:
    return f.strftime("%d/%m/%Y")


def dia_iso(texto: str) -> str:
    return "—" if texto in ("", "1900-01-01") else dia(datetime.strptime(texto, "%Y-%m-%d"))


def filas_por_rango(foto: dict, a: int, b: int) -> list[tuple]:
    return [(t, *foto["tramites"][t]) for t in range(a, b + 1) if t in foto["tramites"]]


def filas_por_fecha(foto: dict, fecha: str) -> list[tuple]:
    try:
        iso = datetime.strptime(fecha.strip(), "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        raise ValueError("La fecha no es válida.") from None
    return sorted((t, *v) for t, v in foto["tramites"].items() if v[1] == iso)


def resultado(foto: dict, filas: list[tuple], titulo: str, detenido: bool) -> str:
    if not filas:
        return (f'<div class="w">{titulo}: no hay trámites en las planillas del mes actual ni del anterior. '
                "Revise lo que escribió.</div>")
    cuenta = {k: sum(1 for f in filas if f[1] == k) for k in NOMBRES}
    pendientes = [f for f in filas if f[1] == "PENDIENTE"]
    ritmo, base = foto["ritmo"], foto["momento"]
    p = []
    if detenido:
        p.append('<div class="w">El proceso de generación no registra avance en las últimas horas. '
                 "Las fechas pueden atrasarse.</div>")
    p.append('<div class="r">')
    if pendientes:
        ultima = fecha_estimada(max(f[3] for f in pendientes), ritmo, base)
        cuando = f"No antes del {dia(ultima)}" if ultima else "Sin fecha estimada por ahora"
        p.append(f"<p>{titulo}, fecha estimada para completar:</p><p><strong>{cuando}</strong></p>"
                 f"<p>Faltan {len(pendientes):,} de {len(filas):,} trámites. Están entre el "
                 f"{pendientes[0][0]} y el {pendientes[-1][0]}.</p>"
                 '<p class="s">Puede tardar más: se atienden primero las fechas de atención más '
                 "recientes, y los trámites nuevos pasan adelante.</p>")
    elif cuenta["GENERADA"] == len(filas):
        p.append(f"<p><strong>Las {len(filas):,} coberturas ya están generadas.</strong></p><p>{titulo}</p>")
    else:
        p.append("<p><strong>No hay trámites en cola en esta consulta.</strong></p>")
    p.append("</div><h2>Resumen</h2><div class=x><table><tr><th>Estado<th>Trámites</tr>")
    p += [f"<tr><td>{NOMBRES[k]}<td>{n:,}</tr>" for k, n in cuenta.items() if n]
    p.append("</table></div>")
    if cuenta["SIN_PLANILLAR"]:
        p.append('<p class="s">Las que aún no están planilladas no entran a la cola hasta que se planillen.</p>')
    faltan = [f for f in filas if f[1] != "GENERADA"]
    listas = [f for f in filas if f[1] == "GENERADA"]
    if faltan:
        p.append(f"<details{'' if listas else ' open'}><summary>Ver trámites que faltan ({len(faltan):,})</summary>"
                 "<div class=x><table><tr><th>Trámite<th>Fecha de atención<th>Estado<th>No antes del</tr>")
        for t, estado, hasta, pos, _ in faltan:
            est = fecha_estimada(pos, ritmo, base) if pos else None
            p.append(f"<tr><td>{t}<td>{dia_iso(hasta)}<td>{NOMBRES[estado]}<td>{dia(est) if est else '—'}</tr>")
        p.append("</table></div></details>")
    if listas:
        p.append(f"<details{'' if faltan else ' open'}><summary>Ver trámites ya generados ({len(listas):,})</summary>"
                 "<div class=x><table><tr><th>Trámite<th>Fecha de atención<th>Generada el</tr>")
        p += [f"<tr><td>{t}<td>{dia_iso(hasta)}<td>{dia_iso(gen)}</tr>" for t, _, hasta, _, gen in listas]
        p.append("</table></div></details>")
    return "".join(p)


def pagina(foto: dict | None, desde: str, hasta: str, ahora: datetime, detenido: bool,
           fecha: str = "") -> tuple[int, str]:
    codigo, cuerpo, pie = 200, "", ""
    if foto is None:
        codigo, cuerpo = 503, '<div class="w">Cargando datos. Intente de nuevo en un minuto.</div>'
    else:
        edad = (ahora - foto["momento"]).total_seconds()
        pie = (f'<p class="s">Datos de las {foto["momento"]:%H:%M} del {dia(foto["momento"])}. '
               f'En cola: {foto["cola"]:,}. Ritmo de los últimos 7 días: {foto["ritmo"]:,.0f} por día.</p>')
        if edad > DATO_VIEJO:
            cuerpo = '<div class="w">No se han podido actualizar los datos. Lo que ve puede estar desactualizado.</div>'
        if fecha.strip() or desde.strip() or hasta.strip():
            try:
                if fecha.strip():
                    filas = filas_por_fecha(foto, fecha)
                    titulo = f"Atenciones del {dia_iso(fecha.strip())}"
                else:
                    a, b = validar_rango(desde or hasta, hasta)
                    filas, titulo = filas_por_rango(foto, a, b), f"Trámites {a} a {b}"
                cuerpo += resultado(foto, filas, titulo, detenido)
            except ValueError as exc:
                codigo = 400
                cuerpo += f'<div class="w">{html.escape(str(exc))}</div>'
    d, h, f = (html.escape(v[:20], quote=True) for v in (desde, hasta, fecha))
    return codigo, (
        '<!DOCTYPE html><html lang="es"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width,initial-scale=1"><title>Consulta de coberturas</title>'
        f"<style>{CSS}</style></head><body><main><h1>Consulta de coberturas</h1>"
        '<p class="s">Vea si las coberturas de un rango de trámites o de una fecha ya están generadas y cuándo se estiman las que faltan.</p>'
        f'<form method="get" action="/"><label>Trámite desde<input name="desde" inputmode="numeric" required value="{d}"></label>'
        f'<label>Trámite hasta<input name="hasta" inputmode="numeric" value="{h}"></label><button>Buscar por trámite</button></form>'
        f'<form method="get" action="/"><label>Fecha de atención<input type="date" name="fecha" required value="{f}"></label>'
        '<button>Buscar por fecha</button></form>'
        f"{cuerpo}{pie}</main></body></html>")


class Manejador(BaseHTTPRequestHandler):
    timeout = 15
    server_version = "consulta"
    sys_version = ""

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path != "/":
            self.send_error(404)
            return
        q = parse_qs(url.query)
        codigo, texto = pagina(FOTO, q.get("desde", [""])[0], q.get("hasta", [""])[0],
                               datetime.now(), worker_detenido(), q.get("fecha", [""])[0])
        datos = texto.encode()
        self.send_response(codigo)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(datos)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy",
                         "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(datos)

    def log_message(self, *args) -> None:
        pass


def main() -> None:
    host = os.environ.get("CONSULTA_HOST", "127.0.0.1")
    puerto = int(os.environ.get("CONSULTA_PUERTO", "8502"))
    servidor = ThreadingHTTPServer((host, puerto), Manejador)
    threading.Thread(target=refrescar_siempre, daemon=True).start()
    print(f"Consulta pública en http://{host}:{puerto}", flush=True)
    servidor.serve_forever()


if __name__ == "__main__":
    main()
