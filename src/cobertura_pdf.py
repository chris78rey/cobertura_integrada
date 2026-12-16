from __future__ import annotations

import csv
import hashlib
import json
import os
import random
import re
import atexit
import collections
import queue
import subprocess
import threading
import time
import shutil
import zipfile
import types
from datetime import datetime
from pathlib import Path
from typing import Any, Callable

import psutil

from src.oracle_jdbc import actualizar_cobertura_por_tramite_valor, oracle_connect
from src.observability import CYCLIC_SUMMARY_LOG, append_cyclic_jsonl
from src.project_paths import PROJECT_ROOT
from src import validacion_nombre


def _validate_id_generacion(value: str) -> str:
    clean_value = str(value or "").strip()

    if not clean_value:
        raise RuntimeError("Debe ingresar el ID_GENERACION.")

    if not re.match(r"^[A-Za-z0-9_.-]+$", clean_value):
        raise RuntimeError(
            "ID_GENERACION inválido. Solo se permiten letras, números, punto, guion y guion bajo."
        )

    return clean_value


def _validar_dig_tramite_opcional(value: str | None) -> str:
    """
    Valida DIG_TRAMITE opcional.
    Si viene vacío, no filtra por trámite.
    Si viene con valor, solo permite números para evitar filtros peligrosos.
    """
    tramite = str(value or "").strip()

    if not tramite:
        return ""

    if not re.fullmatch(r"\d{1,30}", tramite):
        raise RuntimeError(
            "DIG_TRAMITE inválido. Debe contener solo números. Ejemplo válido: 5899568."
        )

    return tramite


def _safe_name(value: str) -> str:
    value = str(value or "").strip()
    value = re.sub(r"[^A-Za-z0-9_.-]+", "_", value)
    return value.strip("._-") or "SIN_NOMBRE"


def _es_cedula_valida_para_pdf(value: str | None) -> bool:
    """
    Valida la cédula antes de invocar Node.
    Evita retries lentos cuando Oracle trae datos claramente malformados.
    """
    cedula = str(value or "").strip()
    return bool(re.fullmatch(r"\d{10}", cedula))


def _modo_fast_activo() -> bool:
    valor = str(os.environ.get("COBERTURA_FAST_MODE", "1") or "").strip().lower()
    return valor in {"1", "true", "yes", "y", "si", "sí", "on"}


def _parametros_node_rendimiento() -> tuple[int, int, float]:
    fast_mode = _modo_fast_activo()
    timeout_default = "30" if fast_mode else "120"
    retries_default = "3" if fast_mode else "3"
    delay_default = "0.25" if fast_mode else "1.0"

    timeout_seconds = int(os.environ.get("COBERTURA_NODE_TIMEOUT_SECONDS", timeout_default) or timeout_default)
    max_retries = int(os.environ.get("COBERTURA_NODE_MAX_RETRIES", retries_default) or retries_default)
    max_retries = max(3, max_retries)
    delay_seconds = float(os.environ.get("COBERTURA_NODE_RETRY_DELAY", delay_default) or delay_default)

    return timeout_seconds, max_retries, delay_seconds


def _pausa_menor_edad_entre_peticiones() -> float:
    valor = os.environ.get("COBERTURA_MENOR_EDAD_PAUSA_SEGUNDOS", "3").strip()
    try:
        pausa = float(valor)
    except Exception:
        pausa = 3.0
    return max(0.0, pausa)


def _pausa_entre_tramites() -> float:
    valor = os.environ.get("COBERTURA_PAUSA_ENTRE_TRAMITES_SEGUNDOS", "8").strip()
    try:
        pausa = float(valor)
    except Exception:
        pausa = 8.0
    return max(0.0, pausa)


def _dias_busqueda_auto() -> int:
    """
    Si AUTO_FECHA_HASTA_DIAS_ATRAS viene definido con un entero positivo,
    el worker usa una ventana de trabajo de mes actual + mes anterior.
    """
    valor = str(os.environ.get("AUTO_FECHA_HASTA_DIAS_ATRAS", "") or "").strip()
    if not valor.isdigit():
        return 0
    dias = int(valor)
    return dias if dias > 0 else 0


def _parse_fecha_yyyy_mm_dd(valor: str | None) -> datetime | None:
    raw = str(valor or "").strip()
    if not raw:
        return None
    try:
        return datetime.strptime(raw, "%Y-%m-%d")
    except Exception:
        return None


def _texto_indica_servicio_no_disponible(valor: Any) -> bool:
    if isinstance(valor, dict):
        return any(_texto_indica_servicio_no_disponible(v) for v in valor.values())
    if isinstance(valor, list):
        return any(_texto_indica_servicio_no_disponible(v) for v in valor)
    if isinstance(valor, (str, int, float, bool)):
        texto = str(valor).strip().lower()
        texto = (
            texto.replace("á", "a")
            .replace("é", "e")
            .replace("í", "i")
            .replace("ó", "o")
            .replace("ú", "u")
            .replace("ü", "u")
        )
        return "servicio no disponible" in texto or "service unavailable" in texto
    return False


def _json_portal_indica_servicio_no_disponible(json_path: Path) -> bool:
    if not json_path.exists() or not json_path.is_file():
        return False
    try:
        data = json.loads(json_path.read_text(encoding="utf-8"))
    except Exception:
        return False
    return _texto_indica_servicio_no_disponible(data)


def _pdf_texto_indica_servicio_no_disponible(pdf_path: Path) -> bool:
    """True si el PDF dice "Servicio no disponible" en alguna fila (el portal no pudo consultar a una institución).

    El modo original (el PDF que entrega el portal) no deja JSON acompañante, así que hay que leer el PDF.
    Si no se puede leer el texto devuelve False: esta revisión nunca bloquea por un fallo propio.
    """
    try:
        texto = validacion_nombre.texto_de_pdf(pdf_path)
    except Exception:
        return False
    return _texto_indica_servicio_no_disponible(" ".join(texto.split()))


def _pdf_resultado_indica_servicio_no_disponible(pdf_path: Path) -> bool:
    return _json_portal_indica_servicio_no_disponible(
        pdf_path.with_suffix(".json")
    ) or _pdf_texto_indica_servicio_no_disponible(pdf_path)


def _next_cc_output_name(
    output_dir: Path,
    used_names: set[str],
    overwrite: bool = False,
) -> str:
    """
    Devuelve el siguiente nombre disponible dentro de una carpeta:

    CC
    CC_01
    CC_02
    CC_03

    El generador Node agregará la extensión .pdf.
    """

    if overwrite:
        if "CC" not in used_names:
            used_names.add("CC")
            return "CC"

        index = 1
        while True:
            candidate = f"CC_{index:02d}"
            if candidate not in used_names:
                used_names.add(candidate)
                return candidate
            index += 1

    if "CC" not in used_names and not (output_dir / "CC.pdf").exists():
        used_names.add("CC")
        return "CC"

    index = 1

    while True:
        candidate = f"CC_{index:02d}"
        pdf_path = output_dir / f"{candidate}.pdf"

        if candidate not in used_names and not pdf_path.exists():
            used_names.add(candidate)
            return candidate

        index += 1


def _nombre_cc_por_secuencia(indice: int, total: int) -> str:
    if total <= 1:
        return "CC"
    return f"CC_{indice:02d}"


PDF_CC_REGEX = re.compile(r"^CC(?:_\d{2})?\.pdf$", re.IGNORECASE)
CC_INPUT_MANIFEST_NAME = ".cobertura_cc_input_manifest.json"
CC_LOCAL_BACKUP_ROOT = PROJECT_ROOT / "logs" / "backup_cc_locales_por_reproceso"


def _listar_cc_locales(planilla_dir: Path) -> list[Path]:
    if not planilla_dir.exists() or not planilla_dir.is_dir():
        return []
    return sorted(
        p for p in planilla_dir.iterdir()
        if p.is_file() and PDF_CC_REGEX.fullmatch(p.name)
    )


def _cc_manifest_path(planilla_dir: Path) -> Path:
    return planilla_dir / CC_INPUT_MANIFEST_NAME


def _payload_firma_cc(
    registro: dict[str, str],
    cedulas_a_generar: list[dict[str, str]],
    expected_pdf_names: list[str],
) -> dict[str, Any]:
    return {
        "version": 1,
        "dig_tramite": str(registro.get("dig_tramite", "")).strip(),
        "dig_id_tramite": str(registro.get("dig_id_tramite", "")).strip(),
        "dig_id_generacion": str(registro.get("dig_id_generacion", "")).strip(),
        "fe_pla_aniomes": str(registro.get("fe_pla_aniomes", "")).strip(),
        "dig_fecha_hasta": str(registro.get("dig_fecha_hasta", "")).strip(),
        "dig_fecha_alta": str(registro.get("dig_fecha_alta", "")).strip(),
        "dig_menor_edad": str(registro.get("dig_menor_edad", "")).strip(),
        "cedulas": [
            {
                "orden": index,
                "tipo": str(item.get("tipo", "")).strip(),
                "cedula": str(item.get("cedula", "")).strip(),
                "fecha_pdf": str(item.get("fecha_pdf", "")).strip(),
                "fecha_tipo": str(item.get("fecha_tipo", "")).strip(),
            }
            for index, item in enumerate(cedulas_a_generar, start=1)
        ],
        "expected_pdf_names": list(expected_pdf_names),
    }


def _firma_cc(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _leer_manifest_cc(planilla_dir: Path) -> dict[str, Any]:
    path = _cc_manifest_path(planilla_dir)
    try:
        if not path.exists():
            return {}
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _cc_locales_corresponden_a_oracle(
    planilla_dir: Path,
    expected_pdf_names: list[str],
    firma_actual: str,
) -> bool:
    manifest = _leer_manifest_cc(planilla_dir)
    if manifest.get("firma") != firma_actual:
        return False
    if list(manifest.get("expected_pdf_names") or []) != list(expected_pdf_names):
        return False
    actuales = [p.name for p in _listar_cc_locales(planilla_dir)]
    return actuales == list(expected_pdf_names)


def _resguardar_cc_locales(
    *,
    planilla_dir: Path,
    run_id: str,
    tramite: str,
) -> list[tuple[Path, Path]]:
    existentes = _listar_cc_locales(planilla_dir)
    if not existentes:
        return []

    backup_dir = CC_LOCAL_BACKUP_ROOT / _safe_name(run_id) / _safe_name(tramite)
    backup_dir.mkdir(parents=True, exist_ok=True)

    respaldados: list[tuple[Path, Path]] = []
    for pdf in existentes:
        backup_path = backup_dir / pdf.name
        if backup_path.exists():
            backup_path = backup_dir / f"{pdf.stem}_{datetime.now().strftime('%H%M%S_%f')}{pdf.suffix}"
        shutil.move(str(pdf), str(backup_path))
        respaldados.append((backup_path, pdf))
    return respaldados


def _restaurar_cc_locales(respaldados: list[tuple[Path, Path]], planilla_dir: Path, expected_pdf_names: list[str]) -> None:
    planilla_dir.mkdir(parents=True, exist_ok=True)

    for name in expected_pdf_names:
        pdf_actual = planilla_dir / name
        if pdf_actual.exists():
            try:
                pdf_actual.unlink()
            except Exception:
                pass

    for backup_path, original_path in reversed(respaldados):
        try:
            if backup_path.exists():
                shutil.move(str(backup_path), str(original_path))
        except Exception:
            pass


def _guardar_manifest_cc(
    *,
    planilla_dir: Path,
    payload: dict[str, Any],
    firma_actual: str,
    expected_pdf_names: list[str],
    run_id: str,
) -> None:
    manifest = {
        "firma": firma_actual,
        "payload": payload,
        "expected_pdf_names": list(expected_pdf_names),
        "run_id": run_id,
        "updated_at": datetime.now().isoformat(timespec="seconds"),
    }
    _cc_manifest_path(planilla_dir).write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def _limpiar_local_post_sincronizacion(
    *,
    planilla_dir: Path,
    pdfs_generados: list[Path],
) -> dict[str, Any]:
    """
    Limpia la evidencia local cuando el trámite ya fue generado, sincronizado y cerrado.

    Se borran:
    - los PDFs generados en esta corrida
    - el manifiesto local de CC, si existe
    - la carpeta del trámite si queda vacía
    """

    removed_files: list[str] = []
    removed_manifest = False
    removed_dir = False

    for pdf in pdfs_generados:
        try:
            if pdf.exists():
                pdf.unlink()
                removed_files.append(str(pdf))
        except Exception:
            pass

    manifest_path = _cc_manifest_path(planilla_dir)
    try:
        if manifest_path.exists():
            manifest_path.unlink()
            removed_manifest = True
    except Exception:
        pass

    try:
        if planilla_dir.exists() and planilla_dir.is_dir() and not any(planilla_dir.iterdir()):
            planilla_dir.rmdir()
            removed_dir = True
    except Exception:
        pass

    return {
        "removed_files": removed_files,
        "removed_manifest": removed_manifest,
        "removed_dir": removed_dir,
    }


def _escribir_marca_local(
    planilla_dir: Path,
    tramite: str,
    paso: bool,
    mensaje: str,
    detalles: list[str] | None = None,
) -> Path:
    planilla_dir.mkdir(parents=True, exist_ok=True)
    marca_path = planilla_dir / ("PASO.txt" if paso else "FALLO.txt")
    lineas = [
        f"TRAMITE: {tramite}",
        f"RESULTADO: {'PASO' if paso else 'FALLO'}",
        f"MENSAJE: {mensaje}",
        f"TS: {datetime.now().isoformat(timespec='seconds')}",
    ]
    if detalles:
        lineas.append("DETALLES:")
        for item in detalles:
            lineas.append(f"- {item}")
    lineas.append("")
    marca_path.write_text("\n".join(lineas), encoding="utf-8")
    return marca_path


def _resguardar_carpeta_tramite_existente(planilla_dir: Path) -> Path | None:
    """
    Si ya existe la carpeta del trámite, la renombra para no mezclar restos viejos
    con una nueva regeneración.

    Ejemplos:
    - 5967477 -> 5967477_
    - 5967477_ -> 5967477_20260511_190000
    """

    if not planilla_dir.exists():
        return None

    base_name = planilla_dir.name.rstrip("_") or planilla_dir.name
    parent = planilla_dir.parent
    candidato = parent / f"{base_name}_"

    if candidato.exists():
        candidato = parent / f"{base_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"

    try:
        shutil.move(str(planilla_dir), str(candidato))
        return candidato
    except Exception:
        return None


def _modo_archivar_carpeta_tramite_activo() -> bool:
    valor = str(os.environ.get("COBERTURA_ARCHIVAR_CARPETA_TRAMITE", "0") or "").strip().lower()
    return valor in {"1", "true", "yes", "y", "si", "sí", "on"}


def _archivar_carpeta_tramite_si_corresponde(planilla_dir: Path) -> Path | None:
    """
    Si el modo opcional está activo, mueve la carpeta del trámite a un respaldo
    con sufijo de timestamp para arrancar limpio sin borrar evidencia.

    Si el modo está apagado, conserva el comportamiento actual y no toca la carpeta.
    """
    if not _modo_archivar_carpeta_tramite_activo():
        return None
    return _resguardar_carpeta_tramite_existente(planilla_dir)


def _sincronizar_tramite_inmediato(
    *,
    output_dir: Path,
    tramite: str,
    logger: Any,
) -> dict[str, Any]:
    from src.auto_resume_state import (
        marcar_sync_activo,
        marcar_sync_finalizado,
        marcar_tramite_sync_error,
        marcar_tramite_sync_ok,
    )
    from src.repo_sync import ejecutar_sync_repo

    detalle_inicio = f"Sincronización inmediata del trámite {tramite}."
    logger.event(
        "SYNC_IMMEDIATE_START",
        dig_tramite=tramite,
        output_dir=str(output_dir),
    )
    marcar_sync_activo(tramite, detalle_inicio)

    try:
        sync_timeout_seconds = int(
            os.environ.get("COBERTURA_SYNC_TIMEOUT_SECONDS", "1200") or "1200"
        )
        sync_result = ejecutar_sync_repo(
            output_dir=str(output_dir),
            dig_tramite=tramite,
            timeout_seconds=sync_timeout_seconds,
        )
    except Exception as exc:
        msg = f"Error ejecutando sync inmediato para trámite {tramite}: {exc}"
        logger.error(
            "SYNC_IMMEDIATE_EXCEPTION",
            exc,
            dig_tramite=tramite,
            output_dir=str(output_dir),
        )
        marcar_tramite_sync_error(tramite, msg)
        marcar_sync_finalizado(
            detalle=msg,
            sync_pending=True,
        )
        return {
            "ok": False,
            "already_running": False,
            "returncode": -3,
            "stdout": "",
            "error": msg,
        }

    stdout = str(sync_result.get("stdout") or "")
    if stdout:
        logger.event(
            "SYNC_IMMEDIATE_STDOUT",
            dig_tramite=tramite,
            stdout=_limitar_texto(stdout),
            returncode=sync_result.get("returncode", ""),
        )

    if sync_result.get("ok") and sync_result.get("returncode") == 0:
        marcar_tramite_sync_ok(tramite)
        marcar_sync_finalizado(
            detalle=f"Sync inmediato OK para trámite {tramite}.",
            sync_pending=False,
        )
    else:
        error = (
            sync_result.get("error")
            or f"Returncode: {sync_result.get('returncode')}"
        )
        marcar_tramite_sync_error(tramite, error)
        marcar_sync_finalizado(
            detalle=f"Sync inmediato con error para trámite {tramite}.",
            sync_pending=True,
        )

    return sync_result


# Caída del portal: si fallan seguidas PORTAL_CAIDO_RACHA consultas por falta de respuesta del portal,
# el portal no responde para nadie. Desde ahí, esos fallos NO cuentan como intento del trámite (no lo
# llevan a X) y el generador espera PORTAL_CAIDO_PAUSA segundos antes de seguir. La racha vuelve a cero
# en cuanto un trámite sale bien o falla por otra causa (el portal sí respondió).
CATEGORIAS_FALLA_PORTAL = {"TIMEOUT", "RED_PORTAL", "PORTAL_503", "PORTAL_LIMITO_CONSULTA", "SERVICIO_NO_DISPONIBLE"}
PORTAL_CAIDO_RACHA = max(1, int(os.environ.get("COBERTURA_PORTAL_CAIDO_RACHA", "5") or 5))
PORTAL_CAIDO_PAUSA = max(0, int(os.environ.get("COBERTURA_PORTAL_CAIDO_PAUSA_SEGUNDOS", "300") or 0))


def _es_falla_de_portal(detalle: dict) -> bool:
    return str(detalle.get("categoria") or "") in CATEGORIAS_FALLA_PORTAL


# Intentos del trámite (mismo contador que _marcar_tramite_x_en_oracle) antes de aceptar que
# falte la cobertura de un dependiente.
INTENTOS_DEPENDIENTE = 3


def _falla_permanente_de_dato(detalle: dict) -> bool:
    """El dependiente no se puede consultar por un dato malo que no se arregla reintentando:
    la cédula no tiene formato o el portal dice que el número de identificación no es correcto."""
    if detalle.get("categoria") == "CEDULA_INVALIDA":
        return True
    texto = " ".join(str(detalle.get(k) or "") for k in ("error_tecnico", "causa", "stderr", "stdout")).lower()
    return "no esta correcto el n" in texto or "no está correcto el n" in texto


def _dependiente_no_bloquea(tramite: str, detalle: dict) -> bool:
    """¿Se puede marcar el trámite como hecho aunque falle la cobertura de este dependiente?

    Antes era siempre que sí, y el trámite quedaba en S con coberturas de menos y nunca se
    reintentaba. Ahora solo si el dato del dependiente es malo (no se arregla reintentando) o si
    el trámite ya fallo INTENTOS_DEPENDIENTE - 1 veces. En los demás casos (portal lento, sin
    respuesta, «Servicio no disponible», sin logos...) el fallo bloquea: el trámite queda en N y se
    reintenta en el siguiente ciclo, sin pasar a X por esto."""
    if _falla_permanente_de_dato(detalle):
        return True
    try:
        from src.auto_resume_state import obtener_fallos_tramite
        previos = obtener_fallos_tramite(tramite)
    except Exception:
        return True  # si no se puede leer el contador, se mantiene el comportamiento anterior
    return previos >= INTENTOS_DEPENDIENTE - 1


def _marcar_tramite_x_en_oracle(
    *,
    username: str,
    password: str,
    tramite: str,
    motivo: str,
    logger: Any | None = None,
    dig_id_tramite: str = "",
    min_reintentos: int = 3,
) -> None:
    from src.auto_resume_state import reiniciar_fallos_tramite, registrar_fallo_tramite

    tramite = str(tramite or "").strip()
    if not tramite:
        return

    attempts = registrar_fallo_tramite(tramite, motivo, status="FAIL")
    if attempts < max(1, int(min_reintentos or 1)):
        if logger is not None:
            logger.event(
                "ORACLE_RETRY_DEFERRAL",
                dig_tramite=tramite,
                dig_id_tramite=str(dig_id_tramite or "").strip(),
                attempts=attempts,
                min_reintentos=min_reintentos,
                motivo=motivo,
            )
        return

    try:
        res = actualizar_cobertura_por_tramite_valor(username, password, tramite, "X")
        if logger is not None:
            logger.event(
                "ORACLE_UPDATE_END",
                dig_tramite=tramite,
                dig_id_tramite=str(dig_id_tramite or "").strip(),
                ok=bool(res.get("ok")),
                affected=res.get("affected", 0),
                verified=bool(res.get("verified")),
                already_closed=bool(res.get("already_closed")),
                error=res.get("error", ""),
                nuevo_valor="DIG_COBERTURA=X",
                motivo=motivo,
                attempts=attempts,
            )
        reiniciar_fallos_tramite(tramite)
    except Exception as exc:
        if logger is not None:
            logger.error(
                "ORACLE_UPDATE_ERROR_X",
                exc,
                dig_tramite=tramite,
                dig_id_tramite=str(dig_id_tramite or "").strip(),
                motivo=motivo,
                attempts=attempts,
            )


def _limitar_texto(value, max_chars=1200):
    text = str(value or "").strip()
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + "\n... TEXTO RECORTADO ..."


CATEGORIA_NOMBRE_NO_COINCIDE = "NOMBRE_NO_COINCIDE"
CATEGORIA_SERVICIO_NO_DISPONIBLE = "SERVICIO_NO_DISPONIBLE"


def _diagnosticar_fallo_pdf(
    result_node: dict,
    pdf_path: Path,
    cedula: str,
    fecha: str,
) -> dict:
    stdout = _limitar_texto(result_node.get("stdout", ""))
    stderr = _limitar_texto(result_node.get("stderr", ""))
    error = _limitar_texto(result_node.get("error", ""))

    texto = f"{error}\n{stderr}\n{stdout}".lower()

    if result_node.get("categoria") == CATEGORIA_SERVICIO_NO_DISPONIBLE:
        return {
            "categoria": CATEGORIA_SERVICIO_NO_DISPONIBLE,
            "causa": "El portal respondió 'Servicio no disponible' en alguna institución (IESS, ISSFA o ISSPOL): el PDF no sirve como cobertura.",
            "sugerencia": (
                "El PDF no se guardó. El trámite queda para reintento; si se repite todo el día, "
                "el servicio de esa institución está caído y hay que esperar."
            ),
            "cedula": cedula,
            "fecha": fecha,
            "pdf_esperado": str(pdf_path),
            "stdout": "",
            "stderr": "",
            "error_tecnico": error,
            "attempts": str(result_node.get("attempts", "")),
            "returncode": str(result_node.get("returncode", "")),
        }

    if result_node.get("categoria") == CATEGORIA_NOMBRE_NO_COINCIDE:
        return {
            "categoria": CATEGORIA_NOMBRE_NO_COINCIDE,
            "causa": "El nombre impreso en el PDF no corresponde a la persona consultada (el portal mezcló datos de otra consulta).",
            "sugerencia": (
                "El PDF no se guardó. El trámite queda para reintento; si se repite, revisar "
                "los eventos PDF_NOMBRE_NO_COINCIDE y el nombre de referencia en Oracle."
            ),
            "cedula": cedula,
            "fecha": fecha,
            "pdf_esperado": str(pdf_path),
            "stdout": "",
            "stderr": "",
            "error_tecnico": error,
            "attempts": str(result_node.get("attempts", "")),
            "returncode": str(result_node.get("returncode", "")),
        }

    if "timeout" in texto:
        causa = "La consulta tard\u00f3 demasiado y se agot\u00f3 el tiempo de espera."
        sugerencia = "Reintentar m\u00e1s tarde. Revisar si el portal est\u00e1 lento o si hay demasiada carga en el servidor."
        categoria = "TIMEOUT"
    elif "eacces" in texto or "permission denied" in texto or "permiso" in texto:
        causa = "La aplicaci\u00f3n no pudo escribir el archivo PDF en la carpeta destino."
        sugerencia = "Revisar permisos de escritura sobre la carpeta de salida y propietario del proceso Streamlit."
        categoria = "PERMISOS"
    elif "enoent" in texto or "no such file" in texto or "no existe" in texto:
        causa = "Falta una ruta, script, recurso o carpeta necesaria para generar el PDF."
        sugerencia = "Revisar COBERTURA_NODE_PROJECT_DIR, scripts/generate_pdf.js, assets y carpeta de salida."
        categoria = "RUTA_O_ARCHIVO_FALTANTE"
    elif "network" in texto or "fetch" in texto or "socket" in texto or "econn" in texto:
        causa = "Hubo un problema de red al consultar el portal."
        sugerencia = "Revisar conexi\u00f3n a internet, disponibilidad del portal y estabilidad de red."
        categoria = "RED_PORTAL"
    elif "503 service temporarily unavailable" in texto or "<title>503 service temporarily unavailable</title>" in texto:
        causa = "El portal respondi\u00f3 503 y no pudo atender la consulta en ese momento."
        sugerencia = "Marcar el trámite como X y dejarlo fuera del flujo automático hasta revisión manual."
        categoria = "PORTAL_503"
    elif "captcha" in texto or "forbidden" in texto or "403" in texto or "429" in texto:
        causa = "El portal rechaz\u00f3 o limit\u00f3 temporalmente la consulta."
        sugerencia = "Bajar el ritmo de consultas, reintentar m\u00e1s tarde y revisar si el portal cambi\u00f3 su comportamiento."
        categoria = "PORTAL_LIMITO_CONSULTA"
    elif not pdf_path.exists():
        causa = "El generador termin\u00f3, pero el PDF esperado no apareci\u00f3 en la carpeta."
        sugerencia = "Revisar salida t\u00e9cnica de Node, nombre esperado del PDF, ruta de salida y assets del generador."
        categoria = "PDF_NO_CREADO"
    elif pdf_path.exists() and pdf_path.stat().st_size <= 0:
        causa = "El PDF fue creado, pero qued\u00f3 vac\u00edo."
        sugerencia = "Eliminar el PDF vac\u00edo y regenerar. Revisar respuesta del portal y plantilla de generaci\u00f3n."
        categoria = "PDF_VACIO"
    else:
        causa = "No se pudo determinar autom\u00e1ticamente la causa exacta."
        sugerencia = "Revisar el log t\u00e9cnico JSONL, stderr/stdout de Node y probar manualmente esa c\u00e9dula y fecha."
        categoria = "ERROR_DESCONOCIDO"

    return {
        "categoria": categoria,
        "causa": causa,
        "sugerencia": sugerencia,
        "cedula": cedula,
        "fecha": fecha,
        "pdf_esperado": str(pdf_path),
        "stdout": stdout,
        "stderr": stderr,
        "error_tecnico": error,
        "attempts": str(result_node.get("attempts", "")),
        "returncode": str(result_node.get("returncode", "")),
    }


def _registrar_resumen_ciclico(
    *,
    run_id: str,
    tramite: str,
    cedula: str,
    estado: str,
    fecha_hasta: str,
    fecha_alta: str,
    pdfs_generados: list[Path],
    sync_ok: bool = False,
    sync_returncode: int | str | None = None,
    oracle_ok: bool = False,
    oracle_affected: int | str | None = None,
    detalle: str = "",
    error_categoria: str = "",
) -> None:
    append_cyclic_jsonl(
        CYCLIC_SUMMARY_LOG,
        {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "run_id": run_id,
            "tramite": str(tramite or "").strip(),
            "cedula": str(cedula or "").strip(),
            "estado": str(estado or "").strip(),
            "fecha_hasta": str(fecha_hasta or "").strip(),
            "fecha_alta": str(fecha_alta or "").strip(),
            "pdfs": [p.name for p in pdfs_generados],
            "pdf_count": len(pdfs_generados),
            "sync_ok": bool(sync_ok),
            "sync_returncode": "" if sync_returncode is None else str(sync_returncode),
            "oracle_ok": bool(oracle_ok),
            "oracle_affected": "" if oracle_affected is None else str(oracle_affected),
            "detalle": str(detalle or "").strip(),
            "error_categoria": str(error_categoria or "").strip(),
        },
        max_records=20,
    )


def _crear_zip_coberturas(
    zip_path: Path,
    files: list[Path],
    base_root: Path,
) -> Path:
    """
    Crea un ZIP respetando la estructura de carpetas.

    Ejemplo:
    5827922/CC_01.pdf
    5827922/CC_02.pdf
    5827926/CC.pdf
    """

    zip_path.parent.mkdir(parents=True, exist_ok=True)

    unique_files: list[Path] = []
    seen: set[str] = set()

    for file_path in files:
        file_path = file_path.resolve()

        if not file_path.exists():
            continue

        key = str(file_path)

        if key in seen:
            continue

        seen.add(key)
        unique_files.append(file_path)

    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zip_file:
        for file_path in unique_files:
            arcname = file_path.relative_to(base_root.resolve())
            zip_file.write(file_path, arcname)

    return zip_path


def _get_node_project_dir() -> Path:
    raw = os.environ.get("COBERTURA_NODE_PROJECT_DIR", "").strip()

    if not raw:
        raise RuntimeError(
            "Falta configurar COBERTURA_NODE_PROJECT_DIR en el .env. "
            "Debe apuntar a la carpeta del proyecto Node donde existe scripts/generate_pdf.js."
        )

    path = Path(raw).expanduser().resolve()

    if not path.exists():
        raise RuntimeError(f"No existe COBERTURA_NODE_PROJECT_DIR: {path}")

    script = path / _script_generador_pdf()

    if not script.exists():
        raise RuntimeError(f"No existe el generador PDF: {script}")

    return path


def _get_output_root() -> Path:
    raw = os.environ.get("COBERTURA_OUTPUT_DIR", "").strip()

    if raw:
        path = Path(raw).expanduser().resolve()
    else:
        path = Path.cwd() / "salida_coberturas"

    path.mkdir(parents=True, exist_ok=True)
    return path


def _validar_fe_pla_aniomes_desde_backend(valor: str) -> str:
    """
    Valida FE_PLA_ANIOMES desde backend.
    Evita valores vacíos, mal escritos o meses imposibles.
    Formato permitido: YYYYMM. Ejemplo: 202604.
    """
    mes = str(valor or "").strip()

    if not re.fullmatch(r"\d{6}", mes):
        raise ValueError(
            "FE_PLA_ANIOMES desde debe tener formato YYYYMM. Ejemplo válido: 202604."
        )

    numero_mes = int(mes[4:6])

    if numero_mes < 1 or numero_mes > 12:
        raise ValueError(
            "FE_PLA_ANIOMES tiene un mes inválido. Debe estar entre 01 y 12. Ejemplo válido: 202604."
        )

    return mes


STOP_FLAG = Path("config/stop_cobertura.flag")


def _get_stop_flag() -> Path:
    base = Path(__file__).resolve().parent.parent
    return base / "config" / "stop_cobertura.flag"


def proceso_debe_parar() -> bool:
    return _get_stop_flag().exists()


def medir_carga_sistema(output_root: Path) -> dict:
    cpu = psutil.cpu_percent(interval=0.3)
    memoria = psutil.virtual_memory().percent
    disco = psutil.disk_usage(str(output_root)).percent

    return {
        "cpu": cpu,
        "memoria": memoria,
        "disco": disco,
    }


def calcular_espera_dinamica(
    output_root: Path,
    segundos_pdf: float = 0,
    errores_consecutivos: int = 0,
) -> tuple[float, str]:
    """
    Calcula una espera din\u00e1mica, pero con l\u00edmite absoluto entre 1 y 7 segundos.

    Regla oficial:
    - Ritmo r\u00e1pido: 1 a 2 segundos.
    - Ritmo normal: 1 a 4 segundos.
    - Carga media: 4 a 5.5 segundos.
    - Carga alta o errores repetidos: 5.5 a 7 segundos.
    - Nunca superar 7 segundos.
    """
    carga = medir_carga_sistema(output_root)

    cpu = carga["cpu"]
    memoria = carga["memoria"]
    disco = carga["disco"]

    if disco >= 95:
        return random.uniform(6, 7), (
            f"Carga cr\u00edtica: disco {disco:.1f}%. "
            "Se mantiene ritmo muy conservador sin superar 7 segundos."
        )

    if cpu >= 90 or memoria >= 90 or errores_consecutivos >= 5:
        return random.uniform(5.5, 7), (
            f"Carga alta: CPU {cpu:.1f}%, RAM {memoria:.1f}%, "
            f"errores consecutivos {errores_consecutivos}. "
            "Se baja el ritmo dentro del l\u00edmite de 7 segundos."
        )

    if cpu >= 75 or memoria >= 80 or segundos_pdf >= 15 or errores_consecutivos >= 3:
        return random.uniform(4, 5.5), (
            f"Carga media: CPU {cpu:.1f}%, RAM {memoria:.1f}%, "
            f"\u00faltimo PDF {segundos_pdf:.1f}s. "
            "Se aplica espera moderada."
        )

    return random.uniform(1, 4), (
        f"Carga normal: CPU {cpu:.1f}%, RAM {memoria:.1f}%. "
        "Ritmo normal."
    )


def contar_registros_cobertura(
    username: str,
    password: str,
    id_generacion: str,
    timeout_seconds: int = 60,
) -> dict[str, Any]:
    id_generacion = _validate_id_generacion(id_generacion)

    conn = None
    prepared_statement = None
    result_set = None

    sql = """
        SELECT COUNT(1)
        FROM (
            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_cedula cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_cedula IS NOT NULL

            UNION

            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_dependiente_01 cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_dependiente_01 IS NOT NULL

            UNION

            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_dependiente_02 cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_dependiente_02 IS NOT NULL
        )
    """

    try:
        conn = oracle_connect(username, password)
        java_conn = conn.jconn

        prepared_statement = java_conn.prepareStatement(sql)
        prepared_statement.setString(1, id_generacion)
        prepared_statement.setString(2, id_generacion)
        prepared_statement.setString(3, id_generacion)
        prepared_statement.setQueryTimeout(int(timeout_seconds))

        result_set = prepared_statement.executeQuery()

        total = 0
        if result_set.next():
            total = int(result_set.getLong(1))

        return {
            "ok": True,
            "id_generacion": id_generacion,
            "rows": total,
            "found": total > 0,
        }

    finally:
        if result_set:
            try:
                result_set.close()
            except Exception:
                pass

        if prepared_statement:
            try:
                prepared_statement.close()
            except Exception:
                pass

        if conn:
            try:
                conn.close()
            except Exception:
                pass


def obtener_registros_cobertura(
    username: str,
    password: str,
    id_generacion: str,
    timeout_seconds: int = 120,
    fetch_size: int = 1000,
) -> list[dict[str, str]]:
    id_generacion = _validate_id_generacion(id_generacion)

    conn = None
    prepared_statement = None
    result_set = None

    sql = """
        SELECT planilla,
               cedula,
               fecha_pdf,
               fecha_texto
        FROM (
            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_cedula cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf,
                   TO_CHAR(d.dig_fecha_planilla, 'DD-MM-YYYY') fecha_texto
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_cedula IS NOT NULL

            UNION

            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_dependiente_01 cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf,
                   TO_CHAR(d.dig_fecha_planilla, 'DD-MM-YYYY') fecha_texto
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_dependiente_01 IS NOT NULL

            UNION

            SELECT TO_CHAR(d.dig_tramite) planilla,
                   d.dig_dependiente_02 cedula,
                   TO_CHAR(d.dig_fecha_planilla, 'YYYY-MM-DD') fecha_pdf,
                   TO_CHAR(d.dig_fecha_planilla, 'DD-MM-YYYY') fecha_texto
              FROM digitalizacion d
             WHERE d.dig_id_generacion = ?
               AND d.dig_fecha_planilla IS NOT NULL
               AND d.dig_planillado = 'S'
               AND d.dig_dependiente_02 IS NOT NULL
        )
        ORDER BY planilla, cedula
    """

    registros: list[dict[str, str]] = []

    try:
        conn = oracle_connect(username, password)
        java_conn = conn.jconn

        prepared_statement = java_conn.prepareStatement(sql)
        prepared_statement.setString(1, id_generacion)
        prepared_statement.setString(2, id_generacion)
        prepared_statement.setString(3, id_generacion)
        prepared_statement.setQueryTimeout(int(timeout_seconds))
        prepared_statement.setFetchSize(int(fetch_size))

        result_set = prepared_statement.executeQuery()

        while result_set.next():
            registros.append(
                {
                    "planilla": str(result_set.getString(1) or "").strip(),
                    "cedula": str(result_set.getString(2) or "").strip(),
                    "fecha_pdf": str(result_set.getString(3) or "").strip(),
                    "fecha_texto": str(result_set.getString(4) or "").strip(),
                }
            )

        return registros

    finally:
        if result_set:
            try:
                result_set.close()
            except Exception:
                pass

        if prepared_statement:
            try:
                prepared_statement.close()
            except Exception:
                pass

        if conn:
            try:
                conn.close()
            except Exception:
                pass


def _modo_pdf_original_activo() -> bool:
    """COBERTURA_PDF_MODE=original descarga el PDF que genera el portal; cualquier otro valor usa el dibujado local."""
    return os.environ.get("COBERTURA_PDF_MODE", "dibujado").strip().lower() == "original"


def _script_generador_pdf() -> str:
    return "scripts/generate_pdf_original.js" if _modo_pdf_original_activo() else "scripts/generate_pdf.js"


def _espera_limite_portal(stdout: str, stderr: str) -> int:
    """Segundos a esperar cuando el portal indica límite de consultas (salida 3 del generador original)."""
    for texto in (stdout, stderr):
        for linea in reversed((texto or "").strip().splitlines()):
            try:
                valor = json.loads(linea).get("retry_after_seconds")
            except Exception:
                continue
            if isinstance(valor, (int, float)) and valor > 0:
                return int(valor)
    return 135


def _dormir_vigilando_parada(segundos: int, motivo: str = "límite de consultas del portal") -> bool:
    """Duerme por tramos de 1 s; devuelve False si se pidió parar el proceso durante la espera.

    Cada ~60 s emite una señal de vida: sin ella el watchdog (10 min sin progreso) reiniciaría el
    servicio a mitad de una espera larga por límite de consultas del portal (hasta ~61 min).
    """
    inicio = time.time()
    fin = inicio + segundos
    proxima_senal = inicio
    while time.time() < fin:
        if proceso_debe_parar():
            return False
        ahora = time.time()
        if ahora >= proxima_senal:
            proxima_senal = ahora + 60
            try:
                from src.auto_resume_state import heartbeat_job

                restante = max(0, int(fin - ahora))
                heartbeat_job(
                    detalle=f"Esperando por {motivo} ({restante // 60} min {restante % 60} s restantes).",
                )
            except Exception:
                pass  # una falla al escribir el estado no debe romper la espera
        time.sleep(1)
    return True


def _modo_pdf_persistente_activo() -> bool:
    """En modo original reutiliza un solo Chromium (servidor Node) entre consultas. COBERTURA_PDF_PERSISTENTE=0 lo desactiva."""
    return _modo_pdf_original_activo() and os.environ.get("COBERTURA_PDF_PERSISTENTE", "1").strip() != "0"


class _PdfOriginalWorker:
    """Proceso Node persistente (generate_pdf_original.js --server): un navegador para muchas consultas."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._proc: subprocess.Popen | None = None
        self._key: tuple[str, str] | None = None
        self._q: queue.Queue = queue.Queue()
        self._stderr: collections.deque = collections.deque(maxlen=40)
        self._seq = 0

    def _leer_stdout(self, proc: subprocess.Popen, q: queue.Queue) -> None:
        for linea in proc.stdout:  # type: ignore[union-attr]
            try:
                q.put(json.loads(linea))
            except Exception:
                continue
        q.put({"_eof": True})

    def _leer_stderr(self, proc: subprocess.Popen) -> None:
        # Se conserva en memoria (para diagnosticar caídas) y en logs/pdf_original_server.log
        # (consultas lentas y errores del servidor Node, útil para observar al portal).
        log_path = PROJECT_ROOT / "logs" / "pdf_original_server.log"
        for linea in proc.stderr:  # type: ignore[union-attr]
            texto = linea.rstrip()
            self._stderr.append(texto)
            try:
                log_path.parent.mkdir(parents=True, exist_ok=True)
                with log_path.open("a", encoding="utf-8") as fh:
                    fh.write(texto + "\n")
            except Exception:
                pass  # el registro nunca debe romper la lectura del servidor

    def _detener(self) -> None:
        proc, self._proc = self._proc, None
        if proc is None:
            return
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            pass

    def _arrancar(self, node_bin: str, node_project_dir: Path, timeout_s: int) -> None:
        self._detener()
        self._q = queue.Queue()
        proc = subprocess.Popen(
            [node_bin, "scripts/generate_pdf_original.js", "--server", "--timeout", str(timeout_s)],
            cwd=str(node_project_dir),
            text=True,
            encoding="utf-8",
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=1,
        )
        self._proc = proc
        self._key = (node_bin, str(node_project_dir))
        threading.Thread(target=self._leer_stdout, args=(proc, self._q), daemon=True).start()
        threading.Thread(target=self._leer_stderr, args=(proc,), daemon=True).start()
        try:
            listo = self._q.get(timeout=30)
        except queue.Empty:
            self._detener()
            raise RuntimeError("El servidor Node de PDF original no respondió al arrancar")
        if not listo.get("ready"):
            self._detener()
            raise RuntimeError(f"El servidor Node de PDF original no arrancó: {' | '.join(self._stderr)}")

    def solicitar(
        self,
        node_bin: str,
        node_project_dir: Path,
        cedula: str,
        fecha_pdf: str,
        output_dir: Path,
        output_name: str,
        timeout_s: int,
    ) -> dict[str, Any]:
        with self._lock:
            if (
                self._proc is None
                or self._proc.poll() is not None
                or self._key != (node_bin, str(node_project_dir))
            ):
                self._arrancar(node_bin, node_project_dir, timeout_s)
            self._seq += 1
            req_id = self._seq
            req = {
                "id": req_id,
                "cedula": cedula,
                "fecha": fecha_pdf,
                "output_name": output_name,
                "output_dir": str(output_dir),
            }
            try:
                self._proc.stdin.write(json.dumps(req) + "\n")  # type: ignore[union-attr]
                self._proc.stdin.flush()  # type: ignore[union-attr]
            except Exception as exc:
                self._detener()
                raise RuntimeError(f"No se pudo enviar la consulta al servidor Node: {exc}")
            fin = time.time() + int(timeout_s) + 30
            while True:
                restante = fin - time.time()
                if restante <= 0:
                    self._detener()  # se reinicia en la próxima consulta
                    raise subprocess.TimeoutExpired(cmd="generate_pdf_original.js --server", timeout=timeout_s)
                try:
                    resp = self._q.get(timeout=restante)
                except queue.Empty:
                    continue
                if resp.get("_eof"):
                    self._detener()
                    raise RuntimeError(f"El servidor Node terminó inesperadamente: {' | '.join(self._stderr)}")
                if resp.get("id") == req_id:
                    return resp

    def reiniciar(self) -> None:
        """Mata el servidor Node (y su Chromium); la siguiente consulta arranca uno nuevo, sin estado previo."""
        with self._lock:
            self._detener()

    def cerrar(self) -> None:
        with self._lock:
            if self._proc is not None and self._proc.stdin:
                try:
                    self._proc.stdin.close()
                    self._proc.wait(timeout=5)
                except Exception:
                    pass
            self._detener()


_PDF_ORIGINAL_WORKER = _PdfOriginalWorker()
atexit.register(_PDF_ORIGINAL_WORKER.cerrar)


def _ejecutar_node_una_vez(
    node_bin: str,
    cmd: list[str],
    node_project_dir: Path,
    cedula: str,
    fecha_pdf: str,
    output_dir: Path,
    output_name: str,
    timeout_s: int,
):
    """Una ejecución del generador. Devuelve algo con returncode/stdout/stderr (como subprocess.run)."""
    if _modo_pdf_persistente_activo():
        resp = _PDF_ORIGINAL_WORKER.solicitar(
            node_bin, node_project_dir, cedula, fecha_pdf, output_dir, output_name, timeout_s
        )
        code = int(resp.get("exit_code", 1))
        return types.SimpleNamespace(
            returncode=code,
            stdout=json.dumps(resp, ensure_ascii=False),
            stderr="" if code == 0 else str(resp.get("error") or ""),
        )
    return subprocess.run(
        cmd,
        cwd=str(node_project_dir),
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        timeout=int(timeout_s),
        check=False,
    )


def _run_node_pdf_generator(
    node_project_dir: Path,
    cedula: str,
    fecha_pdf: str,
    output_dir: Path,
    output_name: str,
    single_timeout_seconds: int,
    max_retries: int,
    delay_seconds: float,
    expected_pdf_path: Path | None = None,
) -> dict[str, Any]:
    node_bin = os.environ.get("COBERTURA_NODE_BIN", "node").strip() or "node"

    cmd = [
        node_bin,
        _script_generador_pdf(),
        "--cedula",
        cedula,
        "--fecha",
        fecha_pdf,
        "--output_name",
        output_name,
        "--output_dir",
        str(output_dir),
    ]

    last_error = ""
    last_stdout = ""
    last_stderr = ""
    last_returncode = -1

    attempt = 0
    esperas_limite = 0
    while attempt < max_retries:
        attempt += 1
        try:
            completed = _ejecutar_node_una_vez(
                node_bin, cmd, node_project_dir, cedula, fecha_pdf, output_dir, output_name, single_timeout_seconds
            )

            if completed.returncode == 0:
                if expected_pdf_path is not None:
                    if expected_pdf_path.exists() and expected_pdf_path.stat().st_size > 0:
                        return {
                            "ok": True,
                            "stdout": completed.stdout,
                            "stderr": completed.stderr,
                            "attempts": attempt,
                            "returncode": completed.returncode,
                            "cmd": " ".join(cmd),
                        }
                    last_error = (
                        f"El generador terminó con código 0 pero no dejó el PDF esperado: "
                        f"{expected_pdf_path}"
                    )
                    last_stdout = completed.stdout
                    last_stderr = completed.stderr
                    last_returncode = completed.returncode
                else:
                    return {
                        "ok": True,
                        "stdout": completed.stdout,
                        "stderr": completed.stderr,
                        "attempts": attempt,
                        "returncode": completed.returncode,
                        "cmd": " ".join(cmd),
                    }

            last_error = (
                completed.stderr.strip()
                or completed.stdout.strip()
                or f"Node terminó con código {completed.returncode}"
            )
            last_stdout = completed.stdout
            last_stderr = completed.stderr
            last_returncode = completed.returncode

            # Límite de consultas del portal (salida 3): esperar lo que indica el portal y NO gastar intento.
            if completed.returncode == 3 and _modo_pdf_original_activo():
                esperas_limite += 1
                if esperas_limite > 5:
                    last_error = f"Límite del portal persistente: {last_error}"
                    break
                if not _dormir_vigilando_parada(_espera_limite_portal(completed.stdout, completed.stderr)):
                    last_error = f"Proceso detenido durante la espera por límite del portal: {last_error}"
                    break
                attempt -= 1
                continue

        except subprocess.TimeoutExpired as exc:
            last_error = f"Timeout generando cobertura para {cedula} con fecha {fecha_pdf}"
            last_stdout = ""
            last_stderr = str(exc)
            last_returncode = -1

        except RuntimeError as exc:  # fallo del servidor Node persistente (arranque, pipe roto, cierre inesperado)
            last_error = f"Fallo del generador persistente: {exc}"
            last_stdout = ""
            last_stderr = str(exc)
            last_returncode = -1

        if attempt < max_retries:
            time.sleep(delay_seconds * attempt)

    return {
        "ok": False,
        "error": last_error,
        "stdout": last_stdout,
        "stderr": last_stderr,
        "returncode": last_returncode,
        "attempts": max_retries,
        "cmd": " ".join(cmd),
    }


PREFIJO_PDF_SIN_VALIDAR = "SINVALIDAR_"

# Nombre (huella) y cédula del último PDF aceptado en este proceso. Si el PDF siguiente trae el mismo
# nombre con otra cédula, es el síntoma exacto del defecto del portal y se rechaza.
_ULTIMO_PDF_ACEPTADO: dict[str, str] = {"huella": "", "cedula": ""}


def _otras_referencias(
    referencias: dict[str, validacion_nombre.Referencia] | None, cedula: str, cedulas_del_tramite: list[str]
) -> list[validacion_nombre.Referencia]:
    """Nombres de referencia de las demás personas del mismo trámite (sin la consultada)."""
    propia = str(cedula or "").strip()
    vistas: dict[str, None] = {}
    for c in cedulas_del_tramite:
        c = str(c or "").strip()
        if c and c != propia:
            vistas.setdefault(c, None)
    return [referencias[c] for c in vistas if referencias and c in referencias]


def _referencias_nombre(
    username: str,
    password: str,
    cedulas: list[str],
    dig_tramite: str = "",
    registrar: Callable[[str, dict[str, Any]], None] | None = None,
) -> dict[str, validacion_nombre.Referencia]:
    """Nombres de referencia de Oracle para validar los PDFs. Si Oracle falla devuelve {} y lo registra:
    esas personas quedan "sin referencia" (se aceptan y se registran), igual que si no estuvieran en Oracle."""
    try:
        return validacion_nombre.obtener_referencias(username, password, cedulas, dig_tramite=dig_tramite)
    except Exception as exc:
        if registrar:
            registrar("PDF_NOMBRE_REFERENCIA_ERROR", {"error_type": exc.__class__.__name__, "personas": len(cedulas)})
        return {}


def _generar_pdf_validando_nombre(
    *,
    node_project_dir: Path,
    cedula: str,
    fecha_pdf: str,
    output_dir: Path,
    output_name: str,
    single_timeout_seconds: int,
    max_retries: int,
    delay_seconds: float,
    expected_pdf_path: Path,
    referencia: validacion_nombre.Referencia | None,
    cfg_nombre: validacion_nombre.ConfigNombres,
    registrar: Callable[[str, dict[str, Any]], None] | None = None,
    otras_referencias: list[validacion_nombre.Referencia] | None = None,
) -> dict[str, Any]:
    """Genera el PDF y solo lo deja en su ruta definitiva si el nombre impreso corresponde a la persona.

    El generador escribe en un archivo provisional (SINVALIDAR_<nombre>.pdf, que ningún otro paso reconoce
    como CC). Se lee el nombre impreso y se compara con el de referencia (src/validacion_nombre.py):
      - puntaje >= umbral: se mueve a la ruta definitiva.
      - puntaje <  umbral: se borra, se reinicia el navegador del portal y se reintenta; agotados los
        reintentos devuelve ok=False con categoria=NOMBRE_NO_COINCIDE y no queda ningún PDF.
      - se parece más a otra persona del trámite (`otras_referencias`), o trae el mismo nombre que el
        PDF anterior aceptado con otra cédula: se rechaza igual, aunque supere el umbral.
      - sin referencia o PDF sin nombre: se acepta y se registra.
    Los eventos no llevan nombres ni cédulas: solo intento, puntaje y conteos.
    """
    argumentos = dict(
        node_project_dir=node_project_dir,
        cedula=cedula,
        fecha_pdf=fecha_pdf,
        output_dir=output_dir,
        single_timeout_seconds=single_timeout_seconds,
        max_retries=max_retries,
        delay_seconds=delay_seconds,
    )
    if not cfg_nombre.activa:
        return _run_node_pdf_generator(output_name=output_name, expected_pdf_path=expected_pdf_path, **argumentos)

    def _registrar(evento: str, datos: dict[str, Any]) -> None:
        if registrar:
            try:
                registrar(evento, datos)
            except Exception:
                pass  # el registro nunca debe romper la generación

    nombre_provisional = f"{PREFIJO_PDF_SIN_VALIDAR}{output_name}"
    pdf_provisional = output_dir / f"{nombre_provisional}.pdf"
    json_provisional = pdf_provisional.with_suffix(".json")

    def _borrar_provisionales() -> None:
        for ruta in (pdf_provisional, json_provisional):
            try:
                ruta.unlink()
            except FileNotFoundError:
                pass
            except Exception:
                pass

    intentos_totales = 1 + max(0, int(cfg_nombre.reintentos))
    ultimo: dict[str, Any] = {}
    ultima_comparacion: validacion_nombre.Comparacion | None = None
    huella_anterior = ""
    for intento in range(1, intentos_totales + 1):
        _borrar_provisionales()
        ultimo = _run_node_pdf_generator(
            output_name=nombre_provisional, expected_pdf_path=pdf_provisional, **argumentos
        )
        if not (ultimo.get("ok") and pdf_provisional.exists() and pdf_provisional.stat().st_size > 0):
            _borrar_provisionales()
            return ultimo  # fallo de generación: sigue el flujo de errores de siempre

        # Antes que el nombre: con "Servicio no disponible" el PDF sale además sin nombre, y un PDF sin
        # nombre se aceptaría. Reintentar enseguida no sirve (el servicio sigue caído): el trámite queda
        # para el reintento normal.
        if _pdf_texto_indica_servicio_no_disponible(pdf_provisional):
            _borrar_provisionales()
            _registrar("PDF_SERVICIO_NO_DISPONIBLE", {"intento": intento, "intentos_maximos": intentos_totales})
            return {
                "ok": False,
                "categoria": CATEGORIA_SERVICIO_NO_DISPONIBLE,
                "error": "servicio no disponible: el portal no pudo consultar a alguna institución. No se guardó el PDF.",
                "stdout": "",
                "stderr": "",
                "returncode": ultimo.get("returncode", -1),
                "attempts": ultimo.get("attempts", intento),
                "cmd": ultimo.get("cmd", ""),
            }

        cedula_actual = str(cedula or "").strip()
        huella_previa = (
            _ULTIMO_PDF_ACEPTADO["huella"] if _ULTIMO_PDF_ACEPTADO["cedula"] != cedula_actual else ""
        )
        comparacion, huella = validacion_nombre.validar_pdf(
            pdf_provisional, referencia, cfg_nombre, otras=otras_referencias, huella_anterior=huella_previa
        )
        ultima_comparacion = comparacion
        datos_log = {"intento": intento, "intentos_maximos": intentos_totales, **comparacion.para_log()}
        if intento > 1:
            # True = el portal devolvió el mismo nombre tras reiniciar el navegador: no parece una mezcla
            # con la consulta anterior, sino que el portal y Oracle tienen nombres distintos para esa cédula.
            datos_log["mismo_nombre_que_intento_anterior"] = bool(huella) and huella == huella_anterior
        huella_anterior = huella

        if validacion_nombre.decidir(comparacion, cfg_nombre) == validacion_nombre.ACEPTAR:
            if comparacion.puntaje is None:
                _registrar("PDF_NOMBRE_SIN_VALIDAR", datos_log)
            elif comparacion.resultado == validacion_nombre.REVISAR:
                _registrar("PDF_NOMBRE_ZONA_REVISAR", datos_log)
            elif intento > 1:
                _registrar("PDF_NOMBRE_COINCIDE_TRAS_REINTENTO", datos_log)
            os.replace(pdf_provisional, expected_pdf_path)
            if json_provisional.exists():
                os.replace(json_provisional, expected_pdf_path.with_suffix(".json"))
            ultimo["validacion_nombre"] = datos_log
            if huella:
                _ULTIMO_PDF_ACEPTADO["huella"], _ULTIMO_PDF_ACEPTADO["cedula"] = huella, cedula_actual
            return ultimo

        _borrar_provisionales()
        _registrar("PDF_NOMBRE_NO_COINCIDE", {**datos_log, "umbral": cfg_nombre.umbral_aceptar})
        if intento < intentos_totales and _modo_pdf_persistente_activo():
            # Página, caché y navegador nuevos: la causa de los casos posteriores a la recarga por consulta no se conoce.
            _PDF_ORIGINAL_WORKER.reiniciar()

    puntaje = ultima_comparacion.puntaje if ultima_comparacion else None
    return {
        "ok": False,
        "categoria": CATEGORIA_NOMBRE_NO_COINCIDE,
        "error": (
            "El nombre impreso en el PDF no corresponde a la persona consultada "
            f"(puntaje {puntaje if puntaje is None else round(puntaje, 4)}, umbral {cfg_nombre.umbral_aceptar}, "
            f"{intentos_totales} intentos). No se guardó el PDF."
        ),
        "stdout": "",
        "stderr": "",
        "returncode": ultimo.get("returncode", -1),
        "attempts": intentos_totales,
        "cmd": ultimo.get("cmd", ""),
    }


def generar_hojas_cobertura_por_id(
    username: str,
    password: str,
    id_generacion: str,
    overwrite: bool = False,
    oracle_timeout_seconds: int = 180,
    fetch_size: int = 1000,
    single_timeout_seconds: int = 120,
    delay_seconds: float = 2.0,
    max_retries: int = 3,
    progress_callback: Callable[[int, int, dict[str, str]], None] | None = None,
    crear_zip: bool = True,
) -> dict[str, Any]:
    id_generacion = _validate_id_generacion(id_generacion)

    output_root = _get_output_root()
    node_project_dir = _get_node_project_dir()

    registros = obtener_registros_cobertura(
        username=username,
        password=password,
        id_generacion=id_generacion,
        timeout_seconds=oracle_timeout_seconds,
        fetch_size=fetch_size,
    )

    total_por_planilla: dict[str, int] = {}

    for registro in registros:
        planilla_key = _safe_name(registro["planilla"])
        total_por_planilla[planilla_key] = total_por_planilla.get(planilla_key, 0) + 1

    secuencia_por_planilla: dict[str, int] = {}
    cfg_nombre = validacion_nombre.cargar_config()
    referencias_nombre: dict[str, validacion_nombre.Referencia] | None = None
    logger_nombre = None

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    manifest_path = output_root / f"manifest_coberturas_{_safe_name(id_generacion)}_{timestamp}.csv"

    generated = 0
    skipped = 0
    failed = 0
    folders_created: set[str] = set()
    errors: list[dict[str, str]] = []
    zip_files: list[Path] = []

    with manifest_path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=[
                "planilla",
                "cedula",
                "fecha",
                "carpeta",
                "pdf",
                "estado",
                "error",
            ],
        )
        writer.writeheader()

        total_registros = len(registros)
        fast_mode = _modo_fast_activo()

        for index, registro in enumerate(registros, start=1):
            planilla = registro["planilla"]
            cedula = registro["cedula"]
            fecha_pdf = registro["fecha_pdf"]
            fecha_texto = registro["fecha_texto"]

            if progress_callback:
                progress_callback(
                    index,
                    total_registros,
                    {
                        "planilla": planilla,
                        "cedula": cedula,
                        "fecha": fecha_texto,
                        "estado": "PROCESANDO",
                    },
                )

            planilla_dir = output_root / _safe_name(planilla)
            planilla_key = _safe_name(planilla)
            total_en_planilla = total_por_planilla.get(planilla_key, 1)

            if total_en_planilla > 1:
                secuencia_por_planilla[planilla_key] = secuencia_por_planilla.get(planilla_key, 0) + 1
                output_name = f"CC_{secuencia_por_planilla[planilla_key]:02d}"
            else:
                output_name = "CC"

            pdf_path = planilla_dir / f"{output_name}.pdf"

            if pdf_path.exists() and not overwrite:
                skipped += 1
                zip_files.append(pdf_path)
                if planilla_dir.exists() and not any(planilla_dir.iterdir()):
                    try:
                        planilla_dir.rmdir()
                    except Exception:
                        pass
                writer.writerow(
                    {
                        "planilla": planilla,
                        "cedula": cedula,
                        "fecha": fecha_texto,
                        "carpeta": str(planilla_dir),
                        "pdf": str(pdf_path),
                        "estado": "OMITIDO_YA_EXISTE",
                        "error": "",
                    }
                )
                continue

            timeout_node, retries_node, delay_node = _parametros_node_rendimiento()

            def _registrar_nombre(evento: str, datos: dict[str, Any]) -> None:
                nonlocal logger_nombre
                if logger_nombre is None:
                    from src.observability import RunLogger, build_run_id

                    logger_nombre = RunLogger(build_run_id("cobertura_id"))
                logger_nombre.event(
                    evento, index=index, id_generacion=id_generacion, planilla=planilla, output_name=output_name, **datos
                )

            if cfg_nombre.activa and referencias_nombre is None:
                # Este flujo no conoce el trámite: la referencia sale solo de SIS.PACIENTES por cédula.
                referencias_nombre = _referencias_nombre(
                    username, password, [r["cedula"] for r in registros], registrar=_registrar_nombre
                )
            result = _generar_pdf_validando_nombre(
                node_project_dir=node_project_dir,
                cedula=cedula,
                fecha_pdf=fecha_pdf,
                output_dir=planilla_dir,
                output_name=output_name,
                single_timeout_seconds=timeout_node if fast_mode else single_timeout_seconds,
                max_retries=retries_node if fast_mode else max_retries,
                delay_seconds=delay_node if fast_mode else delay_seconds,
                expected_pdf_path=pdf_path,
                referencia=(referencias_nombre or {}).get(str(cedula).strip()),
                cfg_nombre=cfg_nombre,
                registrar=_registrar_nombre,
                otras_referencias=_otras_referencias(
                    referencias_nombre, cedula, [r["cedula"] for r in registros if r["planilla"] == planilla]
                ),
            )

            if result["ok"] and pdf_path.exists():
                if _pdf_resultado_indica_servicio_no_disponible(pdf_path):
                    failed += 1
                    error_message = "servicio no disponible"
                    errors.append(
                        {
                            "planilla": planilla,
                            "cedula": cedula,
                            "fecha": fecha_texto,
                            "error": error_message,
                        }
                    )
                    writer.writerow(
                        {
                            "planilla": planilla,
                            "cedula": cedula,
                            "fecha": fecha_texto,
                            "carpeta": str(planilla_dir),
                            "pdf": str(pdf_path),
                            "estado": "ERROR",
                            "error": error_message,
                        }
                    )

                    if planilla_dir.exists() and not any(planilla_dir.iterdir()):
                        try:
                            planilla_dir.rmdir()
                        except Exception:
                            pass

                    time.sleep(delay_seconds)
                    continue

                generated += 1
                zip_files.append(pdf_path)
                writer.writerow(
                    {
                        "planilla": planilla,
                        "cedula": cedula,
                        "fecha": fecha_texto,
                        "carpeta": str(planilla_dir),
                        "pdf": str(pdf_path),
                        "estado": "GENERADO",
                        "error": "",
                    }
                )
            else:
                failed += 1
                error_message = str(result.get("error") or "No se generó el PDF.")
                errors.append(
                    {
                        "planilla": planilla,
                        "cedula": cedula,
                        "fecha": fecha_texto,
                        "error": error_message,
                    }
                )
                writer.writerow(
                    {
                        "planilla": planilla,
                        "cedula": cedula,
                        "fecha": fecha_texto,
                        "carpeta": str(planilla_dir),
                        "pdf": str(pdf_path),
                        "estado": "ERROR",
                        "error": error_message,
                    }
                )

                if planilla_dir.exists() and not any(planilla_dir.iterdir()):
                    try:
                        planilla_dir.rmdir()
                    except Exception:
                        pass

            if not (fast_mode and result.get("ok") and pdf_path.exists()):
                time.sleep(delay_seconds)

    zip_path = None

    if crear_zip and zip_files:
        zip_name = f"coberturas_{_safe_name(id_generacion)}_{timestamp}.zip"
        zip_path_obj = output_root / zip_name

        _crear_zip_coberturas(
            zip_path=zip_path_obj,
            files=zip_files,
            base_root=output_root,
        )

        zip_path = str(zip_path_obj)

    return {
        "ok": True,
        "id_generacion": id_generacion,
        "total": len(registros),
        "generated": generated,
        "skipped": skipped,
        "failed": failed,
        "output_root": str(output_root),
        "manifest_path": str(manifest_path),
        "run_log_path": logger.paths()["run_log_path"],
        "error_log_path": logger.paths()["error_log_path"],
        "zip_path": zip_path,
        "folders": sorted(folders_created),
        "errors": errors,
    }


def _leer_planillado_actual(
    username: str,
    password: str,
    dig_tramite: str,
    timeout_seconds: int = 30,
) -> list[str]:
    """
    Relee DIG_PLANILLADO del trámite justo antes de generar sus PDFs.

    Motivo: el procedimiento Oracle PCK_DIGITALIZACION.p_sin_planillar pone
    DIG_PLANILLADO='S' en toda la tabla, hace COMMIT y luego regresa a 'N'
    fila por fila. Durante esa ventana el lote puede traer trámites que en
    realidad no están planillados.

    Devuelve los valores (TRIM) de todas las filas del trámite.
    Lanza excepción si la consulta falla; el llamador decide qué hacer.
    """
    conn = None
    prepared_statement = None
    result_set = None
    valores: list[str] = []
    try:
        conn = oracle_connect(username, password)
        prepared_statement = conn.jconn.prepareStatement(
            """
            SELECT TRIM(NVL(DIG_PLANILLADO, ''))
            FROM DIGITALIZACION.DIGITALIZACION
            WHERE TO_CHAR(DIG_TRAMITE) = ?
            """
        )
        prepared_statement.setString(1, str(dig_tramite or "").strip())
        prepared_statement.setQueryTimeout(int(timeout_seconds))
        result_set = prepared_statement.executeQuery()
        while result_set.next():
            valores.append(str(result_set.getString(1) or "").strip())
        return valores
    finally:
        for recurso in (result_set, prepared_statement, conn):
            if recurso is not None:
                try:
                    recurso.close()
                except Exception:
                    pass


def _obtener_registros_automaticos(
    username: str,
    password: str,
    fe_pla_aniomes_desde: str = "",
    dig_tramite: str = "",
    excluir_dig_id_tramite: set[str] | None = None,
    excluir_dig_tramite: set[str] | None = None,
    batch_size: int = 20,
    timeout_seconds: int = 300,
    fetch_size: int = 500,
) -> list[dict[str, str]]:
    """
    Obtiene solo un lote de registros pendientes.

    Importante:
    - No trae toda la tabla DIGITALIZACION.
    - Permite reconsultar Oracle varias veces durante el proceso.
    - Permite que entren registros nuevos mientras el proceso sigue vivo.
    - Excluye en esta corrida los DIG_ID_TRAMITE que ya fallaron para evitar ciclo infinito.
    """

    conn = None
    prepared_statement = None
    result_set = None

    dig_tramite = _validar_dig_tramite_opcional(dig_tramite)
    dias_busqueda_auto = _dias_busqueda_auto()

    # INICIO NUEVO: exclusión segura de cuarentena
    excluir_dig_id_tramite = excluir_dig_id_tramite or set()
    excluir_dig_tramite = excluir_dig_tramite or set()

    excluir_lista_raw = [
        str(x).strip()
        for x in excluir_dig_id_tramite
        if str(x).strip()
    ]

    excluir_lista: list[str] = []
    vistos: set[str] = set()

    for item in excluir_lista_raw:
        if item not in vistos:
            excluir_lista.append(item)
            vistos.add(item)

    # Claves reales de DIG_ID_TRAMITE
    excluir_ids = [
        x for x in excluir_lista
        if not x.startswith("GEN_")
    ][:450]

    # Claves alternativas cuando DIG_ID_TRAMITE no existe
    excluir_gen = [
        x for x in excluir_lista
        if x.startswith("GEN_")
    ][:450]
    # FIN NUEVO

    excluir_tramites = [
        str(x).strip()
        for x in excluir_dig_tramite
        if str(x).strip()
    ]
    excluir_tramites = list(dict.fromkeys(excluir_tramites))[:450]

    sql = """
        SELECT *
        FROM (
            SELECT
                DIG_TRAMITE,
                TO_CHAR(DIG_FECHA_HASTA, 'YYYY-MM-DD') AS FECHA_HASTA,
                TO_CHAR(DIG_FECHA_ALTA, 'YYYY-MM-DD') AS FECHA_ALTA,
                TO_CHAR(DIG_FECHA_PLANILLA, 'YYYY-MM-DD') AS FECHA_PLANILLA,
                DIG_CEDULA,
                DIG_MENOR_EDAD,
                DIG_DEPENDIENTE_01,
                DIG_DEPENDIENTE_02,
                DIG_PLANILLADO,
                DIG_COBERTURA,
                DIG_ID_GENERACION,
                DIG_ID_TIPO,
                DIG_NUMERO_SOLICITUD,
                DIG_BLOQUEO_SGH,
                DIG_ID_TRAMITE,
                DIG_USUARIO,
                FE_PLA_ANIOMES
            FROM DIGITALIZACION.DIGITALIZACION
            WHERE NVL(TRIM(DIG_COBERTURA), 'N') = 'N'
              AND TRIM(DIG_PLANILLADO) = 'S'
    """

    params: list[str | int] = []

    if dias_busqueda_auto > 0:
        sql += """
              AND TRIM(TO_CHAR(FE_PLA_ANIOMES)) IN (
                    TO_CHAR(SYSDATE, 'YYYYMM'),
                    TO_CHAR(ADD_MONTHS(SYSDATE, -1), 'YYYYMM')
              )
        """
    else:
        sql += """
              AND TRIM(TO_CHAR(FE_PLA_ANIOMES)) >= ?
        """
        params.append(fe_pla_aniomes_desde)

    if dig_tramite:
        sql += """
          AND TO_CHAR(DIG_TRAMITE) = ?
    """
        params.append(dig_tramite)

    if not dig_tramite and excluir_tramites:
        placeholders_tramite = ",".join(["?"] * len(excluir_tramites))
        sql += f"""
          AND TRIM(TO_CHAR(DIG_TRAMITE)) NOT IN ({placeholders_tramite})
        """
        params.extend(excluir_tramites)

    # INICIO NUEVO: no excluir accidentalmente registros con DIG_ID_TRAMITE NULL
    if excluir_ids:
        placeholders_ids = ",".join(["?"] * len(excluir_ids))

        sql += f"""
              AND (
                    DIG_ID_TRAMITE IS NULL
                    OR TRIM(TO_CHAR(DIG_ID_TRAMITE)) NOT IN ({placeholders_ids})
                  )
        """

        params.extend(excluir_ids)

    if excluir_gen:
        placeholders_gen = ",".join(["?"] * len(excluir_gen))

        sql += f"""
              AND (
                    DIG_ID_TRAMITE IS NOT NULL
                    OR (
                        'GEN_' || NVL(TRIM(TO_CHAR(DIG_ID_GENERACION)), '') NOT IN ({placeholders_gen})
                    )
                  )
        """

        params.extend(excluir_gen)
    # FIN NUEVO

    sql += """
            ORDER BY
                """ + (
                    "TRIM(TO_CHAR(FE_PLA_ANIOMES)) DESC,"
                    if dias_busqueda_auto > 0
                    else "TRIM(TO_CHAR(FE_PLA_ANIOMES)) DESC,"
                ) + """
                TO_DATE(NVL(TO_CHAR(DIG_FECHA_HASTA, 'YYYY-MM-DD'), '1900-01-01'), 'YYYY-MM-DD') DESC,
                TO_CHAR(DIG_TRAMITE) DESC,
                TO_CHAR(DIG_ID_TRAMITE) DESC
        )
        WHERE ROWNUM <= ?
    """

    params.append(int(batch_size))

    registros: list[dict[str, str]] = []

    try:
        conn = oracle_connect(username, password)
        java_conn = conn.jconn

        prepared_statement = java_conn.prepareStatement(sql)

        for index, value in enumerate(params, start=1):
            if isinstance(value, int):
                prepared_statement.setInt(index, value)
            else:
                prepared_statement.setString(index, str(value))

        prepared_statement.setQueryTimeout(int(timeout_seconds))
        prepared_statement.setFetchSize(int(fetch_size))

        result_set = prepared_statement.executeQuery()

        while result_set.next():
            registros.append(
                {
                    "dig_tramite": str(result_set.getString(1) or "").strip(),
                    "dig_fecha_hasta": str(result_set.getString(2) or "").strip(),
                    "dig_fecha_alta": str(result_set.getString(3) or "").strip(),
                    "dig_fecha_planilla": str(result_set.getString(4) or "").strip(),
                    "dig_cedula": str(result_set.getString(5) or "").strip(),
                    "dig_menor_edad": str(result_set.getString(6) or "").strip(),
                    "dig_dependiente_01": str(result_set.getString(7) or "").strip(),
                    "dig_dependiente_02": str(result_set.getString(8) or "").strip(),
                    "dig_planillado": str(result_set.getString(9) or "").strip(),
                    "dig_cobertura": str(result_set.getString(10) or "").strip(),
                    "dig_id_generacion": str(result_set.getString(11) or "").strip(),
                    "dig_id_tipo": str(result_set.getString(12) or "").strip(),
                    "dig_numero_solicitud": str(result_set.getString(13) or "").strip(),
                    "dig_bloqueo_sgh": str(result_set.getString(14) or "").strip(),
                    "dig_id_tramite": str(result_set.getString(15) or "").strip(),
                    "dig_usuario": str(result_set.getString(16) or "").strip(),
                    "fe_pla_aniomes": str(result_set.getString(17) or "").strip(),
                }
            )

        return registros

    finally:
        if result_set:
            try:
                result_set.close()
            except Exception:
                pass

        if prepared_statement:
            try:
                prepared_statement.close()
            except Exception:
                pass

        if conn:
            try:
                conn.close()
            except Exception:
                pass


def _expandir_cedulas_para_cobertura(registro: dict[str, str]) -> list[dict[str, str]]:
    """
    Dado un registro de DIGITALIZACION, devuelve una lista con las cédulas
    que necesitan cobertura: titular + dependientes si DIG_MENOR_EDAD='S'.
    Si DIG_FECHA_PLANILLA es menor que DIG_FECHA_ALTA, duplica la salida con esa fecha.
    """
    cedulas_base: list[dict[str, str]] = []

    titular = registro.get("dig_cedula", "").strip()
    if titular:
        cedulas_base.append({"cedula": titular, "tipo": "TITULAR"})

    if registro.get("dig_menor_edad", "").strip() == "S":
        d1 = registro.get("dig_dependiente_01", "").strip()
        d2 = registro.get("dig_dependiente_02", "").strip()

        if d1:
            cedulas_base.append({"cedula": d1, "tipo": "DEPENDIENTE_01"})

        if d2 and d2 != d1:
            cedulas_base.append({"cedula": d2, "tipo": "DEPENDIENTE_02"})

    fecha_hasta = str(registro.get("dig_fecha_hasta", "") or "").strip()
    fecha_alta = str(registro.get("dig_fecha_alta", "") or "").strip()
    fecha_planilla = str(registro.get("dig_fecha_planilla", "") or "").strip()

    if not fecha_hasta:
        return []

    variantes_fecha = [("HASTA", fecha_hasta)]
    fecha_planilla_dt = _parse_fecha_yyyy_mm_dd(fecha_planilla)
    fecha_alta_dt = _parse_fecha_yyyy_mm_dd(fecha_alta)
    if fecha_planilla_dt and fecha_alta_dt and fecha_planilla_dt < fecha_alta_dt:
        variantes_fecha = [("PLANILLA", fecha_planilla), ("ALTA", fecha_alta)]

    cedulas: list[dict[str, str]] = []
    for fecha_tipo, fecha_pdf in variantes_fecha:
        for item in cedulas_base:
            cedulas.append(
                {
                    "cedula": item["cedula"],
                    "tipo": item["tipo"],
                    "fecha_pdf": fecha_pdf,
                    "fecha_tipo": fecha_tipo,
                }
            )

    return cedulas


def _contar_pendientes_automaticos(
    username: str,
    password: str,
    fe_pla_aniomes_desde: str,
    dig_tramite: str = "",
    timeout_seconds: int = 60,
) -> int:
    """
    Cuenta pendientes directamente desde la app.
    Sirve para comprobar que la aplicación ve los mismos pendientes que Oracle.
    """
    conn = None
    prepared_statement = None
    result_set = None
    dias_busqueda_auto = _dias_busqueda_auto()

    sql = """
        SELECT COUNT(*)
        FROM DIGITALIZACION.DIGITALIZACION
        WHERE NVL(TRIM(DIG_COBERTURA), 'N') = 'N'
          AND TRIM(DIG_PLANILLADO) = 'S'
    """

    params: list[str | int] = []

    if dias_busqueda_auto > 0:
        sql += """
          AND TRIM(TO_CHAR(FE_PLA_ANIOMES)) IN (
                TO_CHAR(SYSDATE, 'YYYYMM'),
                TO_CHAR(ADD_MONTHS(SYSDATE, -1), 'YYYYMM')
          )
        """
    else:
        sql += """
          AND TRIM(TO_CHAR(FE_PLA_ANIOMES)) >= ?
        """
        params.append(fe_pla_aniomes_desde)

    if dig_tramite:
        sql += """
          AND TO_CHAR(DIG_TRAMITE) = ?
        """
        params.append(dig_tramite)

    try:
        conn = oracle_connect(username, password)
        java_conn = conn.jconn

        prepared_statement = java_conn.prepareStatement(sql)

        for index, value in enumerate(params, start=1):
            prepared_statement.setString(index, str(value))

        prepared_statement.setQueryTimeout(int(timeout_seconds))

        result_set = prepared_statement.executeQuery()

        if result_set.next():
            return int(result_set.getInt(1))

        return 0

    finally:
        if result_set:
            try:
                result_set.close()
            except Exception:
                pass

        if prepared_statement:
            try:
                prepared_statement.close()
            except Exception:
                pass

        if conn:
            try:
                conn.close()
            except Exception:
                pass


def generar_coberturas_automaticas_desde_mes(
    username: str,
    password: str,
    fe_pla_aniomes_desde: str = "",
    dig_tramite: str = "",
    output_dir: str | Path | None = None,
    progress_callback: Callable[[int, int, dict[str, str]], None] | None = None,
    batch_size: int = 20,
    rondas_vacias_maximas: int = 0,
    espera_ronda_vacia_segundos: float = 0.0,
) -> dict[str, Any]:
    """
    Flujo automático:
    1. Consulta registros del mes actual y del mes anterior, COBERTURA='N', PLANILLADO='S'
    2. Por cada fila: genera PDF de cobertura para titular y dependientes
    3. Solo si el PDF existe fÃ­sicamente, actualiza DIG_COBERTURA='S'
    4. Genera manifiesto CSV de auditorÃ­a

    No modifica DIG_PLANILLADO.
    """

    if not fe_pla_aniomes_desde:
        fe_pla_aniomes_desde = os.getenv("AUTO_FE_PLA_ANIOMES_DESDE", "202604")

    fe_pla_aniomes_desde = _validar_fe_pla_aniomes_desde_backend(
        fe_pla_aniomes_desde
    )

    dig_tramite = _validar_dig_tramite_opcional(dig_tramite)

    if output_dir is not None:
        output_root = Path(output_dir).expanduser().resolve()
        output_root.mkdir(parents=True, exist_ok=True)
    else:
        output_root = _get_output_root()
    node_project_dir = _get_node_project_dir()

    from src.oracle_jdbc import actualizar_cobertura_por_tramite
    from src.observability import (
        RunLogger,
        build_run_id,
        mask_cedula,
        append_cyclic_jsonl,
        CYCLIC_SUMMARY_LOG,
    )
    from src.auto_resume_state import marcar_ultimo_procesado

    run_id = build_run_id("cobertura_auto")
    logger = RunLogger(run_id)

    pendientes_previo = _contar_pendientes_automaticos(
        username=username,
        password=password,
        fe_pla_aniomes_desde=fe_pla_aniomes_desde,
        dig_tramite=dig_tramite,
    )

    logger.event(
        "DB_PRECOUNT_FINISHED",
        fe_pla_aniomes_desde=fe_pla_aniomes_desde,
        pendientes=pendientes_previo,
    )

    if progress_callback:
        progress_callback(
            0,
            max(pendientes_previo, 1),
            {
                "fe_pla_aniomes": fe_pla_aniomes_desde,
                "dig_tramite": "",
                "dig_cedula": "",
                "dig_fecha_hasta": "",
                "estado": f"Pendientes detectados por la aplicación: {pendientes_previo}",
            },
        )

    logger.event(
        "RUN_START",
        fe_pla_aniomes_desde=fe_pla_aniomes_desde,
        output_root=str(output_root),
        node_project_dir=str(node_project_dir),
    )

    logger.event(
        "DB_DYNAMIC_QUERY_MODE_START",
        fe_pla_aniomes_desde=fe_pla_aniomes_desde,
        dig_tramite=dig_tramite,
        batch_size=batch_size,
        rondas_vacias_maximas=rondas_vacias_maximas,
        espera_ronda_vacia_segundos=espera_ronda_vacia_segundos,
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filtro_nombre = f"tramite_{dig_tramite}" if dig_tramite else f"mes_{fe_pla_aniomes_desde}"
    manifest_path = output_root / f"manifest_cobertura_automatica_{filtro_nombre}_{timestamp}.csv"

    generados = 0
    actualizados = 0
    errores = 0
    errors_list: list[dict[str, str]] = []
    errores_consecutivos = 0
    racha_portal = 0
    procesados_global = 0
    lote_numero = 0
    rondas_vacias = 0
    dig_id_tramite_fallidos_en_corrida: set[str] = set()

    with manifest_path.open("w", encoding="utf-8", newline="") as csv_file:
        writer = csv.DictWriter(
            csv_file,
        fieldnames=[
            "RUN_ID",
            "FE_PLA_ANIOMES",
            "DIG_TRAMITE",
            "DIG_ID_TRAMITE",
            "DIG_ID_GENERACION",
            "DIG_CEDULA",
            "DIG_FECHA_HASTA",
            "DIG_FECHA_ALTA",
            "PDF_PATH",
            "PDF_SIZE_BYTES",
            "ESTADO",
            "PASO",
            "ORACLE_AFFECTED",
                "SEGUNDOS_PDF",
                "ESPERA_SEGUNDOS",
                "ERRORES_CONSECUTIVOS",
                "ERROR",
                "CEDULA_FALLIDA",
                "PDF_ESPERADO",
                "ERROR_CATEGORIA",
                "CAUSA_PROBABLE",
                "SUGERENCIA_REVISION",
                "NODE_ATTEMPTS",
                "NODE_RETURNCODE",
                "NODE_STDERR",
                "NODE_STDOUT",
                "FECHA_PROCESO",
            ],
        )
        writer.writeheader()

        while True:
            if _get_stop_flag().exists():
                logger.event(
                    "STOP_REQUEST_DETECTED_BEFORE_QUERY",
                    procesados_global=procesados_global,
                )
                break

            lote_numero += 1

            logger.event(
                "DB_BATCH_QUERY_START",
                lote_numero=lote_numero,
                procesados_global=procesados_global,
                fe_pla_aniomes_desde=fe_pla_aniomes_desde,
                dig_tramite=dig_tramite,
                excluidos_por_error=len(dig_id_tramite_fallidos_en_corrida),
            )

            try:
                registros = _obtener_registros_automaticos(
                    username=username,
                    password=password,
                    fe_pla_aniomes_desde=fe_pla_aniomes_desde,
                    dig_tramite=dig_tramite,
                    excluir_dig_id_tramite=dig_id_tramite_fallidos_en_corrida,
                    batch_size=batch_size,
                )
            except Exception as exc:
                logger.error(
                    "DB_BATCH_QUERY_ERROR",
                    exc,
                    lote_numero=lote_numero,
                    procesados_global=procesados_global,
                    fe_pla_aniomes_desde=fe_pla_aniomes_desde,
                    dig_tramite=dig_tramite,
                )
                raise

            total = len(registros)

            if total == 0 and procesados_global == 0:
                return {
                    "ok": False,
                    "sin_pendientes": True,
                    "run_id": run_id,
                    "fe_pla_aniomes_desde": fe_pla_aniomes_desde,
                    "dig_tramite": dig_tramite,
                    "total": 0,
                    "generados": 0,
                    "actualizados": 0,
                    "errores": 0,
                    "output_root": str(output_root),
                    "manifest_path": str(manifest_path),
                    "errors": [],
                    "mensaje": "No se encontraron registros pendientes desde la aplicación.",
                }

            logger.event(
                "DB_BATCH_QUERY_FINISHED",
                lote_numero=lote_numero,
                total_lote=total,
                procesados_global=procesados_global,
            )

            if total == 0:
                rondas_vacias += 1

                logger.event(
                    "DB_EMPTY_ROUND",
                    ronda_vacia=rondas_vacias,
                    rondas_vacias_maximas=rondas_vacias_maximas,
                    espera_segundos=espera_ronda_vacia_segundos,
                    procesados_global=procesados_global,
                )

                if progress_callback:
                    progress_callback(
                        procesados_global,
                        max(procesados_global, 1),
                        {
                            "fe_pla_aniomes": "",
                            "dig_tramite": "",
                            "dig_cedula": "",
                            "dig_fecha_hasta": "",
                            "estado": (
                                f"Sin pendientes. Ronda vacía {rondas_vacias}/"
                                f"{rondas_vacias_maximas}. "
                                f"Esperando nuevos registros..."
                            ),
                            "procesados_global": str(procesados_global),
                            "lote_numero": str(lote_numero),
                        },
                    )

                break

            rondas_vacias = 0

            for index, reg in enumerate(registros, start=1):
                procesados_global += 1

                # Usar clave compuesta si DIG_ID_TRAMITE está vacío
                dig_id_tramite = reg.get("dig_id_tramite", "").strip()
                dig_id_generacion = reg.get("dig_id_generacion", "").strip()
                clave_exclusion = dig_id_tramite if dig_id_tramite else f"GEN_{dig_id_generacion}"
                fe_pla = reg.get("fe_pla_aniomes", "")
                tramite = reg.get("dig_tramite", "")
                id_generacion = reg.get("dig_id_generacion", "")
                cedula = reg.get("dig_cedula", "")
                fecha_hasta = reg.get("dig_fecha_hasta", "")
                fecha_alta = reg.get("dig_fecha_alta", "")

                ultimo_segundos_pdf = 0.0
                espera = 0.0
                motivo_espera = "Sin espera calculada"

                logger.event(
                    "ROW_START",
                        index=index,
                        total=total,
                        fe_pla_aniomes=fe_pla,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        dig_id_generacion=id_generacion,
                        dig_cedula=mask_cedula(cedula),
                        dig_fecha_hasta=fecha_hasta,
                        dig_fecha_alta=fecha_alta,
                    )

                if progress_callback:
                    progress_callback(
                        index,
                        total,
                        {
                            "fe_pla_aniomes": fe_pla,
                            "dig_tramite": tramite,
                            "dig_id_tramite": dig_id_tramite,
                            "dig_cedula": cedula,
                            "dig_fecha_hasta": fecha_hasta,
                            "dig_fecha_alta": fecha_alta,
                            "estado": "INICIANDO",
                        },
                    )

                # Doble verificación de DIG_PLANILLADO antes de tocar carpetas o
                # generar PDFs (ver _leer_planillado_actual). Si el trámite ya no
                # está planillado, se omite SIN contarlo como fallo, para que no
                # termine marcado como X, y se excluye del resto de esta corrida.
                try:
                    planillado_actual = _leer_planillado_actual(username, password, tramite)
                except Exception as exc:
                    planillado_actual = None
                    logger.error(
                        "PLANILLADO_RECHECK_ERROR",
                        exc,
                        index=index,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        detalle="No se pudo releer DIG_PLANILLADO; se continúa con el dato del lote.",
                    )

                if planillado_actual is not None and "S" not in planillado_actual:
                    dig_id_tramite_fallidos_en_corrida.add(clave_exclusion)
                    detalle_omision = (
                        f"Omitido: DIG_PLANILLADO actual={','.join(planillado_actual) or 'SIN_FILAS'} "
                        f"(el lote lo trajo como 'S'). No se generan PDFs ni se cuenta como fallo."
                    )
                    logger.event(
                        "ROW_SKIPPED_NOT_PLANILLADO",
                        index=index,
                        fe_pla_aniomes=fe_pla,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        planillado_actual=planillado_actual,
                        detalle=detalle_omision,
                    )
                    _registrar_resumen_ciclico(
                        run_id=run_id,
                        tramite=tramite,
                        cedula=cedula,
                        estado="OMITIDO_NO_PLANILLADO",
                        fecha_hasta=fecha_hasta,
                        fecha_alta=fecha_alta,
                        pdfs_generados=[],
                        detalle=detalle_omision,
                    )
                    continue

                planilla_dir = output_root / _safe_name(tramite)
                carpeta_archivada = _archivar_carpeta_tramite_si_corresponde(planilla_dir)
                if carpeta_archivada is not None:
                    logger.event(
                        "TRAMITE_FOLDER_ARCHIVED",
                        index=index,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        archived_path=str(carpeta_archivada),
                        active_path=str(planilla_dir),
                    )
                planilla_dir.mkdir(parents=True, exist_ok=True)

                cedulas_a_generar = _expandir_cedulas_para_cobertura(reg)
                total_pdfs_tramite = len(cedulas_a_generar)
                pdfs_generados: list[Path] = []
                pdf_titular_generado = False
                error_en_pdf = ""
                error_en_pdf_detalle: dict[str, str] = {}
                expected_output_names = [
                    _nombre_cc_por_secuencia(indice=secuencia, total=total_pdfs_tramite)
                    for secuencia in range(1, total_pdfs_tramite + 1)
                ]
                expected_pdf_names = [f"{name}.pdf" for name in expected_output_names]
                payload_cc_actual = _payload_firma_cc(reg, cedulas_a_generar, expected_pdf_names)
                firma_cc_actual = _firma_cc(payload_cc_actual)
                respaldos_cc_locales: list[tuple[Path, Path]] = []
                carpeta_tramite_resguardada = False
                cfg_nombre = validacion_nombre.cargar_config()
                # Se consultan una sola vez por trámite, y solo si hay algún PDF que generar.
                referencias_nombre: dict[str, validacion_nombre.Referencia] | None = None

                if not _cc_locales_corresponden_a_oracle(
                    planilla_dir=planilla_dir,
                    expected_pdf_names=expected_pdf_names,
                    firma_actual=firma_cc_actual,
                ):
                    respaldos_cc_locales = _resguardar_cc_locales(
                        planilla_dir=planilla_dir,
                        run_id=run_id,
                        tramite=tramite,
                    )

                for secuencia_pdf, item_cedula in enumerate(cedulas_a_generar, start=1):
                    c = item_cedula["cedula"]
                    tipo_persona = item_cedula.get("tipo", "")
                    fecha_pdf = item_cedula.get("fecha_pdf", fecha_hasta)
                    fecha_tipo = item_cedula.get("fecha_tipo", "HASTA")

                    output_name = _nombre_cc_por_secuencia(
                        indice=secuencia_pdf,
                        total=total_pdfs_tramite,
                    )

                    pdf_path = planilla_dir / f"{output_name}.pdf"

                    logger.event(
                        "PDF_GENERATION_START",
                        index=index,
                        fe_pla_aniomes=fe_pla,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        cedula=mask_cedula(c),
                        tipo_persona=tipo_persona,
                        fecha_pdf=fecha_pdf,
                        fecha_tipo=fecha_tipo,
                        output_name=output_name,
                        pdf_path=str(pdf_path),
                    )

                    if total_pdfs_tramite == 3 and str(reg.get("dig_menor_edad", "")).strip() == "S" and secuencia_pdf > 1:
                        pausa_menor = _pausa_menor_edad_entre_peticiones()
                        if pausa_menor > 0:
                            logger.event(
                                "PDF_GENERATION_THROTTLE_WAIT",
                                index=index,
                                dig_tramite=tramite,
                                dig_id_tramite=dig_id_tramite,
                                segundos=pausa_menor,
                                motivo="Trámite menor de edad con 3 PDFs. Pausa entre peticiones para evitar rechazos del portal.",
                                secuencia_pdf=secuencia_pdf,
                            )
                            if progress_callback:
                                progress_callback(
                                    index,
                                    total,
                                    {
                                        "fe_pla_aniomes": fe_pla,
                                        "dig_tramite": tramite,
                                        "dig_id_tramite": dig_id_tramite,
                                        "dig_cedula": c,
                                        "dig_fecha_hasta": fecha_hasta,
                                        "dig_fecha_alta": fecha_alta,
                                        "estado": f"Pausa de {pausa_menor:.0f}s entre peticiones por menor de edad.",
                                    },
                                )
                            time.sleep(pausa_menor)

                    if pdf_path.exists() and pdf_path.stat().st_size > 0:
                        pdfs_generados.append(pdf_path)
                        pdf_size = pdf_path.stat().st_size
                        logger.event(
                            "PDF_ALREADY_EXISTS",
                            index=index,
                            dig_tramite=tramite,
                            pdf_path=str(pdf_path),
                            pdf_size_bytes=pdf_size,
                            fecha_pdf=fecha_pdf,
                            fecha_tipo=fecha_tipo,
                        )
                        continue

                    if not _es_cedula_valida_para_pdf(c):
                        error_en_pdf_detalle = {
                            "categoria": "CEDULA_INVALIDA",
                            "causa": "La cédula debe tener 10 dígitos.",
                            "sugerencia": (
                                "La fila viene mal formada desde Oracle. "
                                "Se marca en cuarentena y el proceso continúa con el resto."
                            ),
                            "attempts": "0",
                            "returncode": "",
                            "stderr": "",
                            "stdout": "",
                            "cedula": c,
                            "pdf_esperado": output_name,
                            "error_tecnico": "La cédula debe tener 10 dígitos.",
                        }
                        if pdf_titular_generado and tipo_persona != "TITULAR" and _dependiente_no_bloquea(tramite, error_en_pdf_detalle):
                            logger.event(
                                "PDF_GENERATION_NON_BLOCKING_ERROR",
                                index=index,
                                dig_tramite=tramite,
                                dig_id_tramite=dig_id_tramite,
                                cedula=mask_cedula(c),
                                tipo_persona=tipo_persona,
                                pdf_path=str(pdf_path),
                                segundos_pdf=0.0,
                                error_categoria=error_en_pdf_detalle["categoria"],
                                causa_probable=error_en_pdf_detalle["causa"],
                                sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                                node_attempts=error_en_pdf_detalle["attempts"],
                                node_returncode=error_en_pdf_detalle["returncode"],
                                node_stderr=error_en_pdf_detalle["stderr"],
                                node_stdout=error_en_pdf_detalle["stdout"],
                            )
                            continue

                        error_en_pdf = error_en_pdf_detalle["error_tecnico"]

                        logger.error(
                            "PDF_GENERATION_ERROR",
                            error_en_pdf,
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                            cedula=mask_cedula(c),
                            tipo_persona=tipo_persona,
                            pdf_path=str(pdf_path),
                            segundos_pdf=0.0,
                            error_categoria=error_en_pdf_detalle["categoria"],
                            causa_probable=error_en_pdf_detalle["causa"],
                            sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                            node_attempts=error_en_pdf_detalle["attempts"],
                            node_returncode=error_en_pdf_detalle["returncode"],
                            node_stderr=error_en_pdf_detalle["stderr"],
                            node_stdout=error_en_pdf_detalle["stdout"],
                        )
                    if respaldos_cc_locales:
                        _restaurar_cc_locales(
                            respaldos_cc_locales,
                            planilla_dir=planilla_dir,
                            expected_pdf_names=expected_pdf_names,
                        )
                        break

                    inicio_pdf = time.monotonic()

                    timeout_node, retries_node, delay_node = _parametros_node_rendimiento()

                    def _registrar_nombre(evento: str, datos: dict[str, Any]) -> None:
                        logger.event(
                            evento,
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                            tipo_persona=tipo_persona,
                            secuencia_pdf=secuencia_pdf,
                            output_name=output_name,
                            **datos,
                        )

                    if cfg_nombre.activa and referencias_nombre is None:
                        referencias_nombre = _referencias_nombre(
                            username,
                            password,
                            [item["cedula"] for item in cedulas_a_generar],
                            dig_tramite=tramite,
                            registrar=_registrar_nombre,
                        )
                    result_node = _generar_pdf_validando_nombre(
                        node_project_dir=node_project_dir,
                        cedula=c,
                        fecha_pdf=fecha_pdf,
                        output_dir=planilla_dir,
                        output_name=output_name,
                        single_timeout_seconds=timeout_node,
                        max_retries=retries_node,
                        delay_seconds=delay_node,
                        expected_pdf_path=pdf_path,
                        referencia=(referencias_nombre or {}).get(c),
                        cfg_nombre=cfg_nombre,
                        registrar=_registrar_nombre,
                        otras_referencias=_otras_referencias(
                            referencias_nombre, c, [item["cedula"] for item in cedulas_a_generar]
                        ),
                    )

                    ultimo_segundos_pdf = time.monotonic() - inicio_pdf
                    pdf_size = pdf_path.stat().st_size if pdf_path.exists() else 0

                    if result_node["ok"] and pdf_path.exists() and pdf_size > 0:
                        if _pdf_resultado_indica_servicio_no_disponible(pdf_path):
                            error_en_pdf_detalle = {
                                "categoria": "PORTAL_503",
                                "causa": "El portal respondió 'servicio no disponible' y no se debe considerar cobertura válida.",
                                "sugerencia": (
                                    "Mantener el trámite en N para reintentar. "
                                    "Si se repite 3 veces, pasar a X manual."
                                ),
                                "attempts": str(result_node.get("attempts", "")),
                                "returncode": str(result_node.get("returncode", "")),
                                "stderr": _limitar_texto(result_node.get("stderr", "")),
                                "stdout": _limitar_texto(result_node.get("stdout", "")),
                                "cedula": c,
                                "pdf_esperado": output_name,
                                "error_tecnico": "servicio no disponible",
                            }
                            if pdf_titular_generado and tipo_persona != "TITULAR" and _dependiente_no_bloquea(tramite, error_en_pdf_detalle):
                                logger.event(
                                    "PDF_GENERATION_NON_BLOCKING_ERROR",
                                    index=index,
                                    dig_tramite=tramite,
                                    dig_id_tramite=dig_id_tramite,
                                    cedula=mask_cedula(c),
                                    tipo_persona=tipo_persona,
                                    pdf_path=str(pdf_path),
                                    segundos_pdf=round(ultimo_segundos_pdf, 3),
                                    error_categoria=error_en_pdf_detalle["categoria"],
                                    causa_probable=error_en_pdf_detalle["causa"],
                                    sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                                    node_attempts=error_en_pdf_detalle["attempts"],
                                    node_returncode=error_en_pdf_detalle["returncode"],
                                    node_stderr=error_en_pdf_detalle["stderr"],
                                    node_stdout=error_en_pdf_detalle["stdout"],
                                )
                                continue

                            error_en_pdf = error_en_pdf_detalle["error_tecnico"]

                            logger.error(
                                "PDF_GENERATION_ERROR",
                                error_en_pdf,
                                index=index,
                                dig_tramite=tramite,
                                dig_id_tramite=dig_id_tramite,
                                cedula=mask_cedula(c),
                                tipo_persona=tipo_persona,
                                pdf_path=str(pdf_path),
                                segundos_pdf=round(ultimo_segundos_pdf, 3),
                                error_categoria=error_en_pdf_detalle["categoria"],
                                causa_probable=error_en_pdf_detalle["causa"],
                                sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                                node_attempts=error_en_pdf_detalle["attempts"],
                                node_returncode=error_en_pdf_detalle["returncode"],
                                node_stderr=error_en_pdf_detalle["stderr"],
                                node_stdout=error_en_pdf_detalle["stdout"],
                            )
                            if respaldos_cc_locales:
                                _restaurar_cc_locales(
                                    respaldos_cc_locales,
                                    planilla_dir=planilla_dir,
                                    expected_pdf_names=expected_pdf_names,
                                )
                            break

                        pdfs_generados.append(pdf_path)
                        if tipo_persona == "TITULAR":
                            pdf_titular_generado = True
                        logger.event(
                            "PDF_GENERATION_END",
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                            cedula=mask_cedula(c),
                            tipo_persona=tipo_persona,
                            ok=True,
                            pdf_exists=True,
                            pdf_size_bytes=pdf_size,
                            pdf_path=str(pdf_path),
                            fecha_pdf=fecha_pdf,
                            fecha_tipo=fecha_tipo,
                            segundos_pdf=round(ultimo_segundos_pdf, 3),
                        )
                    else:
                        error_en_pdf_detalle = _diagnosticar_fallo_pdf(
                            result_node=result_node,
                            pdf_path=pdf_path,
                            cedula=c,
                            fecha=fecha_pdf,
                        )

                        if pdf_titular_generado and tipo_persona != "TITULAR" and _dependiente_no_bloquea(tramite, error_en_pdf_detalle):
                            logger.event(
                                "PDF_GENERATION_NON_BLOCKING_ERROR",
                                index=index,
                                dig_tramite=tramite,
                                dig_id_tramite=dig_id_tramite,
                                cedula=mask_cedula(c),
                                tipo_persona=tipo_persona,
                                pdf_path=str(pdf_path),
                                segundos_pdf=round(ultimo_segundos_pdf, 3),
                                error_categoria=error_en_pdf_detalle["categoria"],
                                causa_probable=error_en_pdf_detalle["causa"],
                                sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                                node_attempts=error_en_pdf_detalle["attempts"],
                                node_returncode=error_en_pdf_detalle["returncode"],
                                node_stderr=error_en_pdf_detalle["stderr"],
                                node_stdout=error_en_pdf_detalle["stdout"],
                            )
                            continue

                        error_en_pdf = error_en_pdf_detalle["error_tecnico"] or error_en_pdf_detalle["causa"]

                        logger.error(
                            "PDF_GENERATION_ERROR",
                            error_en_pdf,
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                            cedula=mask_cedula(c),
                            tipo_persona=tipo_persona,
                            pdf_path=str(pdf_path),
                            segundos_pdf=round(ultimo_segundos_pdf, 3),
                            error_categoria=error_en_pdf_detalle["categoria"],
                            causa_probable=error_en_pdf_detalle["causa"],
                            sugerencia_revision=error_en_pdf_detalle["sugerencia"],
                            node_attempts=error_en_pdf_detalle["attempts"],
                            node_returncode=error_en_pdf_detalle["returncode"],
                            node_stderr=error_en_pdf_detalle["stderr"],
                            node_stdout=error_en_pdf_detalle["stdout"],
                        )
                        if respaldos_cc_locales:
                            _restaurar_cc_locales(
                                respaldos_cc_locales,
                                planilla_dir=planilla_dir,
                                expected_pdf_names=expected_pdf_names,
                            )
                        break

                # =========================
                # ACTUALIZACIÓN ORACLE POR TRÁMITE
                # Solo cuando al menos el PDF del titular existe y fue válido.
                # =========================
                todos_los_pdfs_ok = (
                    not error_en_pdf
                    and pdf_titular_generado
                    and len(pdfs_generados) >= 1
                    and all(p.exists() and p.stat().st_size > 0 for p in pdfs_generados)
                )

                last_processed_status = "SIN_ESTADO"
                last_processed_detail = "Fila procesada."

                if todos_los_pdfs_ok:
                    try:
                        _guardar_manifest_cc(
                            planilla_dir=planilla_dir,
                            payload=payload_cc_actual,
                            firma_actual=firma_cc_actual,
                            expected_pdf_names=expected_pdf_names,
                            run_id=run_id,
                        )
                    except Exception as exc:
                        logger.error(
                            "PDF_CC_MANIFEST_WRITE_ERROR",
                            exc,
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                        )

                    sync_result = _sincronizar_tramite_inmediato(
                        output_dir=output_root,
                        tramite=tramite,
                        logger=logger,
                    )
                    sync_ok = bool(sync_result.get("ok") and sync_result.get("returncode") == 0)
                    sync_error = sync_result.get("error") or f"Returncode: {sync_result.get('returncode')}"
                    sync_stdout = _limitar_texto(sync_result.get("stdout", ""))

                    if not sync_ok:
                        errores += 1
                        errores_consecutivos += 1
                        last_processed_status = "ERROR_SYNC_INMEDIATO"
                        last_processed_detail = sync_error

                        if clave_exclusion:
                            dig_id_tramite_fallidos_en_corrida.add(clave_exclusion)
                        _marcar_tramite_x_en_oracle(
                            username=username,
                            password=password,
                            tramite=tramite,
                            motivo=sync_error,
                            logger=logger,
                            dig_id_tramite=dig_id_tramite,
                        )

                        errors_list.append(
                            {
                                "dig_tramite": tramite,
                                "dig_id_tramite": dig_id_tramite,
                                "cedula": cedula,
                                "pdf_esperado": "|".join(expected_pdf_names),
                                "error_tecnico": sync_error,
                                "categoria": "ERROR_SYNC_INMEDIATO",
                                "causa": sync_error,
                                "sugerencia": (
                                    "Revisar el estado del destino oficial, el lock de sync y "
                                    "volver a intentar la sincronización en el siguiente ciclo."
                                ),
                                "attempts": "",
                                "returncode": sync_result.get("returncode", ""),
                                "stderr": "",
                                "stdout": sync_stdout,
                            }
                        )

                        writer.writerow(
                            {
                                "RUN_ID": run_id,
                                "FE_PLA_ANIOMES": fe_pla,
                                "DIG_TRAMITE": tramite,
                                "DIG_ID_TRAMITE": dig_id_tramite,
                                "DIG_ID_GENERACION": id_generacion,
                                "DIG_CEDULA": cedula,
                                "DIG_FECHA_HASTA": fecha_hasta,
                                "DIG_FECHA_ALTA": fecha_alta,
                                "PDF_PATH": " | ".join(str(p) for p in pdfs_generados),
                                "PDF_SIZE_BYTES": sum(p.stat().st_size for p in pdfs_generados),
                                "ESTADO": "ERROR_SYNC_INMEDIATO",
                                "PASO": "ERROR",
                                "ORACLE_AFFECTED": "",
                                "SEGUNDOS_PDF": round(ultimo_segundos_pdf, 3),
                                "ESPERA_SEGUNDOS": "",
                                "ERRORES_CONSECUTIVOS": errores_consecutivos,
                                "ERROR": sync_error,
                                "CEDULA_FALLIDA": "",
                                "PDF_ESPERADO": "|".join(expected_pdf_names),
                                "ERROR_CATEGORIA": "ERROR_SYNC_INMEDIATO",
                                "CAUSA_PROBABLE": sync_error,
                                "SUGERENCIA_REVISION": (
                                    "Revisar el estado del destino oficial, el lock de sync y "
                                    "reintentar en el siguiente ciclo."
                                ),
                                "NODE_ATTEMPTS": "",
                                "NODE_RETURNCODE": sync_result.get("returncode", ""),
                                "NODE_STDERR": "",
                                "NODE_STDOUT": sync_stdout,
                                "FECHA_PROCESO": timestamp,
                            }
                        )

                        _registrar_resumen_ciclico(
                            run_id=run_id,
                            tramite=tramite,
                            cedula=cedula,
                            estado=last_processed_status,
                            fecha_hasta=fecha_hasta,
                            fecha_alta=fecha_alta,
                            pdfs_generados=pdfs_generados,
                            sync_ok=False,
                            sync_returncode=sync_result.get("returncode", ""),
                            oracle_ok=False,
                            oracle_affected=0,
                            detalle=last_processed_detail,
                            error_categoria="ERROR_SYNC_INMEDIATO",
                        )

                        marcar_ultimo_procesado(
                            tramite=tramite,
                            cedula=cedula,
                            planilla=tramite,
                            fe_pla_aniomes=fe_pla,
                            status=last_processed_status,
                            detalle=last_processed_detail,
                        )
                        continue

                    logger.event(
                        "ORACLE_UPDATE_START",
                        index=index,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        dig_id_generacion=id_generacion,
                        total_pdfs_tramite=total_pdfs_tramite,
                        pdfs_generados=len(pdfs_generados),
                        nuevo_valor="DIG_COBERTURA=S",
                    )

                    update_result = actualizar_cobertura_por_tramite(
                        username=username,
                        password=password,
                        dig_tramite=tramite,
                    )

                    logger.event(
                        "ORACLE_UPDATE_END",
                        index=index,
                        dig_tramite=tramite,
                        dig_id_tramite=dig_id_tramite,
                        dig_id_generacion=id_generacion,
                        ok=bool(update_result.get("ok")),
                        affected=update_result.get("affected", 0),
                        verified=bool(update_result.get("verified")),
                        already_closed=bool(update_result.get("already_closed")),
                        error=update_result.get("error", ""),
                        criterio=update_result.get("criterio", ""),
                        oracle_context=update_result.get("oracle_context", {}),
                        before_rows=update_result.get("before_rows", []),
                        after_rows=update_result.get("after_rows", []),
                    )

                    if (
                        update_result.get("ok")
                        and update_result.get("verified") is True
                        and (
                            update_result.get("affected") == 1
                            or update_result.get("already_closed") is True
                        )
                    ):
                        generados += 1
                        actualizados += 1
                        errores_consecutivos = 0
                        racha_portal = 0
                        last_processed_status = "GENERADO_Y_ACTUALIZADO"
                        last_processed_detail = "Fila procesada correctamente y Oracle actualizado."
                        from src.auto_resume_state import reiniciar_fallos_tramite
                        reiniciar_fallos_tramite(tramite)

                        writer.writerow(
                            {
                                "RUN_ID": run_id,
                                "FE_PLA_ANIOMES": fe_pla,
                                "DIG_TRAMITE": tramite,
                                "DIG_ID_TRAMITE": dig_id_tramite,
                                "DIG_ID_GENERACION": id_generacion,
                                "DIG_CEDULA": cedula,
                                "DIG_FECHA_HASTA": fecha_hasta,
                                "DIG_FECHA_ALTA": fecha_alta,
                                "PDF_PATH": " | ".join(str(p) for p in pdfs_generados),
                                "PDF_SIZE_BYTES": sum(p.stat().st_size for p in pdfs_generados),
                                "ESTADO": "GENERADO_Y_ACTUALIZADO",
                                "PASO": "OK",
                                "ORACLE_AFFECTED": update_result.get("affected", 0),
                                "SEGUNDOS_PDF": round(ultimo_segundos_pdf, 3),
                                "ESPERA_SEGUNDOS": "",
                                "ERRORES_CONSECUTIVOS": "",
                                "ERROR": "",
                                "CEDULA_FALLIDA": "",
                                "PDF_ESPERADO": "",
                                "ERROR_CATEGORIA": "",
                                "CAUSA_PROBABLE": "",
                                "SUGERENCIA_REVISION": "",
                                "NODE_ATTEMPTS": "",
                                "NODE_RETURNCODE": "",
                                "NODE_STDERR": "",
                                "NODE_STDOUT": "",
                                "FECHA_PROCESO": timestamp,
                            }
                        )

                        if progress_callback:
                            progress_callback(
                                index,
                                total,
                                {
                                    "fe_pla_aniomes": fe_pla,
                                    "dig_tramite": tramite,
                                    "dig_id_tramite": dig_id_tramite,
                                    "dig_cedula": cedula,
                                    "dig_fecha_hasta": fecha_hasta,
                                    "dig_fecha_alta": fecha_alta,
                                    "estado": "GENERADO_Y_ACTUALIZADO",
                                    "procesados_global": str(procesados_global),
                                    "lote_numero": str(lote_numero),
                                },
                            )

                        _registrar_resumen_ciclico(
                            run_id=run_id,
                            tramite=tramite,
                            cedula=cedula,
                            estado=last_processed_status,
                            fecha_hasta=fecha_hasta,
                            fecha_alta=fecha_alta,
                            pdfs_generados=pdfs_generados,
                            sync_ok=True,
                            sync_returncode=sync_result.get("returncode", ""),
                            oracle_ok=True,
                            oracle_affected=update_result.get("affected", 0),
                            detalle=last_processed_detail,
                        )

                        _escribir_marca_local(
                            planilla_dir=planilla_dir,
                            tramite=tramite,
                            paso=True,
                            mensaje="Generación, sync y actualización Oracle completados.",
                            detalles=[
                                f"PDFS={len(pdfs_generados)}",
                                f"SYNC_RETURNCODE={sync_result.get('returncode', '')}",
                                f"ORACLE_AFFECTED={update_result.get('affected', 0)}",
                            ],
                        )
                    else:
                        errores += 1
                        errores_consecutivos += 1
                        err_msg = update_result.get("error") or "No se pudo actualizar Oracle"
                        last_processed_status = "ERROR_ACTUALIZANDO_ORACLE"
                        last_processed_detail = err_msg

                        if clave_exclusion:
                            dig_id_tramite_fallidos_en_corrida.add(clave_exclusion)
                        _marcar_tramite_x_en_oracle(
                            username=username,
                            password=password,
                            tramite=tramite,
                            motivo=err_msg,
                            logger=logger,
                            dig_id_tramite=dig_id_tramite,
                        )

                        errors_list.append(
                            {
                                "dig_tramite": tramite,
                                "dig_id_tramite": dig_id_tramite,
                                "cedula": cedula,
                                "pdf_esperado": "",
                                "categoria": "ERROR_ACTUALIZANDO_ORACLE",
                                "causa": err_msg,
                                "sugerencia": "Revisar condición del UPDATE, DIG_TRAMITE y estado DIG_PLANILLADO.",
                                "error": err_msg,
                            }
                        )

                        _registrar_resumen_ciclico(
                            run_id=run_id,
                            tramite=tramite,
                            cedula=cedula,
                            estado=last_processed_status,
                            fecha_hasta=fecha_hasta,
                            fecha_alta=fecha_alta,
                            pdfs_generados=pdfs_generados,
                            sync_ok=True,
                            sync_returncode=sync_result.get("returncode", ""),
                            oracle_ok=False,
                            oracle_affected=update_result.get("affected", 0),
                            detalle=last_processed_detail,
                            error_categoria="ERROR_ACTUALIZANDO_ORACLE",
                        )
                        _escribir_marca_local(
                            planilla_dir=planilla_dir,
                            tramite=tramite,
                            paso=False,
                            mensaje="Fallo al actualizar Oracle después de sincronizar.",
                            detalles=[
                                f"PDFS={len(pdfs_generados)}",
                                f"SYNC_RETURNCODE={sync_result.get('returncode', '')}",
                                f"ERROR={err_msg}",
                            ],
                        )
                else:
                    errores += 1
                    errores_consecutivos += 1

                    err_msg = error_en_pdf or "No se generaron todos los PDFs esperados del trámite."
                    last_processed_status = "CUARENTENA_POR_FALLO_PDF"
                    last_processed_detail = err_msg

                    if error_en_pdf_detalle.get("categoria") in {"CEDULA_INVALIDA", "PORTAL_503"}:
                        # El dato es malo, pero no debe castigar el ritmo del resto.
                        errores_consecutivos = 0

                    if clave_exclusion:
                        dig_id_tramite_fallidos_en_corrida.add(clave_exclusion)
                    racha_portal = racha_portal + 1 if _es_falla_de_portal(error_en_pdf_detalle) else 0
                    if racha_portal >= PORTAL_CAIDO_RACHA:
                        # El portal no responde para nadie: no es culpa de este trámite.
                        logger.event(
                            "PORTAL_SIN_RESPUESTA_NO_CUENTA",
                            index=index,
                            dig_tramite=tramite,
                            dig_id_tramite=dig_id_tramite,
                            racha=racha_portal,
                            error_categoria=error_en_pdf_detalle.get("categoria", ""),
                            pausa_segundos=PORTAL_CAIDO_PAUSA,
                        )
                        last_processed_status = "PORTAL_SIN_RESPUESTA"
                        if PORTAL_CAIDO_PAUSA and not _dormir_vigilando_parada(
                            PORTAL_CAIDO_PAUSA, motivo="caída del portal (no responde a ninguna consulta)"
                        ):
                            break
                    else:
                        _marcar_tramite_x_en_oracle(
                            username=username,
                            password=password,
                            tramite=tramite,
                            motivo=err_msg,
                            logger=logger,
                            dig_id_tramite=dig_id_tramite,
                        )

                    writer.writerow(
                        {
                            "RUN_ID": run_id,
                            "FE_PLA_ANIOMES": fe_pla,
                            "DIG_TRAMITE": tramite,
                            "DIG_ID_TRAMITE": dig_id_tramite,
                            "DIG_ID_GENERACION": id_generacion,
                            "DIG_CEDULA": cedula,
                            "DIG_FECHA_HASTA": fecha_hasta,
                            "DIG_FECHA_ALTA": fecha_alta,
                            "PDF_PATH": " | ".join(str(p) for p in pdfs_generados),
                            "PDF_SIZE_BYTES": sum(p.stat().st_size for p in pdfs_generados) if pdfs_generados else 0,
                            "ESTADO": "CUARENTENA_POR_FALLO_PDF",
                            "PASO": "ERROR",
                            "ORACLE_AFFECTED": 0,
                            "SEGUNDOS_PDF": round(ultimo_segundos_pdf, 3),
                            "ESPERA_SEGUNDOS": "",
                            "ERRORES_CONSECUTIVOS": errores_consecutivos,
                            "ERROR": err_msg,
                            "CEDULA_FALLIDA": error_en_pdf_detalle.get("cedula", ""),
                            "PDF_ESPERADO": error_en_pdf_detalle.get("pdf_esperado", ""),
                            "ERROR_CATEGORIA": error_en_pdf_detalle.get("categoria", "PDFS_INCOMPLETOS"),
                            "CAUSA_PROBABLE": error_en_pdf_detalle.get("causa", err_msg),
                            "SUGERENCIA_REVISION": error_en_pdf_detalle.get("sugerencia", ""),
                            "NODE_ATTEMPTS": error_en_pdf_detalle.get("attempts", ""),
                            "NODE_RETURNCODE": error_en_pdf_detalle.get("returncode", ""),
                            "NODE_STDERR": error_en_pdf_detalle.get("stderr", ""),
                            "NODE_STDOUT": error_en_pdf_detalle.get("stdout", ""),
                            "FECHA_PROCESO": timestamp,
                        }
                    )

                    _registrar_resumen_ciclico(
                        run_id=run_id,
                        tramite=tramite,
                        cedula=cedula,
                        estado=last_processed_status,
                        fecha_hasta=fecha_hasta,
                        fecha_alta=fecha_alta,
                        pdfs_generados=pdfs_generados,
                        sync_ok=False,
                        oracle_ok=False,
                        detalle=last_processed_detail,
                        error_categoria=error_en_pdf_detalle.get("categoria", "PDFS_INCOMPLETOS"),
                    )
                    _escribir_marca_local(
                        planilla_dir=planilla_dir,
                        tramite=tramite,
                        paso=False,
                        mensaje="La generación local quedó incompleta.",
                        detalles=[
                            f"PDFS_ESPERADOS={len(cedulas_a_generar)}",
                            f"PDFS_LOCALES={len(pdfs_generados)}",
                            f"ERROR={err_msg}",
                        ],
                    )

                marcar_ultimo_procesado(
                    tramite=tramite,
                    cedula=cedula,
                    planilla=tramite,
                    fe_pla_aniomes=fe_pla,
                    status=last_processed_status,
                    detalle=last_processed_detail,
                )
                if index < total:
                    pausa_tramite = _pausa_entre_tramites()
                    if progress_callback:
                        progress_callback(
                            index,
                            total,
                            {
                                "fe_pla_aniomes": fe_pla,
                                "dig_tramite": tramite,
                                "dig_cedula": cedula,
                                "dig_fecha_hasta": fecha_hasta,
                                "estado": f"Esperando {pausa_tramite:.0f}s antes del siguiente trámite.",
                            },
                        )
                    if pausa_tramite > 0:
                        time.sleep(pausa_tramite)

            if dig_tramite:
                logger.event(
                    "DIG_TRAMITE_SINGLE_PASS_END",
                    lote_numero=lote_numero,
                    procesados_global=procesados_global,
                    dig_tramite=dig_tramite,
                )
                break

            # Fin del lote.
            # Se vuelve al while principal para consultar otra vez Oracle.
            # Aquí es donde entran los registros nuevos creados durante el proceso.
            if _get_stop_flag().exists():
                break

    logger.event(
        "RUN_END",
        total=procesados_global,
        generados=generados,
        actualizados=actualizados,
        errores=errores,
        manifest_path=str(manifest_path),
    )

    return {
        "ok": True,
        "run_id": run_id,
        "fe_pla_aniomes_desde": fe_pla_aniomes_desde,
        "dig_tramite": dig_tramite,
        "total": procesados_global,
        "generados": generados,
        "actualizados": actualizados,
        "errores": errores,
        "output_root": str(output_root),
        "manifest_path": str(manifest_path),
        "errors": errors_list,
    }
