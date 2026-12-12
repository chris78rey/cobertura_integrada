"""Validación del nombre impreso en un PDF de cobertura contra el nombre de referencia de Oracle.

Por qué existe: el portal puede armar el PDF con el nombre y los seguros de la persona de la consulta
ANTERIOR y solo cambiar la cédula por la del formulario (LECCIONES_APRENDIDAS.md, punto 19). La cédula
impresa no sirve como prueba; el nombre sí.

Es una reimplementación del algoritmo del auditor (/data_nuevo/auditor_coberturas, PLAN.md secciones
3.3-3.5, 5.3 y 8; código de referencia src/nombres.rs y src/extraccion.rs). Si se cambia allá, hay que
cambiarlo aquí.

Regla de decisión (la fija la persona responsable; no cambiarla sin preguntar):
    puntaje >= umbral (0,80)            -> ACEPTAR
    puntaje <  umbral                   -> RECHAZAR (el llamador recarga el portal y reintenta)
    se parece más a OTRA persona del mismo trámite que a la consultada -> RECHAZAR aunque supere el umbral
    mismo nombre que el PDF anterior aceptado, con otra cédula         -> RECHAZAR (síntoma exacto del defecto)
    sin referencia o PDF sin nombre     -> ACEPTAR, pero el llamador registra el caso

Privacidad: nada de este módulo escribe nombres ni cédulas en logs. `Comparacion.para_log()` solo
entrega puntaje, resultado y fuente.
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# ----------------------------------------------------------------------------------------------
# Configuración
# ----------------------------------------------------------------------------------------------

COINCIDE = "COINCIDE"
REVISAR = "REVISAR"
NO_COINCIDE = "NO_COINCIDE"
SIN_REFERENCIA = "SIN_REFERENCIA"
SIN_NOMBRE_PDF = "SIN_NOMBRE_PDF"

ACEPTAR = "ACEPTAR"
RECHAZAR = "RECHAZAR"

# Motivos de rechazo (Comparacion.motivo; "" = no hay motivo de rechazo).
# El umbral solo no alcanza: en la calibración del auditor (202611), 32 de los 55 PDF con puntaje entre
# 0,80 y 0,92 eran de otra persona, casi siempre un familiar del mismo trámite que comparte apellidos.
MOTIVO_PUNTAJE_BAJO = "PUNTAJE_BAJO"
MOTIVO_OTRA_PERSONA = "OTRA_PERSONA_DEL_TRAMITE"
MOTIVO_IGUAL_AL_ANTERIOR = "IGUAL_A_CONSULTA_ANTERIOR"

FUENTE_PACIENTES = "PACIENTES"
FUENTE_REFERENTES = "REFERENTES"

TITULO = "consulta de cobertura de salud"
ETIQUETA_CEDULA = "documento de identificaci"
ETIQUETA_FECHA_COBERTURA = "fecha de cobertura de seguro de salud"
ETIQUETA_FECHA_CONSULTA = "fecha de consulta"
_ETIQUETAS = (TITULO, ETIQUETA_CEDULA, ETIQUETA_FECHA_COBERTURA, ETIQUETA_FECHA_CONSULTA)


@dataclass(frozen=True)
class ConfigNombres:
    """Parámetros de PLAN.md sección 8 (mismos valores por defecto que config del auditor)."""

    umbral_aceptar: float = 0.80  # COBERTURA_NOMBRE_UMBRAL
    umbral_coincide: float = 0.92  # solo informativo: entre ambos umbrales es zona "REVISAR"
    reintentos: int = 3  # COBERTURA_NOMBRE_REINTENTOS: consultas adicionales tras un rechazo
    activa: bool = True  # COBERTURA_VALIDAR_NOMBRE=0 la desactiva
    umbral_palabra: float = 0.85
    levenshtein_max_palabra: int = 1
    longitud_min_levenshtein: int = 4
    similitud_por_levenshtein: float = 0.95
    peso_apellidos: float = 0.6
    peso_nombres: float = 0.4
    penalizacion_opcional: float = 0.03
    penalizacion_sobrante: float = 0.03
    penalizacion_sobrante_max: float = 0.09
    particulas: tuple[str, ...] = ("DE", "DEL", "LA", "LAS", "LOS", "Y", "VDA")
    timeout_pdftotext: int = 20


def _env_float(nombre: str, defecto: float, minimo: float, maximo: float) -> float:
    bruto = str(os.environ.get(nombre, "") or "").strip().replace(",", ".")
    if not bruto:
        return defecto
    try:
        valor = float(bruto)
    except ValueError:
        return defecto
    return valor if minimo <= valor <= maximo else defecto


def _env_int(nombre: str, defecto: int, minimo: int, maximo: int) -> int:
    bruto = str(os.environ.get(nombre, "") or "").strip()
    if not bruto:
        return defecto
    try:
        valor = int(bruto)
    except ValueError:
        return defecto
    return valor if minimo <= valor <= maximo else defecto


def cargar_config() -> ConfigNombres:
    """Lee la configuración del entorno (.env). Un valor inválido o fuera de rango usa el de por defecto."""
    activa = str(os.environ.get("COBERTURA_VALIDAR_NOMBRE", "1") or "1").strip().lower() not in {
        "0",
        "false",
        "no",
        "off",
    }
    return ConfigNombres(
        umbral_aceptar=_env_float("COBERTURA_NOMBRE_UMBRAL", 0.80, 0.0, 1.0),
        reintentos=_env_int("COBERTURA_NOMBRE_REINTENTOS", 3, 0, 10),
        activa=activa,
    )


# ----------------------------------------------------------------------------------------------
# Referencia
# ----------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class Referencia:
    """Nombre de referencia de una persona y de dónde sale (PLAN.md 3.5)."""

    fuente: str
    apellido_paterno: str = ""
    apellido_materno: str = ""
    primer_nombre: str = ""
    segundo_nombre: str = ""
    nombre: str = ""  # SIS.REFERENTES.NOMBRE: un solo campo, orden no fiable

    @staticmethod
    def de_pacientes(paterno: Any, materno: Any, primero: Any, segundo: Any) -> "Referencia":
        return Referencia(
            fuente=FUENTE_PACIENTES,
            apellido_paterno=str(paterno or "").strip(),
            apellido_materno=str(materno or "").strip(),
            primer_nombre=str(primero or "").strip(),
            segundo_nombre=str(segundo or "").strip(),
        )

    @staticmethod
    def de_referentes(nombre: Any) -> "Referencia":
        return Referencia(fuente=FUENTE_REFERENTES, nombre=str(nombre or "").strip())


@dataclass
class Comparacion:
    resultado: str
    puntaje: float | None = None
    fuente: str = ""
    palabras_referencia: int = 0
    palabras_pdf: int = 0
    sin_pareja_referencia: int = 0
    sobrantes_pdf: int = 0
    detalle: list[tuple[str, str, str | None, float | None]] = field(default_factory=list, repr=False)
    puntaje_otra: float | None = None  # mejor puntaje contra otra persona del mismo trámite
    motivo: str = ""  # MOTIVO_*: por qué se rechaza ("" si no se rechaza)

    def para_log(self) -> dict[str, Any]:
        """Solo datos no personales: nunca palabras del nombre."""
        return {
            "nombre_resultado": self.resultado,
            "nombre_puntaje": None if self.puntaje is None else round(self.puntaje, 4),
            "nombre_fuente": self.fuente,
            "nombre_palabras_referencia": self.palabras_referencia,
            "nombre_palabras_pdf": self.palabras_pdf,
            "nombre_palabras_sin_pareja": self.sin_pareja_referencia,
            "nombre_palabras_sobrantes": self.sobrantes_pdf,
            "nombre_motivo": self.motivo,
            "nombre_puntaje_otra": None if self.puntaje_otra is None else round(self.puntaje_otra, 4),
        }


# ----------------------------------------------------------------------------------------------
# Texto
# ----------------------------------------------------------------------------------------------


def plegar(texto: str) -> str:
    """Minúsculas y sin tildes ni diéresis (Á->a, Ü->u, Ñ->n)."""
    descompuesto = unicodedata.normalize("NFD", str(texto or ""))
    return "".join(c for c in descompuesto if not unicodedata.combining(c)).lower()


def normalizar(texto: str, cfg: ConfigNombres | None = None) -> list[str]:
    """PLAN.md 8.1: mayúsculas, sin tildes, Ñ->N, solo A-Z, sin partículas."""
    cfg = cfg or ConfigNombres()
    limpio = "".join(c if "A" <= c <= "Z" else " " for c in plegar(texto).upper())
    particulas = {p.upper() for p in cfg.particulas}
    return [p for p in limpio.split() if p not in particulas]


def levenshtein(a: str, b: str) -> int:
    if a == b:
        return 0
    if not a:
        return len(b)
    if not b:
        return len(a)
    anterior = list(range(len(b) + 1))
    for i, ca in enumerate(a, start=1):
        actual = [i]
        for j, cb in enumerate(b, start=1):
            actual.append(min(anterior[j] + 1, actual[j - 1] + 1, anterior[j - 1] + (ca != cb)))
        anterior = actual
    return anterior[-1]


def jaro(a: str, b: str) -> float:
    """Jaro clásico (misma definición que la biblioteca strsim que usa el auditor)."""
    la, lb = len(a), len(b)
    if la == 0 and lb == 0:
        return 1.0
    if la == 0 or lb == 0:
        return 0.0
    if la == 1 and lb == 1:
        return 1.0 if a == b else 0.0
    ventana = max(la, lb) // 2 - 1
    usados_b = [False] * lb
    coinciden_a = [False] * la
    coincidencias = 0
    for i in range(la):
        desde = max(0, i - ventana)
        hasta = min(lb, i + ventana + 1)
        for j in range(desde, hasta):
            if not usados_b[j] and a[i] == b[j]:
                usados_b[j] = True
                coinciden_a[i] = True
                coincidencias += 1
                break
    if coincidencias == 0:
        return 0.0
    transposiciones = 0
    j = 0
    for i in range(la):
        if not coinciden_a[i]:
            continue
        while not usados_b[j]:
            j += 1
        if a[i] != b[j]:
            transposiciones += 1
        j += 1
    m = float(coincidencias)
    return (m / la + m / lb + (m - transposiciones / 2) / m) / 3.0


def jaro_winkler(a: str, b: str) -> float:
    """Jaro-Winkler con prefijo máximo 4 y factor 0,1; el refuerzo solo aplica si Jaro > 0,7."""
    s = jaro(a, b)
    if s <= 0.7:
        return s
    prefijo = 0
    for ca, cb in zip(a[:4], b[:4]):
        if ca != cb:
            break
        prefijo += 1
    return min(1.0, s + 0.1 * prefijo * (1.0 - s))


def similitud(a: str, b: str, cfg: ConfigNombres | None = None) -> float:
    """PLAN.md 8.3: similitud entre dos palabras ya normalizadas."""
    cfg = cfg or ConfigNombres()
    s = jaro_winkler(a, b)
    if min(len(a), len(b)) >= cfg.longitud_min_levenshtein and levenshtein(a, b) <= cfg.levenshtein_max_palabra:
        s = max(s, cfg.similitud_por_levenshtein)
    return s


# ----------------------------------------------------------------------------------------------
# Comparación (PLAN.md 8.2 a 8.6)
# ----------------------------------------------------------------------------------------------

_APELLIDO_OBLIGATORIO = "apellido obligatorio"
_APELLIDO_OPCIONAL = "apellido opcional"
_NOMBRE_OBLIGATORIO = "nombre obligatorio"
_NOMBRE_OPCIONAL = "nombre opcional"
_SIN_CLASE = "obligatoria sin clase"


def _palabras_de_referencia(referencia: Referencia, cfg: ConfigNombres) -> list[tuple[str, str]]:
    if referencia.fuente == FUENTE_REFERENTES:
        return [(p, _SIN_CLASE) for p in normalizar(referencia.nombre, cfg)]
    palabras: list[tuple[str, str]] = []
    for campo, clase in (
        (referencia.apellido_paterno, _APELLIDO_OBLIGATORIO),
        (referencia.apellido_materno, _APELLIDO_OPCIONAL),
        (referencia.primer_nombre, _NOMBRE_OBLIGATORIO),
        (referencia.segundo_nombre, _NOMBRE_OPCIONAL),
    ):
        palabras.extend((p, clase) for p in normalizar(campo, cfg))
    return palabras


def _promedio(valores: list[float]) -> float | None:
    return sum(valores) / len(valores) if valores else None


def comparar(referencia: Referencia | None, nombre_pdf: str, cfg: ConfigNombres | None = None) -> Comparacion:
    cfg = cfg or ConfigNombres()
    if referencia is None:
        return Comparacion(resultado=SIN_REFERENCIA)
    refs = _palabras_de_referencia(referencia, cfg)
    if not refs:
        return Comparacion(resultado=SIN_REFERENCIA, fuente=referencia.fuente)
    pdf = normalizar(nombre_pdf, cfg)
    if not pdf:
        return Comparacion(resultado=SIN_NOMBRE_PDF, fuente=referencia.fuente, palabras_referencia=len(refs))

    # 8.4: siempre la pareja de mayor similitud; las que no llegan al umbral de palabra no cuentan.
    candidatas: list[tuple[float, int, int]] = []
    for i, (r, _) in enumerate(refs):
        for j, p in enumerate(pdf):
            s = similitud(r, p, cfg)
            if s >= cfg.umbral_palabra:
                candidatas.append((s, i, j))
    candidatas.sort(key=lambda t: (-t[0], t[1], t[2]))
    pareja_de_ref: list[tuple[int, float] | None] = [None] * len(refs)
    pdf_usada = [False] * len(pdf)
    for s, i, j in candidatas:
        if pareja_de_ref[i] is None and not pdf_usada[j]:
            pareja_de_ref[i] = (j, s)
            pdf_usada[j] = True

    sobrantes = sum(1 for usada in pdf_usada if not usada)

    # 8.5
    pen_sobrantes = min(sobrantes * cfg.penalizacion_sobrante, cfg.penalizacion_sobrante_max)
    apellidos: list[float] = []
    nombres: list[float] = []
    todas: list[float] = []
    opcionales_sin_pareja = 0
    sin_pareja = 0
    hay_apellidos = False
    algun_apellido_con_pareja = False
    detalle: list[tuple[str, str, str | None, float | None]] = []
    for (palabra, clase), pareja in zip(refs, pareja_de_ref):
        s = pareja[1] if pareja else None
        detalle.append((palabra, clase, pdf[pareja[0]] if pareja else None, s))
        if s is None:
            sin_pareja += 1
        es_apellido = clase in (_APELLIDO_OBLIGATORIO, _APELLIDO_OPCIONAL)
        if es_apellido:
            hay_apellidos = True
            algun_apellido_con_pareja = algun_apellido_con_pareja or s is not None
        if clase in (_APELLIDO_OPCIONAL, _NOMBRE_OPCIONAL) and s is None:
            opcionales_sin_pareja += 1  # no se evalúa
            continue
        valor = s if s is not None else 0.0
        if clase == _SIN_CLASE:
            todas.append(valor)
        elif es_apellido:
            apellidos.append(valor)
        else:
            nombres.append(valor)

    penalizacion = pen_sobrantes + opcionales_sin_pareja * cfg.penalizacion_opcional
    a = _promedio(apellidos)
    n = _promedio(nombres)
    if referencia.fuente == FUENTE_REFERENTES:
        bruto = (_promedio(todas) or 0.0) - penalizacion
    elif hay_apellidos and not algun_apellido_con_pareja:
        bruto = 0.0
    elif a is not None and n is not None:
        bruto = cfg.peso_apellidos * a + cfg.peso_nombres * n - penalizacion
    elif a is not None:
        bruto = a - penalizacion
    elif n is not None:
        bruto = n - penalizacion
    else:
        bruto = 0.0
    puntaje = max(0.0, min(1.0, bruto))

    # 8.6
    if puntaje >= cfg.umbral_coincide:
        resultado = COINCIDE
    elif puntaje >= cfg.umbral_aceptar:
        resultado = REVISAR
    else:
        resultado = NO_COINCIDE

    return Comparacion(
        resultado=resultado,
        puntaje=puntaje,
        fuente=referencia.fuente,
        palabras_referencia=len(refs),
        palabras_pdf=len(pdf),
        sin_pareja_referencia=sin_pareja,
        sobrantes_pdf=sobrantes,
        detalle=detalle,
    )


def decidir(comparacion: Comparacion, cfg: ConfigNombres | None = None) -> str:
    """Regla de decisión: se rechaza por los motivos de `evaluar` o con puntaje por debajo del umbral."""
    cfg = cfg or ConfigNombres()
    if comparacion.motivo in (MOTIVO_OTRA_PERSONA, MOTIVO_IGUAL_AL_ANTERIOR):
        return RECHAZAR
    if comparacion.puntaje is None:
        return ACEPTAR  # SIN_REFERENCIA o SIN_NOMBRE_PDF: se acepta y el llamador lo registra
    return ACEPTAR if comparacion.puntaje >= cfg.umbral_aceptar else RECHAZAR


# ----------------------------------------------------------------------------------------------
# Nombre impreso en el PDF (PLAN.md 5.3, paso 3)
# ----------------------------------------------------------------------------------------------


def _es_etiqueta(linea_plegada: str) -> bool:
    return any(e in linea_plegada for e in _ETIQUETAS)


def nombre_en_texto_de_pagina(texto: str) -> str | None:
    """Nombre de una página de cobertura; None si la página no trae el título (no es una cobertura)."""
    lineas = [l.strip() for l in str(texto or "").splitlines() if l.strip()]
    plegadas = [plegar(l) for l in lineas]
    i_titulo = next((i for i, l in enumerate(plegadas) if TITULO in l), None)
    if i_titulo is None:
        return None
    i_cedula = next((i for i, l in enumerate(plegadas) if ETIQUETA_CEDULA in l), None)
    if i_cedula is not None:
        return " ".join(lineas[i_titulo + 1 : i_cedula]) if i_cedula > i_titulo else ""
    # Sin línea de cédula: la línea que sigue al título, salvo que sea otra etiqueta.
    if i_titulo + 1 < len(lineas) and not _es_etiqueta(plegadas[i_titulo + 1]):
        return lineas[i_titulo + 1]
    return ""


def nombre_en_texto_pdf(texto: str) -> str:
    """Nombre de la primera página con título, en la salida completa de pdftotext (páginas separadas por \\f)."""
    for pagina in str(texto or "").split("\f"):
        nombre = nombre_en_texto_de_pagina(pagina)
        if nombre is not None:
            return nombre
    return ""


def texto_de_pdf(pdf_path: Path, timeout_segundos: int = 20) -> str:
    """Texto del PDF con Poppler, igual que el auditor: `pdftotext -enc UTF-8 <archivo> -` (sin -layout)."""
    completado = subprocess.run(
        ["pdftotext", "-enc", "UTF-8", str(pdf_path), "-"],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=int(timeout_segundos),
        check=True,
    )
    return completado.stdout.decode("utf-8", errors="replace")


def nombre_en_pdf(pdf_path: Path, cfg: ConfigNombres | None = None) -> str:
    """Nombre impreso en el PDF; cadena vacía si no se pudo leer (el llamador lo trata como PDF sin nombre)."""
    cfg = cfg or ConfigNombres()
    try:
        return nombre_en_texto_pdf(texto_de_pdf(pdf_path, cfg.timeout_pdftotext))
    except Exception:
        return ""


def huella_de_nombre(nombre: str, cfg: ConfigNombres | None = None) -> str:
    """Resumen del nombre normalizado, para saber si dos intentos trajeron el mismo nombre sin guardarlo.

    Es para comparar EN MEMORIA: no escribirlo en logs (un nombre se puede adivinar probando una lista).
    """
    palabras = " ".join(sorted(normalizar(nombre, cfg)))
    return hashlib.sha256(palabras.encode("utf-8")).hexdigest()[:16] if palabras else ""


def evaluar(
    nombre_pdf: str,
    referencia: Referencia | None,
    cfg: ConfigNombres | None = None,
    otras: list[Referencia] | tuple[Referencia, ...] | None = None,
    huella_anterior: str = "",
) -> tuple[Comparacion, str]:
    """Compara el nombre impreso con la persona consultada y con las demás personas del trámite.

    `otras`: nombres de referencia de las OTRAS personas del mismo trámite (sin la consultada).
    `huella_anterior`: huella del nombre del último PDF aceptado, y solo si fue de OTRA cédula.
    Deja en `Comparacion.motivo` la razón del rechazo, en este orden:
      1. IGUAL_A_CONSULTA_ANTERIOR: el nombre es el del PDF anterior (de otra cédula).
      2. OTRA_PERSONA_DEL_TRAMITE: se parece más a otra persona del trámite que a la consultada, y alguno
         de los dos parecidos llega al umbral (si ninguno llega es simplemente un puntaje bajo).
      3. PUNTAJE_BAJO: no llega al umbral contra la persona consultada.
    Devuelve también la huella del nombre impreso (ver `huella_de_nombre`).
    """
    cfg = cfg or ConfigNombres()
    comparacion = comparar(referencia, nombre_pdf, cfg)
    huella = huella_de_nombre(nombre_pdf, cfg)
    if not huella:
        return comparacion, huella  # PDF sin nombre: no hay nada que comparar

    mejor_otra: float | None = None
    for otra in otras or ():
        puntaje_otra = comparar(otra, nombre_pdf, cfg).puntaje
        if puntaje_otra is not None and (mejor_otra is None or puntaje_otra > mejor_otra):
            mejor_otra = puntaje_otra
    comparacion.puntaje_otra = mejor_otra

    propio = -1.0 if comparacion.puntaje is None else comparacion.puntaje
    if huella_anterior and huella == huella_anterior:
        comparacion.motivo = MOTIVO_IGUAL_AL_ANTERIOR
    elif mejor_otra is not None and mejor_otra > propio and max(mejor_otra, propio) >= cfg.umbral_aceptar:
        comparacion.motivo = MOTIVO_OTRA_PERSONA
    elif comparacion.puntaje is not None and comparacion.puntaje < cfg.umbral_aceptar:
        comparacion.motivo = MOTIVO_PUNTAJE_BAJO
    return comparacion, huella


def validar_pdf(
    pdf_path: Path,
    referencia: Referencia | None,
    cfg: ConfigNombres | None = None,
    otras: list[Referencia] | tuple[Referencia, ...] | None = None,
    huella_anterior: str = "",
) -> tuple[Comparacion, str]:
    """Lee el nombre impreso en el PDF y lo evalúa (ver `evaluar`). Devuelve la comparación y la huella."""
    cfg = cfg or ConfigNombres()
    return evaluar(nombre_en_pdf(pdf_path, cfg), referencia, cfg, otras, huella_anterior)


# ----------------------------------------------------------------------------------------------
# Nombres de referencia en Oracle (solo SELECT)
# ----------------------------------------------------------------------------------------------

_BLOQUE_IN = 200  # Oracle admite hasta 1000 valores en un IN


def _solo_cedulas(cedulas: list[str] | tuple[str, ...] | set[str]) -> list[str]:
    vistas: dict[str, None] = {}
    for c in cedulas:
        c = str(c or "").strip()
        if c:
            vistas.setdefault(c, None)
    return list(vistas)


def _bloques(valores: list[str]) -> list[list[str]]:
    return [valores[i : i + _BLOQUE_IN] for i in range(0, len(valores), _BLOQUE_IN)]


def _texto(result_set, columna: int) -> str:
    valor = result_set.getString(columna)
    return "" if valor is None else str(valor).strip()


def _consultar(conn, sql: str, parametros: list[str], timeout_segundos: int) -> list[list[str]]:
    sentencia = None
    result_set = None
    try:
        sentencia = conn.jconn.prepareStatement(sql)
        for i, valor in enumerate(parametros, start=1):
            sentencia.setString(i, valor)
        sentencia.setQueryTimeout(int(timeout_segundos))
        result_set = sentencia.executeQuery()
        columnas = result_set.getMetaData().getColumnCount()
        filas: list[list[str]] = []
        while result_set.next():
            filas.append([_texto(result_set, c) for c in range(1, columnas + 1)])
        return filas
    finally:
        for recurso in (result_set, sentencia):
            if recurso is not None:
                try:
                    recurso.close()
                except Exception:
                    pass


def obtener_referencias(
    username: str,
    password: str,
    cedulas: list[str] | tuple[str, ...] | set[str],
    dig_tramite: str = "",
    timeout_segundos: int = 30,
    incluir_personas_del_tramite: bool = False,
) -> dict[str, Referencia]:
    """Nombre de referencia de cada cédula (las que no tienen ninguno no aparecen en el resultado).

    Orden de búsqueda (PLAN.md 3.5):
      1. SIS.PACIENTES por CEDULA.
      2. Para la cédula del titular del trámite: SIS.PACIENTES por NUMERO_HC = DIG_HC.
      3. SIS.REFERENTES (NOMBRE) con PCN_NUMERO_HC = DIG_HC del trámite y esa cédula.
    Los pasos 2 y 3 necesitan `dig_tramite`. Solo ejecuta SELECT. Lanza excepción si Oracle falla.

    Con `incluir_personas_del_tramite` se agregan a la búsqueda el titular y los dependientes del trámite
    (DIG_CEDULA, DIG_DEPENDIENTE_01/02), para poder comparar un PDF contra las demás personas del trámite.
    """
    from src.oracle_jdbc import oracle_connect  # import tardío: las pruebas del algoritmo no necesitan JDBC

    pendientes = _solo_cedulas(cedulas)
    referencias: dict[str, Referencia] = {}
    if not pendientes:
        return referencias

    conn = None
    try:
        conn = oracle_connect(username, password)

        if incluir_personas_del_tramite and str(dig_tramite or "").strip():
            for fila in _consultar(
                conn,
                """
                SELECT TRIM(d.dig_cedula), TRIM(d.dig_dependiente_01), TRIM(d.dig_dependiente_02)
                  FROM digitalizacion.digitalizacion d
                 WHERE TO_CHAR(d.dig_tramite) = ?
                """,
                [str(dig_tramite).strip()],
                timeout_segundos,
            ):
                pendientes = _solo_cedulas([*pendientes, *("".join(str(c).split()) for c in fila)])

        conjunto = set(pendientes)
        for bloque in _bloques(pendientes):
            marcas = ", ".join("?" for _ in bloque)
            for fila in _consultar(
                conn,
                f"""
                SELECT TRIM(p.cedula), TRIM(p.apellido_paterno), TRIM(p.apellido_materno),
                       TRIM(p.primer_nombre), TRIM(p.segundo_nombre)
                  FROM sis.pacientes p
                 WHERE p.cedula IN ({marcas})
                """,
                bloque,
                timeout_segundos,
            ):
                ref = Referencia.de_pacientes(fila[1], fila[2], fila[3], fila[4])
                if fila[0] in conjunto and fila[0] not in referencias and _palabras_de_referencia(ref, ConfigNombres()):
                    referencias[fila[0]] = ref

        faltan = [c for c in pendientes if c not in referencias]
        tramite = str(dig_tramite or "").strip()
        if not faltan or not tramite:
            return referencias

        hc = ""
        for fila in _consultar(
            conn,
            """
            SELECT TO_CHAR(d.dig_hc), TRIM(d.dig_cedula), TRIM(p.apellido_paterno), TRIM(p.apellido_materno),
                   TRIM(p.primer_nombre), TRIM(p.segundo_nombre)
              FROM digitalizacion.digitalizacion d
              LEFT JOIN sis.pacientes p ON p.numero_hc = d.dig_hc
             WHERE TO_CHAR(d.dig_tramite) = ?
            """,
            [tramite],
            timeout_segundos,
        ):
            hc = hc or fila[0]
            titular = fila[1]
            ref = Referencia.de_pacientes(fila[2], fila[3], fila[4], fila[5])
            if titular in faltan and titular not in referencias and _palabras_de_referencia(ref, ConfigNombres()):
                referencias[titular] = ref

        faltan = [c for c in pendientes if c not in referencias]
        if not faltan or not hc:
            return referencias

        for bloque in _bloques(faltan):
            marcas = ", ".join("?" for _ in bloque)
            for fila in _consultar(
                conn,
                f"""
                SELECT TRIM(r.cedula), TRIM(r.nombre)
                  FROM sis.referentes r
                 WHERE r.pcn_numero_hc = TO_NUMBER(?)
                   AND TRIM(r.cedula) IN ({marcas})
                 ORDER BY CASE WHEN TRIM(r.relacion) = '1' THEN 0 ELSE 1 END
                """,
                [hc, *bloque],
                timeout_segundos,
            ):
                ref = Referencia.de_referentes(fila[1])
                if fila[0] in faltan and fila[0] not in referencias and _palabras_de_referencia(ref, ConfigNombres()):
                    referencias[fila[0]] = ref
        return referencias
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
