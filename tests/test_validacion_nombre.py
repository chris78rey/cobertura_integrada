"""Pruebas del validador de nombres. Todos los datos son ficticios.

Ejecutar:  python3 -m unittest discover -s tests -v
"""

import unittest

from src.validacion_nombre import (
    ACEPTAR,
    COINCIDE,
    MOTIVO_IGUAL_AL_ANTERIOR,
    MOTIVO_OTRA_PERSONA,
    MOTIVO_PUNTAJE_BAJO,
    NO_COINCIDE,
    RECHAZAR,
    REVISAR,
    SIN_NOMBRE_PDF,
    SIN_REFERENCIA,
    ConfigNombres,
    Referencia,
    cargar_config,
    comparar,
    decidir,
    evaluar,
    jaro_winkler,
    levenshtein,
    nombre_en_texto_pdf,
    normalizar,
    similitud,
)

CFG = ConfigNombres()


def paciente(paterno, materno, primero, segundo):
    return Referencia.de_pacientes(paterno, materno, primero, segundo)


PEREZ = paciente("PEREZ", "GOMEZ", "JUAN", "CARLOS")


class EjemplosDelPlan(unittest.TestCase):
    """Los nueve ejemplos de PLAN.md 8.8 del auditor."""

    def test_1_identico(self):
        c = comparar(PEREZ, "PEREZ GOMEZ JUAN CARLOS", CFG)
        self.assertEqual(c.resultado, COINCIDE)
        self.assertEqual(c.puntaje, 1.0)

    def test_2_orden_invertido(self):
        c = comparar(PEREZ, "JUAN CARLOS PEREZ GOMEZ", CFG)
        self.assertEqual(c.resultado, COINCIDE)
        self.assertEqual(c.puntaje, 1.0)

    def test_3_tildes_y_segundo_nombre_nulo(self):
        c = comparar(paciente("PÉREZ", "GÓMEZ", "JUAN", None), "PEREZ GOMEZ JUAN CARLOS", CFG)
        self.assertEqual(c.resultado, COINCIDE)
        self.assertEqual(c.sobrantes_pdf, 1)

    def test_4_pdf_sin_segundo_nombre(self):
        c = comparar(PEREZ, "PEREZ GOMEZ JUAN", CFG)
        self.assertEqual(c.resultado, COINCIDE)
        self.assertAlmostEqual(c.puntaje, 0.97)

    def test_5_una_letra_y_enie(self):
        c = comparar(paciente("GONZALES", "MUÑOZ", "MARIA", "JOSE"), "GONZALEZ MUNOZ MARIA JOSE", CFG)
        self.assertEqual(c.resultado, COINCIDE)

    def test_6_particulas(self):
        c = comparar(paciente("DE LA TORRE", "RUIZ", "ANA", "LUCIA"), "TORRE RUIZ ANA LUCIA", CFG)
        self.assertEqual(c.resultado, COINCIDE)
        self.assertEqual(c.puntaje, 1.0)

    def test_7_mismos_apellidos_otros_nombres(self):
        c = comparar(PEREZ, "PEREZ GOMEZ MARIA ELENA", CFG)
        self.assertEqual(c.resultado, NO_COINCIDE)
        self.assertEqual(decidir(c, CFG), RECHAZAR)

    def test_8_ningun_apellido(self):
        c = comparar(PEREZ, "LOPEZ SALAZAR JUAN CARLOS", CFG)
        self.assertEqual(c.resultado, NO_COINCIDE)
        self.assertEqual(c.puntaje, 0.0)

    def test_9_otra_persona(self):
        c = comparar(PEREZ, "ZAMBRANO VERA LUISA", CFG)
        self.assertEqual(c.resultado, NO_COINCIDE)
        self.assertEqual(decidir(c, CFG), RECHAZAR)


class Bordes(unittest.TestCase):
    def test_normalizacion(self):
        self.assertEqual(
            normalizar("  María-José de la Peña, vda. de O'Brien ", CFG), ["MARIA", "JOSE", "PENA", "O", "BRIEN"]
        )
        self.assertEqual(normalizar("GÜIRACOCHA  Y  LOS RÍOS", CFG), ["GUIRACOCHA", "RIOS"])
        self.assertEqual(normalizar(" 123 - ", CFG), [])

    def test_similitud_entre_palabras(self):
        self.assertEqual(similitud("PEREZ", "PEREZ", CFG), 1.0)
        self.assertGreaterEqual(similitud("GONZALES", "GONZALEZ", CFG), 0.95)
        self.assertGreaterEqual(similitud("VERA", "VEGA", CFG), 0.95)
        self.assertLess(similitud("ANA", "ANO", CFG), 0.95)
        self.assertLess(similitud("PEREZ", "LOPEZ", CFG), CFG.umbral_palabra)

    def test_jaro_winkler_valores_conocidos(self):
        self.assertAlmostEqual(jaro_winkler("MARTHA", "MARHTA"), 0.9611, places=4)
        self.assertAlmostEqual(jaro_winkler("DIXON", "DICKSONX"), 0.8133, places=4)
        self.assertAlmostEqual(jaro_winkler("DWAYNE", "DUANE"), 0.84, places=4)
        self.assertEqual(jaro_winkler("", ""), 1.0)
        self.assertEqual(jaro_winkler("A", ""), 0.0)

    def test_levenshtein(self):
        self.assertEqual(levenshtein("KITTEN", "SITTING"), 3)
        self.assertEqual(levenshtein("", "ABC"), 3)
        self.assertEqual(levenshtein("ABC", "ABC"), 0)

    def test_sin_referencia(self):
        for ref in (None, paciente("", "", "", ""), Referencia.de_referentes("  ")):
            c = comparar(ref, "PEREZ JUAN", CFG)
            self.assertEqual(c.resultado, SIN_REFERENCIA)
            self.assertIsNone(c.puntaje)
            self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_pdf_sin_nombre(self):
        c = comparar(PEREZ, "  ", CFG)
        self.assertEqual(c.resultado, SIN_NOMBRE_PDF)
        self.assertIsNone(c.puntaje)
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_referentes_cualquier_orden(self):
        ref = Referencia.de_referentes("Juan Carlos Pérez Gómez")
        self.assertEqual(comparar(ref, "PEREZ GOMEZ JUAN CARLOS", CFG).puntaje, 1.0)
        self.assertEqual(comparar(ref, "ZAMBRANO VERA LUISA", CFG).puntaje, 0.0)
        # Referente con dos palabras frente a un PDF con cuatro: dos sobrantes restan 0,06.
        corto = comparar(Referencia.de_referentes("PEREZ JUAN"), "PEREZ GOMEZ JUAN CARLOS", CFG)
        self.assertAlmostEqual(corto.puntaje, 0.94)

    def test_referencia_sin_apellidos_usa_solo_nombres(self):
        c = comparar(paciente("", "", "JUAN", "CARLOS"), "JUAN CARLOS", CFG)
        self.assertEqual(c.puntaje, 1.0)

    def test_zona_revisar_se_acepta(self):
        # Paterno y primer nombre coinciden; materno y segundo no, y sobran dos palabras del PDF.
        c = comparar(PEREZ, "PEREZ ANDRADE JUAN ESTEBAN", CFG)
        self.assertAlmostEqual(c.puntaje, 0.88)
        self.assertEqual(c.resultado, REVISAR)
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_umbral_configurable(self):
        c = comparar(PEREZ, "PEREZ ANDRADE JUAN ESTEBAN", CFG)
        self.assertEqual(decidir(c, ConfigNombres(umbral_aceptar=0.90)), RECHAZAR)
        self.assertEqual(decidir(c, ConfigNombres(umbral_aceptar=0.88)), ACEPTAR)

    def test_log_sin_datos_personales(self):
        c = comparar(PEREZ, "ZAMBRANO VERA LUISA", CFG)
        texto = repr(c.para_log()) + repr(c)
        for palabra in ("PEREZ", "GOMEZ", "JUAN", "CARLOS", "ZAMBRANO", "VERA", "LUISA"):
            self.assertNotIn(palabra, texto)


class OtrasPersonasYConsultaAnterior(unittest.TestCase):
    """Reglas que no dependen solo del umbral. Datos ficticios."""

    HIJO = Referencia.de_pacientes("ROJAS", "MENA", "CARLOS", "ANDRES")
    MADRE = Referencia.de_pacientes("MENA", "ROJAS", "CARLA", "ANDREA")
    HERMANO = Referencia.de_pacientes("ROJAS", "MENA", "CARLOS", "ADRIAN")

    def test_nombre_de_otra_persona_del_tramite(self):
        # El PDF trae el nombre del hermano: contra el hijo supera el umbral, pero se parece más al hermano.
        c, _ = evaluar("ROJAS MENA CARLOS ADRIAN", self.HIJO, CFG, otras=[self.MADRE, self.HERMANO])
        self.assertGreaterEqual(c.puntaje, CFG.umbral_aceptar)
        self.assertGreater(c.puntaje_otra, c.puntaje)
        self.assertEqual(c.motivo, MOTIVO_OTRA_PERSONA)
        self.assertEqual(decidir(c, CFG), RECHAZAR)

    def test_nombre_propio_con_familiares_parecidos_se_acepta(self):
        c, _ = evaluar("ROJAS MENA CARLOS ANDRES", self.HIJO, CFG, otras=[self.MADRE, self.HERMANO])
        self.assertEqual(c.motivo, "")
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_empate_con_otra_persona_no_rechaza(self):
        # Padre e hijo con el mismo nombre: no se puede distinguir, no es motivo de rechazo.
        c, _ = evaluar("ROJAS MENA CARLOS ANDRES", self.HIJO, CFG, otras=[self.HIJO])
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_sin_referencia_propia_pero_es_otra_persona_del_tramite(self):
        c, _ = evaluar("MENA ROJAS CARLA ANDREA", None, CFG, otras=[self.MADRE])
        self.assertEqual(c.resultado, SIN_REFERENCIA)
        self.assertEqual(c.motivo, MOTIVO_OTRA_PERSONA)
        self.assertEqual(decidir(c, CFG), RECHAZAR)

    def test_sin_referencia_y_no_se_parece_a_nadie_se_acepta(self):
        c, _ = evaluar("VERA LUNA PEDRO JOSE", None, CFG, otras=[self.MADRE])
        self.assertEqual(c.motivo, "")
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_igual_a_la_consulta_anterior(self):
        _, huella = evaluar("VERA LUNA PEDRO JOSE", None, CFG)
        # Mismo nombre que el PDF anterior (de otra cédula), aunque no haya referencia para comparar.
        c, _ = evaluar("Vera Luna Pedro José", None, CFG, huella_anterior=huella)
        self.assertEqual(c.motivo, MOTIVO_IGUAL_AL_ANTERIOR)
        self.assertEqual(decidir(c, CFG), RECHAZAR)
        c, _ = evaluar("ROJAS MENA CARLOS ANDRES", self.HIJO, CFG, huella_anterior=huella)
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_puntaje_bajo_y_pdf_sin_nombre(self):
        c, _ = evaluar("VERA LUNA PEDRO JOSE", self.HIJO, CFG, otras=[self.MADRE])
        self.assertEqual(c.motivo, MOTIVO_PUNTAJE_BAJO)
        self.assertEqual(decidir(c, CFG), RECHAZAR)
        c, huella = evaluar("", self.HIJO, CFG, otras=[self.MADRE], huella_anterior="abc")
        self.assertEqual((c.resultado, c.motivo, huella), (SIN_NOMBRE_PDF, "", ""))
        self.assertEqual(decidir(c, CFG), ACEPTAR)

    def test_log_sin_datos_personales(self):
        c, _ = evaluar("ROJAS MENA CARLOS ADRIAN", self.HIJO, CFG, otras=[self.HERMANO])
        texto = str(c.para_log())
        for palabra in ("ROJAS", "MENA", "CARLOS", "ADRIAN"):
            self.assertNotIn(palabra, texto)
        self.assertEqual(c.para_log()["nombre_motivo"], MOTIVO_OTRA_PERSONA)


class Configuracion(unittest.TestCase):
    def _con_entorno(self, **valores):
        import os
        from unittest import mock

        limpio = {k: v for k, v in os.environ.items() if not k.startswith("COBERTURA_NOMBRE") and k != "COBERTURA_VALIDAR_NOMBRE"}
        limpio.update(valores)
        with mock.patch.dict(os.environ, limpio, clear=True):
            return cargar_config()

    def test_por_defecto(self):
        cfg = self._con_entorno()
        self.assertEqual((cfg.umbral_aceptar, cfg.reintentos, cfg.activa), (0.80, 3, True))

    def test_valores_del_entorno(self):
        cfg = self._con_entorno(COBERTURA_NOMBRE_UMBRAL="0,85", COBERTURA_NOMBRE_REINTENTOS="5", COBERTURA_VALIDAR_NOMBRE="0")
        self.assertEqual((cfg.umbral_aceptar, cfg.reintentos, cfg.activa), (0.85, 5, False))

    def test_valores_invalidos_usan_el_defecto(self):
        cfg = self._con_entorno(COBERTURA_NOMBRE_UMBRAL="abc", COBERTURA_NOMBRE_REINTENTOS="-2")
        self.assertEqual((cfg.umbral_aceptar, cfg.reintentos), (0.80, 3))
        cfg = self._con_entorno(COBERTURA_NOMBRE_UMBRAL="7")
        self.assertEqual(cfg.umbral_aceptar, 0.80)


FORMATO_A = """RED PÚBLICA INTEGRAL DE SALUD

CONSULTA DE COBERTURA DE SALUD
PEREZ GOMEZ JUAN CARLOS
Número de documento de Identificación: 1700000001
IESS, ISSFA, ISSPOL

Fecha de Cobertura de Seguro de Salud: 08 November 2026

RED PRIVADA COMPLEMENTARIA
Identificación del Beneficiario
1700000002
OTRA PERSONA QUE NO ES

Fecha de consulta: 2026-12-01 04:11
\f"""

FORMATO_B = """RED PÚBLICA INTEGRAL DE SALUD
CONSULTA DE COBERTURA DE SALUD
PEREZ GOMEZ
JUAN CARLOS
Número de documento de Identificación:
1700000001
Fecha de Cobertura de Seguro de Salud:
September 14, 2026
\f"""


class NombreDelPdf(unittest.TestCase):
    def test_formato_a(self):
        self.assertEqual(nombre_en_texto_pdf(FORMATO_A), "PEREZ GOMEZ JUAN CARLOS")

    def test_formato_b_nombre_en_dos_lineas(self):
        self.assertEqual(nombre_en_texto_pdf(FORMATO_B), "PEREZ GOMEZ JUAN CARLOS")

    def test_sin_nombre(self):
        texto = "CONSULTA DE COBERTURA DE SALUD\nNúmero de documento de Identificación: 1700000001\n"
        self.assertEqual(nombre_en_texto_pdf(texto), "")

    def test_sin_linea_de_cedula(self):
        self.assertEqual(nombre_en_texto_pdf("CONSULTA DE COBERTURA DE SALUD\nPEREZ JUAN\nIESS\n"), "PEREZ JUAN")
        self.assertEqual(
            nombre_en_texto_pdf("CONSULTA DE COBERTURA DE SALUD\nFecha de consulta: 2026-12-01 04:11\n"), ""
        )

    def test_sin_titulo_o_vacio(self):
        self.assertEqual(nombre_en_texto_pdf("RED PRIVADA COMPLEMENTARIA (CONTINUACIÓN)\nALGO\n"), "")
        self.assertEqual(nombre_en_texto_pdf(""), "")

    def test_continuacion_antes_de_la_cobertura(self):
        texto = "RED PRIVADA COMPLEMENTARIA (CONTINUACIÓN)\nALGO\n\f" + FORMATO_A
        self.assertEqual(nombre_en_texto_pdf(texto), "PEREZ GOMEZ JUAN CARLOS")


if __name__ == "__main__":
    unittest.main()
