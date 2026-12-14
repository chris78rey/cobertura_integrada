"""Pruebas del enganche en src/cobertura_pdf.py con un generador simulado. Datos ficticios; sin portal ni Oracle.

Ejecutar con el intérprete del proyecto:  .venv/bin/python -m unittest discover -s tests -v
"""

import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from src import cobertura_pdf, validacion_nombre
from src.validacion_nombre import ConfigNombres, Referencia
from tests.pdf_ficticio import cobertura, crear_pdf

REFERENCIA = Referencia.de_pacientes("PEREZ", "GOMEZ", "JUAN", "CARLOS")
OTRA_PERSONA = "ZAMBRANO VERA LUISA"
PALABRAS_PERSONALES = ("PEREZ", "GOMEZ", "JUAN", "CARLOS", "ZAMBRANO", "VERA", "LUISA", "1700000001")


@unittest.skipUnless(shutil.which("pdftotext"), "requiere pdftotext (Poppler)")
class GeneracionConValidacion(unittest.TestCase):
    def setUp(self):
        self.dir = Path(tempfile.mkdtemp(prefix="prueba_nombre_"))
        self.addCleanup(shutil.rmtree, self.dir, ignore_errors=True)
        self.final = self.dir / "CC_02.pdf"
        self.eventos: list[tuple[str, dict]] = []
        self.llamadas = 0
        self.reinicios = 0
        parche = mock.patch.object(cobertura_pdf._PDF_ORIGINAL_WORKER, "reiniciar", side_effect=self._reinicio)
        parche.start()
        self.addCleanup(parche.stop)
        parche = mock.patch.object(cobertura_pdf, "_modo_pdf_persistente_activo", return_value=True)
        parche.start()
        self.addCleanup(parche.stop)

    def _reinicio(self):
        self.reinicios += 1

    def _generar(self, nombres_por_intento, *, referencia=REFERENCIA, cfg=None, falla=False, con_json=False, sin_servicio=False):
        """nombres_por_intento: el nombre que 'devuelve el portal' en cada consulta sucesiva."""

        def generador_simulado(**kw):
            self.llamadas += 1
            if falla:
                return {"ok": False, "error": "Timeout generando cobertura", "returncode": -1, "attempts": 3, "stdout": "", "stderr": ""}
            nombre = nombres_por_intento[min(self.llamadas, len(nombres_por_intento)) - 1]
            destino = kw["output_dir"] / f"{kw['output_name']}.pdf"
            self.assertEqual(destino, kw["expected_pdf_path"])
            self.assertNotEqual(destino, self.final, "el generador nunca debe escribir en la ruta definitiva")
            crear_pdf(destino, cobertura(nombre) + (["IESS Servicio no disponible servicio no disponible"] if sin_servicio else []))
            if con_json:
                destino.with_suffix(".json").write_text("{}", encoding="utf-8")
            return {"ok": True, "returncode": 0, "attempts": 1, "stdout": "", "stderr": "", "cmd": "node simulado"}

        with mock.patch.object(cobertura_pdf, "_run_node_pdf_generator", side_effect=generador_simulado):
            return cobertura_pdf._generar_pdf_validando_nombre(
                node_project_dir=self.dir,
                cedula="1700000001",
                fecha_pdf="2026-11-08",
                output_dir=self.dir,
                output_name="CC_02",
                single_timeout_seconds=5,
                max_retries=3,
                delay_seconds=0,
                expected_pdf_path=self.final,
                referencia=referencia,
                cfg_nombre=cfg or ConfigNombres(),
                registrar=lambda evento, datos: self.eventos.append((evento, datos)),
            )

    def _archivos(self):
        return sorted(p.name for p in self.dir.iterdir())

    def _nombres_de_eventos(self):
        return [e for e, _ in self.eventos]

    def test_nombre_coincide(self):
        r = self._generar(["PEREZ GOMEZ JUAN CARLOS"])
        self.assertTrue(r["ok"])
        self.assertEqual(self._archivos(), ["CC_02.pdf"])
        self.assertEqual((self.llamadas, self.reinicios, self.eventos), (1, 0, []))

    def test_orden_invertido_tildes_y_enie(self):
        ref = Referencia.de_pacientes("MUÑOZ", "PEÑA", "MARÍA", "JOSÉ")
        r = self._generar(["MARIA JOSE MUNOZ PENA"], referencia=ref)
        self.assertTrue(r["ok"])
        self.assertEqual(r["validacion_nombre"]["nombre_puntaje"], 1.0)
        self.assertEqual(self._archivos(), ["CC_02.pdf"])

    def test_tildes_impresas_en_el_pdf(self):
        ref = Referencia.de_pacientes("MUNOZ", "PENA", "MARIA", "JOSE")
        r = self._generar(["MUÑOZ PEÑA MARÍA JOSÉ"], referencia=ref)
        self.assertEqual(r["validacion_nombre"]["nombre_puntaje"], 1.0)

    def test_segundo_nombre_ausente(self):
        r = self._generar(["PEREZ GOMEZ JUAN"])
        self.assertTrue(r["ok"])
        self.assertEqual(self._archivos(), ["CC_02.pdf"])

    def test_no_coincide_nunca(self):
        r = self._generar([OTRA_PERSONA])
        self.assertFalse(r["ok"])
        self.assertEqual(r["categoria"], cobertura_pdf.CATEGORIA_NOMBRE_NO_COINCIDE)
        self.assertEqual(self._archivos(), [], "no debe quedar ningún PDF, ni definitivo ni provisional")
        self.assertEqual(self.llamadas, 4)  # 1 consulta + 3 reintentos
        self.assertEqual(self.reinicios, 3)
        self.assertEqual(self._nombres_de_eventos(), ["PDF_NOMBRE_NO_COINCIDE"] * 4)
        self.assertEqual([d["intento"] for _, d in self.eventos], [1, 2, 3, 4])
        self.assertTrue(all(d["nombre_puntaje"] == 0.0 and d["umbral"] == 0.80 for _, d in self.eventos))
        diag = cobertura_pdf._diagnosticar_fallo_pdf(r, self.final, "1700000001", "2026-11-08")
        self.assertEqual(diag["categoria"], "NOMBRE_NO_COINCIDE")

    def test_no_coincide_y_al_reintentar_si(self):
        r = self._generar([OTRA_PERSONA, "PEREZ GOMEZ JUAN CARLOS"])
        self.assertTrue(r["ok"])
        self.assertEqual(self._archivos(), ["CC_02.pdf"])
        self.assertEqual((self.llamadas, self.reinicios), (2, 1))
        self.assertEqual(self._nombres_de_eventos(), ["PDF_NOMBRE_NO_COINCIDE", "PDF_NOMBRE_COINCIDE_TRAS_REINTENTO"])
        self.assertEqual(validacion_nombre.nombre_en_pdf(self.final), "PEREZ GOMEZ JUAN CARLOS")

    def test_reintentos_configurables(self):
        r = self._generar([OTRA_PERSONA], cfg=ConfigNombres(reintentos=0))
        self.assertFalse(r["ok"])
        self.assertEqual((self.llamadas, self.reinicios), (1, 0))

    def test_umbral_configurable(self):
        # 0,88: se acepta con el umbral 0,80 (y se registra como zona de revisión) y se rechaza con 0,90.
        r = self._generar(["PEREZ ANDRADE JUAN ESTEBAN"])
        self.assertTrue(r["ok"])
        self.assertEqual(self._nombres_de_eventos(), ["PDF_NOMBRE_ZONA_REVISAR"])
        self.final.unlink()
        self.llamadas = 0
        r = self._generar(["PEREZ ANDRADE JUAN ESTEBAN"], cfg=ConfigNombres(umbral_aceptar=0.90, reintentos=1))
        self.assertFalse(r["ok"])
        self.assertEqual(self._archivos(), [])

    def test_sin_referencia_se_acepta_y_se_registra(self):
        r = self._generar([OTRA_PERSONA], referencia=None)
        self.assertTrue(r["ok"])
        self.assertEqual(self._archivos(), ["CC_02.pdf"])
        self.assertEqual(self._nombres_de_eventos(), ["PDF_NOMBRE_SIN_VALIDAR"])
        self.assertEqual(self.eventos[0][1]["nombre_resultado"], "SIN_REFERENCIA")

    def test_pdf_sin_nombre_se_acepta_y_se_registra(self):
        r = self._generar([None])
        self.assertTrue(r["ok"])
        self.assertEqual(self._archivos(), ["CC_02.pdf"])
        self.assertEqual(self._nombres_de_eventos(), ["PDF_NOMBRE_SIN_VALIDAR"])
        self.assertEqual(self.eventos[0][1]["nombre_resultado"], "SIN_NOMBRE_PDF")

    def test_servicio_no_disponible_no_se_guarda(self):
        # El portal no pudo consultar a una institución: el PDF sale sin nombre y con esa fila caída.
        r = self._generar([None], sin_servicio=True)
        self.assertFalse(r["ok"])
        self.assertEqual(r["categoria"], cobertura_pdf.CATEGORIA_SERVICIO_NO_DISPONIBLE)
        self.assertIn("servicio no disponible", r["error"])
        self.assertEqual(self._archivos(), [])
        self.assertEqual((self.llamadas, self.reinicios), (1, 0))  # no reintenta enseguida
        self.assertEqual(self._nombres_de_eventos(), ["PDF_SERVICIO_NO_DISPONIBLE"])
        d = cobertura_pdf._diagnosticar_fallo_pdf(result_node=r, pdf_path=self.final, cedula="1700000001", fecha="2026-11-08")
        self.assertEqual(d["categoria"], cobertura_pdf.CATEGORIA_SERVICIO_NO_DISPONIBLE)

    def test_servicio_no_disponible_aunque_traiga_nombre(self):
        r = self._generar(["PEREZ GOMEZ JUAN CARLOS"], sin_servicio=True)
        self.assertFalse(r["ok"])
        self.assertEqual(self._archivos(), [])

    def test_fallo_del_generador_sigue_el_flujo_de_siempre(self):
        r = self._generar([], falla=True)
        self.assertFalse(r["ok"])
        self.assertNotIn("categoria", r)
        self.assertEqual((self.llamadas, self.eventos, self._archivos()), (1, [], []))

    def test_json_acompanante_se_mueve_con_el_pdf(self):
        self._generar(["PEREZ GOMEZ JUAN CARLOS"], con_json=True)
        self.assertEqual(self._archivos(), ["CC_02.json", "CC_02.pdf"])

    def test_provisional_viejo_no_se_reutiliza(self):
        crear_pdf(self.dir / "SINVALIDAR_CC_02.pdf", cobertura("PEREZ GOMEZ JUAN CARLOS"))
        r = self._generar([], falla=True)
        self.assertFalse(r["ok"])
        self.assertEqual(self._archivos(), [])

    def test_provisional_no_cuenta_como_cc(self):
        self.assertIsNone(cobertura_pdf.PDF_CC_REGEX.fullmatch("SINVALIDAR_CC_02.pdf"))

    def test_validacion_desactivada(self):
        llamadas = []
        with mock.patch.object(cobertura_pdf, "_run_node_pdf_generator", side_effect=lambda **kw: llamadas.append(kw) or {"ok": True}):
            cobertura_pdf._generar_pdf_validando_nombre(
                node_project_dir=self.dir, cedula="1700000001", fecha_pdf="2026-11-08", output_dir=self.dir,
                output_name="CC_02", single_timeout_seconds=5, max_retries=3, delay_seconds=0,
                expected_pdf_path=self.final, referencia=REFERENCIA, cfg_nombre=ConfigNombres(activa=False),
            )
        self.assertEqual(llamadas[0]["output_name"], "CC_02")
        self.assertEqual(llamadas[0]["expected_pdf_path"], self.final)

    def test_eventos_y_errores_sin_datos_personales(self):
        r = self._generar([OTRA_PERSONA])
        texto = repr(self.eventos) + repr(r)
        for palabra in PALABRAS_PERSONALES:
            self.assertNotIn(palabra, texto)

    def test_error_de_oracle_al_buscar_referencias(self):
        eventos = []
        with mock.patch.object(validacion_nombre, "obtener_referencias", side_effect=RuntimeError("ORA-00942 1700000001")):
            refs = cobertura_pdf._referencias_nombre("u", "p", ["1700000001"], "1", lambda e, d: eventos.append((e, d)))
        self.assertEqual(refs, {})
        self.assertEqual(eventos, [("PDF_NOMBRE_REFERENCIA_ERROR", {"error_type": "RuntimeError", "personas": 1})])


if __name__ == "__main__":
    unittest.main()
