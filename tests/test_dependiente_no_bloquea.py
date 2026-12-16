"""Regla: cuándo la falla de la cobertura de un dependiente deja marcar el trámite como hecho."""
import unittest
from unittest import mock

from src import cobertura_pdf as cp


class DependienteNoBloquea(unittest.TestCase):
    def _con_fallos(self, n):
        return mock.patch("src.auto_resume_state.obtener_fallos_tramite", return_value=n)

    def test_falla_temporal_bloquea_en_los_primeros_intentos(self):
        detalle = {"categoria": "TIMEOUT", "error_tecnico": "locator.waitFor: Timeout 30000ms exceeded."}
        for previos in (0, 1):
            with self._con_fallos(previos):
                self.assertFalse(cp._dependiente_no_bloquea("1", detalle))

    def test_al_tercer_intento_se_acepta_sin_la_cobertura(self):
        detalle = {"categoria": "TIMEOUT", "error_tecnico": "timeout"}
        with self._con_fallos(2):
            self.assertTrue(cp._dependiente_no_bloquea("1", detalle))

    def test_servicio_no_disponible_bloquea(self):
        detalle = {"categoria": "SERVICIO_NO_DISPONIBLE", "error_tecnico": "servicio no disponible"}
        with self._con_fallos(0):
            self.assertFalse(cp._dependiente_no_bloquea("1", detalle))

    def test_dato_malo_no_bloquea_nunca(self):
        for detalle in (
            {"categoria": "CEDULA_INVALIDA", "error_tecnico": "La cédula debe tener 10 dígitos."},
            {"categoria": "PDF_NO_CREADO", "error_tecnico": "No esta correcto el número de identificación o falta algún número."},
        ):
            with self._con_fallos(0):
                self.assertTrue(cp._dependiente_no_bloquea("1", detalle))

    def test_si_no_se_puede_leer_el_contador_se_mantiene_lo_anterior(self):
        with mock.patch("src.auto_resume_state.obtener_fallos_tramite", side_effect=OSError("sin base")):
            self.assertTrue(cp._dependiente_no_bloquea("1", {"categoria": "TIMEOUT"}))


if __name__ == "__main__":
    unittest.main()


class CaidaDelPortal(unittest.TestCase):
    def test_fallas_que_son_del_portal(self):
        for cat in ("TIMEOUT", "RED_PORTAL", "PORTAL_503", "PORTAL_LIMITO_CONSULTA", "SERVICIO_NO_DISPONIBLE"):
            self.assertTrue(cp._es_falla_de_portal({"categoria": cat}), cat)

    def test_fallas_que_no_son_del_portal(self):
        for cat in ("NOMBRE_NO_COINCIDE", "CEDULA_INVALIDA", "PERMISOS", "PDF_NO_CREADO", "ERROR_DESCONOCIDO", ""):
            self.assertFalse(cp._es_falla_de_portal({"categoria": cat}), cat)

    def test_valores_por_defecto(self):
        self.assertEqual(cp.PORTAL_CAIDO_RACHA, 5)
        self.assertEqual(cp.PORTAL_CAIDO_PAUSA, 300)
