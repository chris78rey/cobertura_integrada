"""Crea PDFs mínimos con texto ficticio para las pruebas (sin dependencias)."""

from pathlib import Path


def crear_pdf(ruta: Path, lineas: list[str], como_portal: bool = False) -> Path:
    def esc(t: str) -> bytes:
        return t.encode("cp1252").replace(b"\\", b"\\\\").replace(b"(", b"\\(").replace(b")", b"\\)")

    contenido = b"BT /F1 11 Tf 50 780 Td 16 TL\n" + b"".join(b"(" + esc(l) + b") Tj T*\n" for l in lineas) + b"ET\n"
    objetos = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length %d >>\nstream\n" % len(contenido) + contenido + b"endstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>",
    ]
    salida = bytearray(b"%PDF-1.4\n")
    if como_portal:
        # Lo que miran los generadores sin interpretar el PDF: productor react-pdf, 3 imágenes y más de 1000 bytes.
        salida += b"% react-pdf /Subtype /Image /Subtype /Image /Subtype /Image\n" + b"% " + b"x" * 1000 + b"\n"
    posiciones = []
    for i, obj in enumerate(objetos, start=1):
        posiciones.append(len(salida))
        salida += b"%d 0 obj\n" % i + obj + b"\nendobj\n"
    xref = len(salida)
    salida += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objetos) + 1)
    for pos in posiciones:
        salida += b"%010d 00000 n \n" % pos
    salida += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objetos) + 1, xref)
    ruta.write_bytes(bytes(salida))
    return ruta


def cobertura(nombre: str | None, cedula: str = "1700000001") -> list[str]:
    """Líneas de una cobertura en el formato del portal; nombre=None la deja sin nombre."""
    lineas = ["RED PÚBLICA INTEGRAL DE SALUD", "CONSULTA DE COBERTURA DE SALUD"]
    if nombre:
        lineas.append(nombre)
    lineas += [
        f"Número de documento de Identificación: {cedula}",
        "IESS, ISSFA, ISSPOL",
        "Fecha de Cobertura de Seguro de Salud: 08 November 2026",
        "Fecha de consulta: 2026-12-01 04:11",
    ]
    return lineas
