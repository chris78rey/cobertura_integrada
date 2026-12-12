#!/bin/sh
# Intérprete "python" para las pruebas de reparar_cc_portal.js: validador real + Oracle simulado.
cd "$(dirname "$0")/.." && exec "${PYTHON_REAL:-python3}" -m tests.validador_con_oracle_simulado "$@"
