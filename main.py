import os
import time
import requests
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, as_completed
from lxml import etree
from supabase import create_client

# ======================================================
# CONFIGURACIÓN GENERAL
# ======================================================

BATCH_SIZE = 1000          # CFDIs por ciclo
SAT_WORKERS = 5           # Hilos concurrentes al SAT
CICLO_SLEEP = 2           # Pausa entre ciclos (segundos)
SAT_TIMEOUT = 15

# ======================================================
# CONFIGURACIÓN SAT
# ======================================================

SAT_URL = "https://consultaqr.facturaelectronica.sat.gob.mx/ConsultaCFDIService.svc"

_session = requests.Session()
_session.headers.update({
    "Content-Type": "text/xml; charset=utf-8",
    "SOAPAction": "http://tempuri.org/IConsultaCFDIService/Consulta"
})


def _formatear_total(total):
    return str(
        Decimal(total)
        .quantize(Decimal("0.000000"), rounding=ROUND_HALF_UP)
    )


def _construir_soap(uuid, rfc_emisor, rfc_receptor, total):
    return f"""<?xml version="1.0" encoding="utf-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"
                  xmlns:tem="http://tempuri.org/">
  <soapenv:Header/>
  <soapenv:Body>
    <tem:Consulta>
      <tem:expresionImpresa><![CDATA[
        ?re={rfc_emisor}&rr={rfc_receptor}&tt={_formatear_total(total)}&id={uuid}
      ]]></tem:expresionImpresa>
    </tem:Consulta>
  </soapenv:Body>
</soapenv:Envelope>"""


def _normalizar_estado(texto: str) -> str:
    t = (texto or "").upper()
    if "VIGENTE" in t:
        return "VIGENTE"
    if "CANCELADO" in t:
        return "CANCELADO"
    if "NO ENCONTRADO" in t:
        return "NO_ENCONTRADO"
    return "DESCONOCIDO"


def consultar_estado_sat(uuid, rfc_emisor, rfc_receptor, total):
    soap = _construir_soap(uuid, rfc_emisor, rfc_receptor, total)

    try:
        r = _session.post(
            SAT_URL,
            data=soap.encode("utf-8"),
            timeout=SAT_TIMEOUT
        )
    except Exception:
        return "ERROR_HTTP"

    if r.status_code != 200:
        return "ERROR_HTTP"

    try:
        root = etree.fromstring(r.content)
        estado = root.xpath("//*[local-name()='Estado']")
        if estado and estado[0].text:
            return _normalizar_estado(estado[0].text)
        return _normalizar_estado(r.text)
    except Exception:
        return "ERROR_PARSE"


# ======================================================
# CONFIGURACIÓN SUPABASE
# ======================================================
SUPABASE_URL = os.environ["SUPABASE_URL"]
SUPABASE_KEY = os.environ["SUPABASE_KEY"]

supabase = create_client(SUPABASE_URL, SUPABASE_KEY)

# ======================================================
# BASE DE DATOS
# ======================================================

def obtener_cfdis_pendientes(limit=BATCH_SIZE):
    """
    Se asume que esta función SQL ya existe y usa SKIP LOCKED
    para permitir múltiples workers en paralelo.
    """
    r = supabase.rpc(
        "obtener_cfdis_pendientes_sat",
        {"limite": limit}
    ).execute()

    return r.data or []


def actualizar_estados_batch(updates):
    if not updates:
        return

    supabase.rpc(
        "actualizar_estatus_sat_batch",
        {"payload": updates}
    ).execute()


# ======================================================
# PROCESAMIENTO PARALELO
# ======================================================

def procesar_lote(cfdis):
    now = datetime.now(timezone.utc).isoformat()
    results = []

    def worker(c):
        estado = consultar_estado_sat(
            c["uuid"],
            c["rfc_emisor"],
            c["rfc_receptor"],
            c["total"]
        )

        return {
            "uuid": c["uuid"],
            "estatus_sat": estado,
            "estatus_sat_raw": estado,
            "fecha_validacion_sat": now
        }

    with ThreadPoolExecutor(max_workers=SAT_WORKERS) as executor:
        futures = [executor.submit(worker, c) for c in cfdis]

        for f in as_completed(futures):
            results.append(f.result())

    return results


# ======================================================
# WORKER PRINCIPAL
# ======================================================

def worker_sat():
    print("▶ Worker SAT iniciado")

    while True:
        cfdis = obtener_cfdis_pendientes(BATCH_SIZE)

        if not cfdis:
            print("✔ Sin CFDIs pendientes. Esperando...")
            time.sleep(10)
            continue

        print(f"▶ Procesando lote: {len(cfdis)} CFDIs")

        updates = procesar_lote(cfdis)
        actualizar_estados_batch(updates)

        print(f"✔ Lote actualizado: {len(updates)} CFDIs")

        time.sleep(CICLO_SLEEP)


# ======================================================
# ENTRYPOINT
# ======================================================

if __name__ == "__main__":
    worker_sat()
