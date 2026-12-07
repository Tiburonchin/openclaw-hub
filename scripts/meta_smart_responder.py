#!/usr/bin/env python3
"""Motor Inteligente de Atención al Cliente y Detección de Programas — Posgrado UNAC (OpenClaw).

Analiza el mensaje de cada interesado en Meta Business Suite, detecta:
1. Si pregunta por un programa específico (ej. Maestría en Didáctica de la Física y Matemática,
   Especialidad en Política y Gestión de la Salud, Maestrías en Sistemas/Ciberseguridad/IA,
   Recursos Humanos / Desarrollo Humano, etc.).
2. Si pregunta por un tipo de programa (Maestría, Doctorado, Segunda Especialidad) o costos/requisitos.
3. Si es un saludo inicial ("Holi", GIF, o solo recibió bienvenida automática de Meta).
4. Si es SPAM / Phishing (para bloquearlo automáticamente).

Para cada contacto genera 3 estilos distintos de respuesta fluida de atención al cliente,
divididos en 2 a 4 mensajes cortos (para enviar con pausas humanas de 1-5s en meta_human_send.py)
y deriva siempre a la página oficial https://posgradounac.edu.pe/programas/programas.php.
"""

from __future__ import annotations
import os

import argparse
import datetime as dt
import json
import pathlib
import random
import re
import subprocess
import sys
import unicodedata

import hub_core as hc
from hub_core import cqrs_fast_report, enqueue_job, rag_lookup_fts5

HUB = pathlib.Path(os.environ.get("OPENCLAW_HUB_DIR", str(pathlib.Path(__file__).resolve().parent.parent)))
CATALOG_PATH = HUB / "config" / "catalogo_programas_web.json"
MEM_PATH = HUB / "memorias" / "leads_memoria.json"
SEND_SCRIPT = HUB / "scripts" / "meta_human_send.py"
LIMA_TZ = hc.LIMA_TZ

SPAM_PATTERNS = (
    "verificacion-de-cuenta",
    "badge-azul",
    "ln.run/",
    "meta-support",
    "business-verify",
    "account-restricted",
)


def load_catalog() -> dict:
    return json.loads(CATALOG_PATH.read_text(encoding="utf-8"))


def first_name(full_name: str) -> str:
    tokens = (full_name or "").strip().split()
    if not tokens:
        return ""
    clean = re.sub(r"[^\wáéíóúñÁÉÍÓÚÑ]", "", tokens[0])
    return clean.capitalize() if clean else ""


def _norm_ascii(text: str) -> str:
    """Normaliza minúsculas, elimina tildes y corrige typos frecuentes ('ingeneria' -> 'ingenieria')."""
    nfd = unicodedata.normalize("NFD", (text or "").lower().strip())
    s = "".join(ch for ch in nfd if unicodedata.category(ch) != "Mn")
    s = re.sub(r"\bingeneri?a\b", "ingenieria", s)
    s = re.sub(r"\bmaestra\b", "maestria", s)
    return re.sub(r"\s+", " ", s).strip()


def detect_program_and_intent(message: str, catalog: dict) -> dict:
    low = (message or "").lower().strip()
    low_ascii = _norm_ascii(message)
    # Evitar falsos positivos: "en físico" / "título físico" / "copia física" se refiere a formato impreso, no a Física/Educación Física
    low_for_prog = re.sub(r"\b(en\s+fisic[oa]|titulo\s+fisic[oa]|diploma\s+fisic[oa]|copia\s+fisic[oa]|formato\s+fisic[oa])\b", " ", low_ascii)

    # 1. Check Spam / Phishing
    if any(sp in low for sp in SPAM_PATTERNS):
        return {
            "categoria": "SPAM_PHISHING",
            "tipo_programa": "Ninguno (Spam bloqueado)",
            "programa_detectado": "Enlace sospechoso / Spam",
            "facultad": "-",
            "derecho_inscripcion": "-",
            "requisito": "-",
            "url_derivacion": "-",
            "url_secundaria": "-",
        }

    # 1.5. Check Graduate / Degree / Physical Diploma Inquiry (NO es admisión ni inscripción)
    is_graduate_title = bool(re.search(
        r"\b(egresad[oa]s?|obtener\s+mi\s+t[ií]tulo|sacar\s+mi\s+t[ií]tulo|t[ií]tulo\s+de\s+la\s+especialidad|t[ií]tulo.*f[ií]sic[oa]|diploma\s+f[ií]sic[oa]|grados\s+y\s+t[ií]tulos|constancia\s+de\s+egresad[oa]|sustentaci[oó]n|expedito)\b",
        low,
    ))

    # 2. Check specific program matches from catalogo_programas_web.json (insensible a tildes y typos)
    best_match = None
    best_score = 0
    for item in catalog.get("programas_destacados_y_mapeo", []):
        score = 0
        for kw in item.get("keywords", []):
            kw_norm = _norm_ascii(kw)
            if kw_norm and kw_norm in low_for_prog:
                # Dar mayor peso a frases específicas multi-palabra
                score += 4 if " " in kw_norm else (2 if len(kw_norm) > 6 else 1)
        if score > best_score:
            best_score = score
            best_match = item

    urls = catalog["urls_oficiales"]
    adm_map = catalog["admision_por_tipo"]

    if is_graduate_title:
        prog_name = best_match["nombre"] if best_match else "su programa de posgrado / segunda especialidad"
        if "emergencia" in low or "desastres" in low:
            prog_name = "Segunda Especialidad en Enfermería en Emergencias y Desastres"
        fac_name = best_match["facultad"] if best_match else "la Unidad de Posgrado de su Facultad"
        fac_sigla = best_match["facultad_sigla"] if best_match else ("FCS" if ("emergencia" in low or "desastres" in low) else "EPG-UNAC")
        rag_extra = rag_lookup_fts5(message, limit=3)
        return {
            "categoria": "TRAMITE_EGRESADO_TITULO",
            "id_mapeo": "tramite_egresado_titulo",
            "tipo_programa": "Trámite de Titulación / Diploma (Egresado)",
            "programa_detectado": prog_name,
            "facultad": fac_name,
            "facultad_sigla": fac_sigla,
            "derecho_inscripcion": "No aplica (trámite de egresado/titulación, no admisión)",
            "requisito": "Trámite gestionado en Grados y Títulos / Unidad de Posgrado de la Facultad",
            "url_derivacion": urls["catalogo_programas"],
            "url_secundaria": urls["proceso_admision"],
            "nota_asesor": "El usuario YA es egresado y consulta requisitos para obtener su título/diploma en físico. NO dar costos ni requisitos de admisión/inscripción.",
            "rag_nivel2_chunks": rag_extra.get("chunks", []),
            "rag_cache_hit": rag_extra.get("cache_hit", False),
        }

    if best_match and best_score > 0:
        tipo = best_match["tipo"]
        programa_nombre = best_match["nombre"]
        if "doctorado" in low and tipo != "Doctorado":
            tipo = "Doctorado"
            doc_parts = [p.strip() for p in programa_nombre.split("/") if "doctorado" in p.lower()]
            if doc_parts:
                programa_nombre = " / ".join(doc_parts)
        elif ("segunda especialidad" in low or "especialidad" in low) and tipo != "Segunda Especialidad":
            tipo = "Segunda Especialidad"
        adm = adm_map.get(tipo, adm_map["Maestría"])
        return {
            "categoria": "PROGRAMA_ESPECIFICO",
            "id_mapeo": best_match["id"],
            "tipo_programa": tipo,
            "programa_detectado": programa_nombre,
            "facultad": best_match["facultad"],
            "facultad_sigla": best_match["facultad_sigla"],
            "programas_relacionados": best_match.get("programas_relacionados", []),
            "derecho_inscripcion": adm["derecho_inscripcion"],
            "requisito": adm["requisito_principal"],
            "url_derivacion": urls["catalogo_programas"],
            "url_secundaria": urls["inscripcion_en_linea"],
            "nota_asesor": best_match.get("nota_asesor", ""),
        }

    # 2.5. Detección estricta de facultades/áreas NO ofrecidas por la UNAC (anti-alucinación, ANTES de tipo general)
    non_offered_areas = [
        (r"\b(derecho|abogac[ií]a|jur[ií]dic[oa]|leyes|penal|civil|constitucional)\b", "Derecho"),
        (r"\b(medicina\s+humana|m[ée]dico\s+cirujano)\b", "Medicina Humana"),
        (r"\b(psicolog[ií]a|psicol[óo]gic[oa])\b", "Psicología"),
        (r"\b(arquitectura|urbanismo)\b", "Arquitectura"),
        (r"\b(odontolog[ií]a|estomatolog[ií]a)\b", "Odontología"),
        (r"\b(veterinaria|zootecnia)\b", "Medicina Veterinaria"),
        (r"\b(obstetricia)\b", "Obstetricia"),
        (r"\b(farmacia|bioqu[ií]mica)\b", "Farmacia y Bioquímica"),
        (r"\b(nutrici[óo]n)\b", "Nutrición"),
        (r"\b(trabajo\s+social)\b", "Trabajo Social"),
        (r"\b(comunicaci[óo]n\s+social|periodismo)\b", "Ciencias de la Comunicación"),
        (r"\b(turismo|hoteler[ií]a|gastronom[ií]a)\b", "Turismo y Hotelería"),
    ]
    for pat, area_label in non_offered_areas:
        if re.search(pat, low):
            return {
                "categoria": "AREA_NO_OFRECIDA",
                "id_mapeo": f"no_ofrecida_{area_label.lower().replace(' ', '_')}",
                "area_consultada": area_label,
                "tipo_programa": "Área no ofrecida por la UNAC",
                "programa_detectado": f"No contamos con Facultad ni programas en {area_label}",
                "facultad": "Escuela de Posgrado UNAC (Ingenierías, Salud/Enfermería, Ciencias Administrativas, Contables, Económicas y Educación)",
                "facultad_sigla": "EPG-UNAC",
                "url_derivacion": urls["catalogo_programas"],
            }

    # 2.6. Consulta específica de modalidad (a distancia / virtual / presencial / semipresencial)
    if re.search(r"\b(a\s+distancia|virtual(es)?|online|en\s+l[ií]nea|remoto|presencial(es)?|semipresencial(es)?|modalidad)\b", low):
        return {
            "categoria": "MODALIDAD_CONSULTA",
            "id_mapeo": "modalidad_presencial",
            "tipo_programa": "Modalidad de Estudios Posgrado UNAC",
            "programa_detectado": "Modalidad presencial en las sedes de la Universidad Nacional del Callao",
            "facultad": "Escuela de Posgrado UNAC",
            "facultad_sigla": "EPG-UNAC",
            "modalidad": "Presencial",
            "url_derivacion": urls["catalogo_programas"],
            "nota_asesor": "El usuario consulta si los programas son a distancia/virtuales o presenciales. Responder directamente que los programas de posgrado UNAC se imparten de manera presencial en sus sedes, enviar el catálogo en enlace solitario y preguntar qué área le interesa.",
        }

    # 3. Check general program type (Doctorado / Especialidad / Maestría / Costos)
    if "doctorado" in low:
        adm = adm_map["Doctorado"]
        return {
            "categoria": "TIPO_PROGRAMA",
            "id_mapeo": "general_doctorados",
            "tipo_programa": "Doctorado",
            "programa_detectado": "12 Programas de Doctorado UNAC (Administración, Ciencias Contables, Salud Pública, Ciencias de la Salud, Enfermería, Educación, Ing. de Sistemas, Ing. Industrial, Ing. Eléctrica, Ing. de Alimentos, Acuícola)",
            "facultad": "Todas las Unidades de Posgrado UNAC",
            "facultad_sigla": "EPG-UNAC",
            "derecho_inscripcion": adm["derecho_inscripcion"],
            "requisito": adm["requisito_principal"],
            "url_derivacion": urls["catalogo_programas"],
            "url_secundaria": urls["requisitos_y_costos"],
        }

    if "especialidad" in low or "segunda especialidad" in low:
        adm = adm_map["Segunda Especialidad"]
        return {
            "categoria": "TIPO_PROGRAMA",
            "id_mapeo": "general_especialidades",
            "tipo_programa": "Segunda Especialidad",
            "programa_detectado": "17 Programas de Segunda Especialidad Profesional (16 en Enfermería y Salud FCS + 1 en Educación Física FCED)",
            "facultad": "Facultad de Ciencias de la Salud (FCS) y FCED",
            "facultad_sigla": "FCS / FCED",
            "derecho_inscripcion": adm["derecho_inscripcion"],
            "requisito": adm["requisito_principal"],
            "url_derivacion": urls["catalogo_programas"],
            "url_secundaria": urls["inscripcion_en_linea"],
        }

    if "maestr" in low:
        adm = adm_map["Maestría"]
        return {
            "categoria": "TIPO_PROGRAMA",
            "id_mapeo": "general_maestrias",
            "tipo_programa": "Maestría",
            "programa_detectado": "39 Programas de Maestría en las 12 Facultades de la UNAC",
            "facultad": "Todas las Unidades de Posgrado UNAC",
            "facultad_sigla": "EPG-UNAC",
            "derecho_inscripcion": adm["derecho_inscripcion"],
            "requisito": adm["requisito_principal"],
            "url_derivacion": urls["catalogo_programas"],
            "url_secundaria": urls["requisitos_y_costos"],
        }

    if any(k in low for k in ("inicio", "inicia", "empieza", "comienza", "cronograma", "calendario", "fecha", "cuando", "cuándo", "postula")):
        crono = catalog.get("cronograma_2026_b", {})
        asks_cost = any(k in low for k in ("costo", "precio", "cuánto", "cuanto", "pago", "mensualidad", "inversi"))
        nota = (
            "Responder en orden y sin evadir ningún punto: "
            + ("(1) Costos de inscripción: Maestría S/. 200.00, Doctorado S/. 250.00, Segunda Especialidad S/. 120.00 (Scotiabank Cta. 000-3747-336) con enlace de costos; " if asks_cost else "")
            + "(2) Postulación en línea abierta del 01 de junio al 10 de agosto de 2026 (ya puede postular ahora mismo) e inicio de clases 01 de septiembre de 2026 (evaluación 19-20 ago, resultados 21 ago, matrícula 24-26 ago), con enlace de inscripción y cronograma."
        )
        return {
            "categoria": "CRONOGRAMA_Y_COSTOS" if asks_cost else "CRONOGRAMA_E_INICIO",
            "id_mapeo": "cronograma_costos_2026_b" if asks_cost else "cronograma_2026_b",
            "tipo_programa": "Costos y Cronograma 2026-B" if asks_cost else "Cronograma de Postulación, Admisión e Inicio de Clases 2026-B",
            "programa_detectado": "Costos de Admisión y Calendario Académico 2026-B" if asks_cost else "Proceso de Admisión y Calendario Académico 2026-B",
            "facultad": "Escuela de Posgrado UNAC",
            "facultad_sigla": "EPG-UNAC",
            "derecho_inscripcion": "Maestría: S/. 200.00 | Doctorado: S/. 250.00 | Especialidad: S/. 120.00 (Scotiabank Cta. 000-3747-336)",
            "requisito": "Grado o título registrado en SUNEDU según el programa",
            "cronograma": crono,
            "incluye_costos": asks_cost,
            "url_costos": urls["costos_admision"],
            "url_derivacion": urls.get("cronograma_academico", "https://posgradounac.edu.pe/Admision/cronograma/cronograma.php"),
            "url_secundaria": urls.get("inscripcion_en_linea", "https://posgradounac.edu.pe/INSCRIPCION/"),
            "nota_asesor": nota,
        }

    if any(k in low for k in ("costo", "precio", "inscripci", "cuánto", "cuanto", "pago", "admisi")):
        return {
            "categoria": "COSTOS_Y_ADMISION",
            "id_mapeo": "general_costos",
            "tipo_programa": "Maestría / Doctorado / Segunda Especialidad",
            "programa_detectado": "Tasas de Admisión Posgrado UNAC (Maestría S/. 200 | Doctorado S/. 250 | Especialidad S/. 120)",
            "facultad": "Escuela de Posgrado UNAC",
            "facultad_sigla": "EPG-UNAC",
            "derecho_inscripcion": "Maestría: S/. 200.00 | Doctorado: S/. 250.00 | Especialidad: S/. 120.00 (Scotiabank Cta. 000-3747-336)",
            "requisito": "Bachiller (Maestría), Maestro (Doctorado) o Título Profesional (Especialidad) registrado en SUNEDU",
            "url_derivacion": urls["costos_admision"],
            "url_secundaria": urls["catalogo_programas"],
        }

    # 4. Greeting / Initial contact / Follow-up + Nivel 2 RAG FTS5 (con FAQ Cache semántico)
    rag_extra = rag_lookup_fts5(message, limit=3) if len(low) >= 4 else {"source": "none", "chunks": []}
    return {
        "categoria": "SALUDO_O_EXPLORACION",
        "id_mapeo": "saludo_exploracion",
        "tipo_programa": "Catálogo General (68 Programas: 39 Maestrías, 12 Doctorados y 17 Especialidades)",
        "programa_detectado": "Orientación general y derivación al catálogo web de 68 programas",
        "facultad": "Escuela de Posgrado UNAC (12 Facultades)",
        "facultad_sigla": "EPG-UNAC",
        "derecho_inscripcion": "Maestría S/. 200 | Doctorado S/. 250 | Especialidad S/. 120",
        "requisito": "Grado o título registrado en SUNEDU según el programa",
        "url_derivacion": urls["catalogo_programas"],
        "url_secundaria": urls["proceso_admision"],
        "rag_nivel2_chunks": rag_extra.get("chunks", []),
        "rag_cache_hit": rag_extra.get("cache_hit", False),
    }


def load_official_whatsapp() -> str:
    """Lee el WhatsApp oficial vigente desde config/meta_business.json (fuente única de verdad)."""
    cfg_path = HUB / "config" / "meta_business.json"
    try:
        cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
        nums = [str(n).strip() for n in cfg.get("whatsapp_oficial", []) if str(n).strip()]
        if nums:
            return " / ".join(nums)
    except Exception:
        pass
    return os.environ.get("OFFICIAL_PHONE_DEFAULT", "+51 900 000 000")


def _clean_program_label(tipo: str, programa: str) -> str:
    p = programa.strip()
    # Convertir listas separadas por '/' del catálogo en español natural ("A, B y C")
    if "/" in p:
        items = [x.strip() for x in p.split("/") if x.strip()]
        if len(items) == 2:
            p = f"{items[0]} y {items[1]}"
        elif len(items) > 2:
            p = ", ".join(items[:-1]) + f" y {items[-1]}"
    low_p = p.lower()
    if any(low_p.startswith(pref) for pref in ("doctorado", "maestría", "maestria", "segunda especialidad", "especialidad", "12 ", "17 ", "39 ")):
        return p
    return f"{tipo} en {p}" if tipo and not low_p.startswith(tipo.lower()) else p


def _clean_facultad(facultad: str, sigla: str) -> str:
    f = facultad.strip()
    s = sigla.strip()
    if not s or s.lower() in f.lower():
        return f
    return f"{f} ({s})"


def _get_contact_session_state(lead: dict | None) -> tuple[bool, bool]:
    """Devuelve (is_returning, within_8min_session) usando SQLite/memoria del lead."""
    if not lead:
        return False, False
    resp_prev = str(lead.get("respuesta_enviada", "")).strip()
    is_returning = (
        str(lead.get("primera_vez", "SI")).upper() == "NO"
        or str(lead.get("tipo_contacto", "")).upper() in ("VOLVIO_A_ESCRIBIR", "RESPONDIDO")
        or (resp_prev not in ("", "-"))
    )
    within_8min = False
    m_ts = re.search(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:[+-]\d{2}:\d{2})?)", resp_prev)
    if m_ts:
        try:
            last_dt = dt.datetime.fromisoformat(m_ts.group(1))
            now_dt = dt.datetime.now(last_dt.tzinfo or dt.timezone(dt.timedelta(hours=-5)))
            within_8min = (now_dt - last_dt).total_seconds() <= 480
        except Exception:
            pass
    return is_returning, within_8min


def build_response_variations(
    contact_name: str,
    message: str,
    det: dict,
    is_returning: bool = False,
    within_8min: bool = False,
) -> dict[str, list[str]]:
    """Genera respuestas naturales, formales (usted) y adaptativas (disciplina Impeccable):
    - Sin límite rígido de mensajes: se adapta a la consulta y separa cada enlace en su propia burbuja solitaria.
    - Sesión activa (<8 min): sin saludo repetitivo, directo al punto.
    - Contacto recurrente (>8 min): saludo formal mínimo.
    - Contacto nuevo: saludo formal breve integrado en la respuesta.
    """
    fname = first_name(contact_name)

    if det["categoria"] == "SPAM_PHISHING":
        return {"ignorar_spam": []}

    url_cat = "https://posgradounac.edu.pe/programas/programas.php"
    url_ins = "https://posgradounac.edu.pe/INSCRIPCION/"
    url_cos = "https://posgradounac.edu.pe/Admision/costos/costos_admision.php"
    url_cro = "https://posgradounac.edu.pe/Admision/cronograma/cronograma.php"
    whatsapp = load_official_whatsapp()

    lima_hour = dt.datetime.now(LIMA_TZ).hour
    saludo_hora = "Buenos días" if 5 <= lima_hour < 12 else ("Buenas tardes" if 12 <= lima_hour < 19 else "Buenas noches")
    voc_comma = f", {fname}" if fname else ""
    voc_space = f" {fname}" if fname else ""
    saludo_pref = "" if within_8min else (f"Estimado(a){voc_space}, " if is_returning else f"{saludo_hora}{voc_comma}. ")

    def _safe_lower_first(txt: str) -> str:
        if not txt:
            return txt
        first_tok = txt.split()[0]
        if first_tok.isupper() and len(first_tok) >= 2:
            return txt
        return txt[0].lower() + txt[1:]

    def _greet(text: str) -> str:
        if not saludo_pref:
            return text
        if saludo_pref.endswith(", "):
            return f"{saludo_pref}{_safe_lower_first(text)}"
        return f"{saludo_pref}{text}"

    if det["categoria"] == "MODALIDAD_CONSULTA":
        return {
            "directa_modalidad": [
                _greet("Nuestros programas de posgrado se imparten de manera presencial en las sedes de la Universidad Nacional del Callao."),
                "Puede revisar el catálogo oficial de programas disponibles en el siguiente enlace:",
                url_cat,
                "Si desea información sobre alguna especialidad en particular, indíquenos cuál es de su interés y con gusto le orientamos.",
            ]
        }

    if det["categoria"] == "CRONOGRAMA_Y_COSTOS":
        return {
            "directa_cronograma_y_costos": [
                _greet("El derecho de inscripción es de S/. 200.00 para Maestría, S/. 250.00 para Doctorado y S/. 120.00 para Segunda Especialidad (Scotiabank Cta. 000-3747-336)."),
                "Las inscripciones del proceso 2026-B están abiertas hasta el 10 de agosto y las clases inician el 01 de septiembre de 2026. Puede iniciar su postulación en el siguiente enlace:",
                url_ins,
                "También puede revisar el cronograma completo aquí:",
                url_cro,
                "Si requiere orientación sobre un programa específico, quedamos atentos a su consulta.",
            ]
        }

    if det["categoria"] == "AREA_NO_OFRECIDA":
        area = det.get("area_consultada", "esa especialidad")
        return {
            "directa_no_ofrecida": [
                _greet(f"Actualmente la Escuela de Posgrado de la UNAC no cuenta con facultad ni programas en el área de {area}."),
                "Si desea explorar nuestra oferta académica vigente, puede consultar el catálogo oficial aquí:",
                url_cat,
                "Quedamos a su disposición si alguna otra especialidad resulta de su interés.",
            ]
        }

    tipo = det.get("tipo_programa", "programa de posgrado")
    programa_lbl = _clean_program_label(tipo, det.get("programa_detectado", "nuestros programas de posgrado"))
    facultad_lbl = _clean_facultad(det.get("facultad", "Escuela de Posgrado UNAC"), det.get("facultad_sigla", ""))
    derecho = det.get("derecho_inscripcion", "consultar en la web oficial")
    requisito = det.get("requisito", "grado o título registrado en SUNEDU según el programa")
    asks_cost = any(k in (message or "").lower() for k in ("costo", "precio", "cuanto", "cuánto", "pago", "tasa", "inscripci", "postular", "requisito"))
    asks_modality = bool(re.search(r"\b(virtual|a\s+distancia|online|en\s+l[ií]nea|presencial|semipresencial|modalidad)\b", (message or "").lower()))
    asks_schedule = bool(re.search(r"\b(inicio|cuando\s+empieza|cu[aá]ndo\s+empieza|cronograma|fecha|admisi[oó]n|postulaci[oó]n|postular)\b", (message or "").lower()))
    req_clean = _safe_lower_first(requisito) if requisito else ""

    # Secuencia natural adaptativa: cada enlace sale en su propia burbuja solitaria y luego continúa
    tail_msgs: list[str] = []
    if det["categoria"] == "CRONOGRAMA_E_INICIO":
        core_1 = "Para el proceso 2026-B, la postulación en línea se encuentra abierta del 01 de junio al 10 de agosto y las clases inician el 01 de septiembre de 2026."
        tail_msgs = [
            "Puede consultar el cronograma oficial aquí:",
            url_cro,
            "Si desea iniciar su postulación en línea, ingrese al siguiente enlace:",
            url_ins,
            "Ante cualquier duda sobre requisitos o costos, quedamos atentos.",
        ]
    elif det["categoria"] == "TRAMITE_EGRESADO_TITULO":
        if "unidad de posgrado" in facultad_lbl.lower():
            core_1 = "El trámite de constancia o diploma de egresado se gestiona directamente en la Unidad de Posgrado de su Facultad."
        else:
            core_1 = f"El trámite de constancia o diploma de egresado se gestiona directamente en la Unidad de Posgrado de {facultad_lbl}."
        tail_msgs = [
            f"Para brindarle las indicaciones exactas de su programa, puede escribirnos por WhatsApp al {whatsapp}.",
        ]
    elif det["categoria"] == "PROGRAMA_ESPECIFICO":
        extras: list[str] = []
        if asks_modality:
            extras.append("Se dicta en modalidad presencial en las sedes de la UNAC.")
        if asks_schedule:
            extras.append("Para el proceso 2026-B, las inscripciones van hasta el 10 de agosto y las clases inician el 01 de septiembre.")
        extra_str = (" " + " ".join(extras)) if extras else ""
        if asks_cost:
            core_1 = f"Para {programa_lbl}, el derecho de inscripción es de {derecho} (Scotiabank, Cta. 000-3747-336) y se requiere {req_clean}.{extra_str}"
            tail_msgs = [
                "Puede registrar su postulación en el siguiente enlace:",
                url_ins,
                f"Si desea acompañamiento durante su inscripción, también atendemos por WhatsApp al {whatsapp}.",
            ]
        else:
            core_1 = f"Contamos con {programa_lbl} en {facultad_lbl}.{extra_str}"
            tail_msgs = [
                "Puede revisar el detalle completo en nuestro catálogo oficial:",
                url_cat,
                f"Si desea información sobre costos, requisitos u horarios, indíquenos o escríbanos por WhatsApp al {whatsapp}.",
            ]
    elif det["categoria"] == "COSTOS_Y_ADMISION":
        core_1 = "Las tasas de inscripción son: Maestría S/. 200.00, Doctorado S/. 250.00 y Segunda Especialidad S/. 120.00 (Scotiabank Cta. 000-3747-336)."
        tail_msgs = [
            "Puede revisar el detalle completo de costos aquí:",
            url_cos,
            f"Si ya tiene un programa de interés, indíquenos cuál es o escríbanos por WhatsApp al {whatsapp}.",
        ]
    elif det["categoria"] == "TIPO_PROGRAMA":
        if asks_cost:
            core_1 = f"Ofrecemos {programa_lbl}. El derecho de inscripción es de {derecho} y se requiere {req_clean}."
        else:
            core_1 = f"Contamos con {programa_lbl} en modalidad presencial."
        tail_msgs = [
            "Puede revisar el catálogo oficial en el siguiente enlace:",
            url_cat,
            "Si nos indica su área o especialidad de interés, con gusto le brindamos el detalle exacto.",
        ]
    else:
        core_1 = "La Escuela de Posgrado de la UNAC ofrece 39 Maestrías, 12 Doctorados y 17 Segundas Especialidades en 12 facultades."
        tail_msgs = [
            "Puede explorar todos los programas en nuestro catálogo oficial:",
            url_cat,
            f"Indíquenos qué programa es de su interés para orientarle directamente, o escríbanos al WhatsApp {whatsapp}.",
        ]

    # Construcción natural y formal según sesión activa (cero saludos si <= 8 min) o recurrencia
    if within_8min:
        estilo_1 = [core_1, *tail_msgs]
        estilo_2 = [f"Con respecto a su consulta, {_safe_lower_first(core_1)}", *tail_msgs]
        estilo_3 = [core_1, *(tail_msgs[:-1] if len(tail_msgs) > 1 else tail_msgs)]
    elif is_returning:
        estilo_1 = [f"Estimado(a){voc_space}, {_safe_lower_first(core_1)}", *tail_msgs]
        estilo_2 = [f"{saludo_hora}{voc_comma}. {core_1}", *tail_msgs]
        estilo_3 = [f"Estimado(a){voc_space}, con gusto le informamos que {_safe_lower_first(core_1)}", *tail_msgs]
    else:
        estilo_1 = [f"{saludo_hora}{voc_comma}. {core_1}", *tail_msgs]
        estilo_2 = [f"Estimado(a){voc_space}, gracias por escribir a Posgrado UNAC. {core_1}", *tail_msgs]
        estilo_3 = [f"{saludo_hora}{voc_comma}, le saluda la Escuela de Posgrado UNAC. {core_1}", *tail_msgs]

    return {
        "estilo_1_calido_consultivo": estilo_1,
        "estilo_2_ejecutivo_directo": estilo_2,
        "estilo_3_orientador_academico": estilo_3,
    }


def analyze_all_leads() -> list[dict]:
    catalog = load_catalog()
    mem = json.loads(MEM_PATH.read_text(encoding="utf-8")) if MEM_PATH.exists() else {"leads": []}
    results = []
    for lead in mem.get("leads", []):
        name = lead.get("nombre", "Usuario")
        msg = lead.get("ultimo_mensaje", "")
        # If the last visible message is Meta's auto-greeting ("Tú: Saludos..."), treat as follow-up greeting
        clean_query = "" if msg.startswith("Tú:") else msg
        det = detect_program_and_intent(clean_query, catalog)
        variations = build_response_variations(name, clean_query, det)
        results.append(
            {
                "nombre": name,
                "canal": lead.get("canal", "Messenger"),
                "ref_actual": lead.get("ref_actual", "auto"),
                "tipo_contacto": lead.get("tipo_contacto", "REGISTRADO"),
                "pendiente": lead.get("pendiente", "NO"),
                "ultimo_mensaje": msg,
                "fecha_hilo": lead.get("fecha_hilo", "-"),
                "deteccion": det,
                "respuestas_fluidas": variations,
            }
        )
    return results


def draft_lead_to_outbox(lead: dict, catalog: dict | None = None, style: str = "random") -> dict:
    """Redacta en memoria (sin subprocesos ni browser_lock) y encola en outbox con estado DRAFTED (Arquitectura v4)."""
    from model_router import route_and_generate_reply

    hc.init_db()
    cat = catalog or load_catalog()
    name = str(lead.get("nombre") or "").strip()
    if not name or name == "[new]":
        return {"ok": False, "skipped": True, "reason": "invalid_name"}

    raw_m = str(lead.get("ultimo_mensaje") or "")
    msg = "" if raw_m.startswith("Tú:") else raw_m
    lead_channel = str(lead.get("canal") or "Messenger").strip()
    ref_actual = str(lead.get("ref_actual") or "auto")
    idem_ctx = msg or name
    idem_key = hc.make_idempotency_key("meta_inbox", name, idem_ctx)

    rate_ok, rate_reason = hc.check_meta_rate_limit(name)
    if not rate_ok:
        return {"ok": False, "skipped": True, "contact": name, "reason": f"rate_limited: {rate_reason}"}

    with hc.get_conn() as conn:
        row = conn.execute(
            "SELECT status, attempts FROM outbox WHERE idempotency_key=?", (idem_key,)
        ).fetchone()
        if row and row["status"] in ("SENT", "DRAFTED", "SENDING", "MANUAL_REVIEW", "CANCELLED_ALREADY_SENT"):
            return {"ok": True, "skipped": True, "contact": name, "reason": f"already_{row['status'].lower()}"}
        if row and row["status"] in ("FAILED", "RETRY_WAIT") and int(row["attempts"] or 0) >= 3:
            return {"ok": True, "skipped": True, "contact": name, "reason": "max_attempts_reached"}

    is_returning, within_8min = _get_contact_session_state(lead)
    det = detect_program_and_intent(msg, cat)
    if det["categoria"] == "SPAM_PHISHING":
        return {"ok": False, "skipped": True, "contact": name, "reason": "spam_blocked"}

    variations = build_response_variations(name, msg, det, is_returning=is_returning, within_8min=within_8min)
    style_map = {
        "1": "estilo_1_calido_consultivo",
        "2": "estilo_2_ejecutivo_directo",
        "3": "estilo_3_orientador_academico",
    }
    chosen_key = random.choice(list(style_map.values())) if style == "random" else style_map.get(style, "estilo_2_ejecutivo_directo")
    fallback_msgs = variations.get(chosen_key) or next(iter(variations.values()), [])

    facts = {
        "categoria": det.get("categoria"),
        "programa": _clean_program_label(det.get("tipo_programa", ""), det.get("programa_detectado", "")),
        "facultad": _clean_facultad(det.get("facultad", ""), det.get("facultad_sigla", "")),
        "derecho_inscripcion": det.get("derecho_inscripcion"),
        "cuenta_scotiabank": "000-3747-336",
        "requisito": det.get("requisito"),
        "cronograma": det.get("cronograma", {}),
        "url_catalogo": det.get("url_derivacion"),
        "url_inscripcion": det.get("url_secundaria"),
        "whatsapp_oficial": load_official_whatsapp(),
        "nota_asesor": det.get("nota_asesor", ""),
        "programas_relacionados": det.get("programas_relacionados", []),
        "contexto_web_kb": det.get("rag_nivel2_chunks", []),
    }
    routed = route_and_generate_reply(
        contact_name=name,
        user_message=msg,
        facts=facts,
        fallback_messages=fallback_msgs,
        is_returning=is_returning,
        within_8min=within_8min,
    )
    payload = {
        "contact": name,
        "channel": lead_channel,
        "ref_actual": ref_actual,
        "messages": routed["messages"],
        "context": idem_ctx,
        "agent": routed["agent"],
        "category": routed["category"],
        "model_used": routed["model_used"],
        "estilo": chosen_key,
        "programa": det.get("programa_detectado", ""),
        "tipo_contacto": lead.get("tipo_contacto", "NUEVO"),
    }
    prio = 1 if lead.get("tipo_contacto") == "NUEVO" else 2
    enq = hc.outbox_enqueue_draft(idem_key, "meta_inbox", name, payload, priority=prio)
    return {
        "ok": True,
        "drafted": enq,
        "idempotency_key": idem_key,
        "contact": name,
        "channel": lead_channel,
        "messages": routed["messages"],
        "model_used": routed["model_used"],
        "category": det.get("categoria"),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Analizador y Generador de Respuestas Inteligentes Posgrado UNAC")
    parser.add_argument("--report", action="store_true", help="Reporte CQRS instantáneo desde SQLite WAL (<20ms, 0 tokens, sin abrir navegador)")
    parser.add_argument("--analyze-all", action="store_true", help="Analiza todos los leads en memoria y genera las 3 variaciones por contacto")
    parser.add_argument("--contact", default="", help="Analiza o responde a un contacto específico")
    parser.add_argument("--message", default="", help="Mensaje manual a analizar si el contacto no está en memoria")
    parser.add_argument("--style", choices=["1", "2", "3", "random"], default="random", help="Estilo de respuesta a seleccionar (1=Cálido, 2=Ejecutivo, 3=Orientador)")
    parser.add_argument("--send", action="store_true", help="Envía la respuesta seleccionada al navegador mediante meta_human_send.py")
    parser.add_argument("--enqueue", action="store_true", help="Encola el envío en browser_queue (FIFO SQLite) para ejecución segura en segundo plano")
    parser.add_argument("--force", action="store_true", help="Pasa --force a meta_human_send.py")
    args = parser.parse_args()

    if args.report:
        print(json.dumps(cqrs_fast_report(), ensure_ascii=False, indent=2))
        return 0

    style_map = {
        "1": "estilo_1_calido_consultivo",
        "2": "estilo_2_ejecutivo_directo",
        "3": "estilo_3_orientador_academico",
    }

    if args.analyze_all:
        data = analyze_all_leads()
        print(json.dumps({"ok": True, "total_analizados": len(data), "analisis": data}, ensure_ascii=False, indent=2))
        return 0

    if not args.contact:
        parser.error("Debe indicar --analyze-all o --contact <Nombre>")

    catalog = load_catalog()
    target_low = args.contact.strip().lower()
    msg = args.message
    ref_actual = "auto"

    matched_lead = None
    if MEM_PATH.exists():
        mem = json.loads(MEM_PATH.read_text(encoding="utf-8"))
        for lead in mem.get("leads", []):
            lname = lead.get("nombre", "").lower()
            if target_low == lname or target_low in lname or lname in target_low:
                matched_lead = lead
                args.contact = lead["nombre"]
                if not msg:
                    raw_m = lead.get("ultimo_mensaje", "")
                    msg = "" if raw_m.startswith("Tú:") else raw_m
                ref_actual = lead.get("ref_actual", "auto")
                break

    target = matched_lead or {}
    lead_channel = str(target.get("canal") or "Messenger").strip()

    is_returning, within_8min = _get_contact_session_state(matched_lead)
    det = detect_program_and_intent(msg, catalog)
    variations = build_response_variations(args.contact, msg, det, is_returning=is_returning, within_8min=within_8min)

    if det["categoria"] == "SPAM_PHISHING":
        print(json.dumps({"ok": False, "contact": args.contact, "blocked_spam": True, "deteccion": det}, ensure_ascii=False))
        return 0

    if (args.send or args.enqueue) and not args.force:
        hc.init_db()
        idem_ctx = msg or args.contact
        idem_key_meta = hc.make_idempotency_key("meta_inbox", args.contact, idem_ctx)
        idem_key_short = hc.make_idempotency_key("inbox", args.contact, idem_ctx)
        rate_ok, rate_reason = hc.check_meta_rate_limit(args.contact)
        if not rate_ok:
            print(
                json.dumps(
                    {
                        "ok": True,
                        "contact": args.contact,
                        "channel": lead_channel,
                        "skipped_pre_llm": True,
                        "reason": f"rate_limited: {rate_reason}",
                        "envio_resultado": {"ok": False, "rate_limited": True, "reason": rate_reason},
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        cutoff_iso = dt.datetime.fromtimestamp(hc.now_epoch() - 1800, tz=hc.LIMA_TZ).isoformat(timespec="seconds")
        with hc.get_conn() as conn:
            rows = conn.execute(
                "SELECT idempotency_key, status, attempts, last_error, updated_at FROM outbox WHERE idempotency_key IN (?, ?)",
                (idem_key_meta, idem_key_short),
            ).fetchall()
            for r in rows:
                if r["status"] == "SENT":
                    print(
                        json.dumps(
                            {
                                "ok": True,
                                "contact": args.contact,
                                "channel": lead_channel,
                                "skipped_pre_llm": True,
                                "reason": "already_sent_in_outbox",
                                "idempotency_key": r["idempotency_key"],
                                "envio_resultado": {"ok": True, "skipped_idempotent": True, "contact": args.contact},
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 0
                if (
                    r["status"] == "FAILED"
                    and int(r["attempts"] or 0) >= 3
                    and str(r["updated_at"] or "") >= cutoff_iso
                ):
                    print(
                        json.dumps(
                            {
                                "ok": True,
                                "contact": args.contact,
                                "channel": lead_channel,
                                "skipped_pre_llm": True,
                                "reason": f"failed_cooldown_active (attempts={r['attempts']}, last_error={str(r['last_error'] or '')[:80]})",
                                "idempotency_key": r["idempotency_key"],
                                "envio_resultado": {"ok": False, "skipped_cooldown": True, "contact": args.contact},
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 0

    chosen_key = (
        random.choice(list(style_map.values()))
        if args.style == "random"
        else style_map[args.style]
    )
    fallback_msgs = variations[chosen_key]

    # Delegación multi-modelo real (Groq / NVIDIA / OpenRouter) con fallback automático
    from model_router import route_and_generate_reply
    facts = {
        "categoria": det.get("categoria"),
        "programa": _clean_program_label(det.get("tipo_programa", ""), det.get("programa_detectado", "")),
        "facultad": _clean_facultad(det.get("facultad", ""), det.get("facultad_sigla", "")),
        "derecho_inscripcion": det.get("derecho_inscripcion"),
        "cuenta_scotiabank": "000-3747-336",
        "requisito": det.get("requisito"),
        "cronograma": det.get("cronograma", {}),
        "url_catalogo": det.get("url_derivacion"),
        "url_inscripcion": det.get("url_secundaria"),
        "whatsapp_oficial": load_official_whatsapp(),
        "nota_asesor": det.get("nota_asesor", ""),
        "programas_relacionados": det.get("programas_relacionados", []),
        "contexto_web_kb": det.get("rag_nivel2_chunks", []),
    }
    routed = route_and_generate_reply(
        contact_name=args.contact,
        user_message=msg,
        facts=facts,
        fallback_messages=fallback_msgs,
        is_returning=is_returning,
        within_8min=within_8min,
    )
    chosen_msgs = routed["messages"]
    delegated_agent = routed["agent"]
    delegated_category = routed["category"]
    delegated_model = routed["model_used"]

    out = {
        "ok": True,
        "contact": args.contact,
        "channel": lead_channel,
        "ultimo_mensaje": msg,
        "deteccion": det,
        "delegacion": {
            "agent": delegated_agent,
            "category": delegated_category,
            "model_used": delegated_model,
            "llm_generated": routed["llm_generated"],
            "duration_sec": routed["duration_sec"],
            "is_returning": is_returning,
            "within_8min": within_8min,
        },
        "estilo_seleccionado": chosen_key,
        "mensajes_a_enviar": chosen_msgs,
        "variaciones_disponibles": variations,
    }

    if args.enqueue:
        job_id = enqueue_job(
            job_type="reply_inbox",
            target=args.contact,
            payload={
                "contact": args.contact,
                "channel": lead_channel,
                "ref_actual": ref_actual,
                "messages": chosen_msgs,
                "context": msg,
                "force": args.force,
            },
            priority=2,
        )
        out["enqueued_job_id"] = job_id

    if args.send:
        cmd = [
            sys.executable,
            str(SEND_SCRIPT),
            "--mode",
            "inbox",
            "--contact",
            args.contact,
            "--channel",
            lead_channel,
            "--ref",
            "auto",
            "--agent",
            delegated_agent,
            "--category",
            delegated_category,
            "--model-type",
            delegated_model,
            "--idempotency-context",
            msg or args.contact,
            "--messages-json",
            json.dumps(chosen_msgs, ensure_ascii=False),
        ]
        if ref_actual and ref_actual != "auto" and ref_actual != "-":
            cmd.extend(["--thread-ref", ref_actual])
        if args.force:
            cmd.append("--force")
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=240)
        out["envio_resultado"] = json.loads(res.stdout) if res.returncode == 0 and res.stdout.strip().startswith("{") else {
            "returncode": res.returncode,
            "stdout": res.stdout.strip(),
            "stderr": res.stderr.strip(),
        }

    print(json.dumps(out, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
