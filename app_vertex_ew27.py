import requests
import streamlit as st
import vertexai
from vertexai.generative_models import GenerativeModel, ChatSession, Content, Part
from vertexai.preview import caching as vertex_caching
import google.auth
from google.oauth2 import service_account
from datetime import datetime, timedelta
import locale, time, json, re, pytz, hashlib, random
import firebase_admin
from firebase_admin import credentials, firestore

# 🟥 ŁATKA ZGODNOŚCI: streamlit_cookies_manager woła st.cache, usunięte w Streamlit 1.45+.
#    Bez tego aplikacja wywala się na starcie (AttributeError w bibliotece, nie w naszym kodzie).
if not hasattr(st, "cache"):
    st.cache = st.cache_resource
from streamlit_cookies_manager import EncryptedCookieManager

# --- MODUŁ FORUM ---
try:
    from forum_module import execute_forum_actions, discover_roots, auto_load_forum_context, save_forum_memory, load_forum_memory, parse_forum_markers, ostatnie_posty
    FORUM_ENABLED = True
except ImportError:
    FORUM_ENABLED = False
# Przerabianie markerów zapisanych przez AI w złym formacie (JSON). Import osobno, żeby
# starszy forum_module (bez tej funkcji) nie wyłączał całej obsługi forum.
try:
    from forum_module import check_forum_answer
except ImportError:
    check_forum_answer = None
try:
    from forum_module import normalizuj_markery
except ImportError:
    def normalizuj_markery(_t):
        return _t
# 🚚 (09.12.2026) kurier ze wsadu — odczyt programu + kontrola odpowiedzi AI
try:
    from forum_module import naglowek_kuriera, kurier_ze_wsadu, sprawdz_kuriera_odpowiedzi
except ImportError:
    def naglowek_kuriera(_t):
        return ""
    def kurier_ze_wsadu(_t):
        return None
    def sprawdz_kuriera_odpowiedzi(_a, _k):
        return None
# 📞 (10.12.2026) dostępność telefonistów + stały wpis klienta stałego
try:
    from forum_module import (naglowek_telefonistow, kontekst_klienta_stalego, klucz_stalego_z_tekstu,
                              odczytaj_niedostepnych_tel, grupa_tel_sprawy, tel_niedostepni_dla)
    TELDOST_ENABLED = True
except ImportError:
    TELDOST_ENABLED = False
# 📞 (27.12.2026) ES z operatorem dzwoniącym, gdy ktoś ma „dzwoni” + ES (zamiast na sztywno „ES/IT nikt”)
try:
    from forum_module import jezyk_bez_operatora as _jbo_fm, naglowek_jezykow as _nj_fm

    def jezyk_bez_operatora(_j):
        return _jbo_fm(db, _COL_PREFIX, _j)

    def ew_naglowek_jezykow():
        return _nj_fm(db, _COL_PREFIX)
except ImportError:
    def jezyk_bez_operatora(_j):
        return str(_j or "").upper() in ("ES", "IT")

    def ew_naglowek_jezykow():
        return ""
# 👥 (27.12.2026) lista stałych klientów (Wieżowiec → zakładka „Stali”) — LISTA decyduje, kto jest stały
try:
    from forum_module import (odczytaj_stalych, stali_klient_dla_tekstu, stali_klucz, stali_tel_dozwolony,
                              stali_linia_tel)
    STALI_ENABLED = True
except ImportError:
    STALI_ENABLED = False


def ew_staly_klient(tekst):
    """Klient z listy stałych dla tekstu sprawy (nie dla wysyłki kurierowej 🚚 / tagu STALY_KURIER) albo None."""
    if not STALI_ENABLED:
        return None
    _t = str(tekst or "")
    if "🚚 WYSYŁKA KURIEROWA KLIENTA STAŁEGO" in _t or re.search(r'staly_kurier', _t, re.IGNORECASE):
        return None
    try:
        return stali_klient_dla_tekstu(odczytaj_stalych(db, _COL_PREFIX), _t)
    except Exception:
        return None


def ew_staly_tel(tekst):
    """True, gdy do klienta stałego z tej sprawy wolno dzwonić (zakładka „Stali”)."""
    _k = ew_staly_klient(tekst)
    if not _k:
        return False
    try:
        return stali_tel_dozwolony(odczytaj_stalych(db, _COL_PREFIX), _k)
    except Exception:
        return False


def ew_naglowek_stalego(tekst):
    """🟥 (27.12.2026) Linie dla AI (INFORMACJE PROGRAMU): 🔒 klient stały z listy (gdy Wieżowiec jej nie dopisał —
    np. wsad wklejony ręcznie) + 📞/📵 telefony do niego; klient spoza listy z „zablokowany” w tagu → 👤 ostrzeżenie."""
    _t = str(tekst or "")
    _k = ew_staly_klient(_t)
    _out = ""
    if _k:
        if "🔒 ZABLOKOWANY KLIENT —" not in _t:
            _naz = _k.get("nazwa") or ""
            _out += (f"🔒 ZABLOKOWANY KLIENT — klient stały z LISTY STAŁYCH{(' (' + _naz + ')') if _naz else ''} — "
                     f"cykl tygodniowy, prompt zablokowani — KLUCZ_STALY={stali_klucz(_k)}\n")
        try:
            _out += stali_linia_tel(odczytaj_stalych(db, _COL_PREFIX), _k)
        except Exception:
            pass
    elif STALI_ENABLED and "👤 KLIENT ZWYKŁY —" not in _t and re.search(
            r'c#[^\n]*?(zablokowany|cykl_prompt_zablokowani)', _t, re.IGNORECASE):
        _out += ("👤 KLIENT ZWYKŁY — NIE ma go na liście stałych → NIE ZABLOKOWANY, NIE stały, zwykła procedura.\n"
                 "⚠️ W TAGU JEST „zablokowany” / trend / cykl_prompt_zablokowani — USUŃ je z tagu.\n")
    return _out



def ew_blok_info(*czesci):
    """🟥 (14.12.2026) Informacje programu dla AI — w OSOBNYM bloku POD wierszem wsadu (wiersz zawsze na górze)."""
    _t = "".join(c for c in czesci if c).strip()
    return ("\n\n--- INFORMACJE PROGRAMU ---\n" + _t + "\n") if _t else ""


def ew_naglowek_tel():
    """Linia dla AI o niedostępnych telefonistach (z Wieżowca). Pusta, gdy wszyscy dostępni."""
    if not TELDOST_ENABLED:
        return ""
    try:
        return naglowek_telefonistow(db, _COL_PREFIX)
    except Exception:
        return ""


def ew_kontekst_stalego(tekst):
    """Stały wpis telefoniczny klienta stałego — doklejany do wsadu dla AI TYLKO, gdy telefony do niego są włączone."""
    if not TELDOST_ENABLED:
        return ""
    if STALI_ENABLED:
        _kl = ew_staly_klient(tekst)
        if not _kl or not ew_staly_tel(tekst):
            return ""
        try:
            _c = kontekst_klienta_stalego(db, col, stali_klucz(_kl))
            return ("\n\n" + _c) if _c else ""
        except Exception:
            return ""
    if "🔒 ZABLOKOWANY KLIENT —" not in str(tekst or ""):
        return ""
    try:
        _k = klucz_stalego_z_tekstu(tekst)
        _c = kontekst_klienta_stalego(db, col, _k) if _k else ""
        return ("\n\n" + _c) if _c else ""
    except Exception:
        return ""


def ew_klucz_stalego_sprawy(case=None):
    """🟥 (17.12.2026) Klucz klienta stałego (🔒, >15 zamówień) bieżącej sprawy albo None.
    Wysyłka kurierowa stałego (🚚 STALY_KURIER) = zwykła ścieżka kuriera → None."""
    if not TELDOST_ENABLED:
        return None
    _c = case if case is not None else (st.session_state.get("ew_current_case") or {})
    _l = str(_c.get("pelna_linia_szturchacza") or "")
    if STALI_ENABLED:            # 🟥 (27.12.2026) lista stałych decyduje
        _k = ew_staly_klient(_l)
        return stali_klucz(_k) if _k else None
    if "🔒 ZABLOKOWANY KLIENT —" not in _l or "🚚 WYSYŁKA KURIEROWA KLIENTA STAŁEGO" in _l:
        return None
    try:
        return klucz_stalego_z_tekstu(_l)
    except Exception:
        return None


# 🔔 (01.12.2026) ponaglenia — przełączniki z Wieżowca (tryb „dzień” = operatorzy)
try:
    from forum_module import naglowek_ponaglen, wylaczone_ponaglenia
    PONAGLENIA_ENABLED = True
except ImportError:
    PONAGLENIA_ENABLED = False


def ew_naglowek_ponaglen():
    """Nagłówek dla AI z wyłączonymi ponagleniami (operatorzy). Pusty, gdy wszystko włączone."""
    if not PONAGLENIA_ENABLED:
        return ""
    try:
        return naglowek_ponaglen(db, _COL_PREFIX, "dzien")
    except Exception:
        return ""

# --- TEST MODE ---
# True = kolekcje z prefixem "test_" (nie dotyka produkcji)
# False = produkcja (normalne kolekcje)
TEST_MODE = True
_COL_PREFIX = "test_" if TEST_MODE else ""
def col(name):
    """Prefixuje nazwę kolekcji w trybie testowym."""
    return f"{_COL_PREFIX}{name}"

# --- 0. KONFIGURACJA ŚRODOWISKA ---
try: locale.setlocale(locale.LC_TIME, "pl_PL.UTF-8")
except: pass

# --- 1. POŁĄCZENIA (TEST — bez routera) ---
if not firebase_admin._apps:
    creds_dict = json.loads(st.secrets["FIREBASE_CREDS"])
    cred = credentials.Certificate(creds_dict)
    firebase_admin.initialize_app(cred)
db = firestore.client()
cookies = None

# ==========================================
# 🩺 SPRAWDZENIE BAZY (10.2026)
# ==========================================
# Gdy Google ogranicza dostęp do bazy (limit odczytów, zaległa płatność), biblioteka Firestore
# po cichu ponawia każdy odczyt — aplikacja „myśli” w nieskończoność, a nikt nie wie dlaczego.
# Tu robimy JEDEN próbny odczyt z limitem czasu i BEZ ponawiania. Gdy baza nie odpowiada,
# pokazujemy powód od razu, zamiast wiecznego kręcenia.
def _powod_bledu_bazy(e):
    _n = type(e).__name__
    _t = str(e)
    _tl = _t.lower()
    if _n == "ResourceExhausted" or "429" in _t or "quota" in _tl or "resource_exhausted" in _tl:
        return "przekroczony limit bazy (quota) — sprawdź zużycie Firestore w konsoli Firebase"
    if _n == "PermissionDenied" or "billing" in _tl or "403" in _t:
        return "odmowa dostępu (często problem z płatnością / kontem rozliczeniowym Google)"
    if _n in ("DeadlineExceeded", "RetryError") or "deadline" in _tl or "timed out" in _tl:
        return "baza nie odpowiedziała w ciągu kilku sekund (przeciążenie albo ograniczenie po stronie Google)"
    if _n == "ServiceUnavailable" or "503" in _t or "unavailable" in _tl:
        return "usługa bazy chwilowo niedostępna"
    return "nieznany błąd bazy"


def sprawdz_baze(db, kolekcja, limit_s=6):
    """None = baza działa; tekst = czytelny powód problemu (z oryginalnym komunikatem Google).
    Udane sprawdzenie pamiętamy w sesji na 60 s — nie odpytujemy bazy przy każdym kliknięciu."""
    import time as _tm
    try:
        if _tm.time() - float(st.session_state.get("_baza_ok_ts", 0)) < 60:
            return None
    except Exception:
        pass
    _wynik = _sprawdz_baze_raz(db, kolekcja, limit_s)
    if _wynik is None:
        try:
            st.session_state["_baza_ok_ts"] = _tm.time()
        except Exception:
            pass
    return _wynik


def _sprawdz_baze_raz(db, kolekcja, limit_s):
    try:
        db.collection(kolekcja).document("global_settings").get(retry=None, timeout=limit_s)
        return None
    except TypeError:
        # bardzo stara biblioteka bez parametrów retry/timeout — sprawdzamy zwykłym odczytem
        try:
            db.collection(kolekcja).document("global_settings").get()
            return None
        except Exception as e:
            return f"{_powod_bledu_bazy(e)}. Szczegóły: {type(e).__name__}: {str(e)[:300]}"
    except Exception as e:
        return f"{_powod_bledu_bazy(e)}. Szczegóły: {type(e).__name__}: {str(e)[:300]}"


def pokaz_blad_bazy_i_stop(powod):
    st.error(
        "🚨 **Baza danych nie odpowiada — dlatego aplikacja działa wolno albo wcale.**\n\n"
        f"**Powód:** {powod}\n\n"
        "To nie jest błąd po Twojej stronie. Zgłoś to administratorowi (Sylwii)."
    )
    if st.button("🔄 Sprawdź ponownie"):
        st.rerun()
    st.stop()

# Pobieranie listy projektów z Secrets
try:
    GCP_PROJECTS = st.secrets["GCP_PROJECT_IDS"]
    if isinstance(GCP_PROJECTS, str): GCP_PROJECTS = [GCP_PROJECTS]
    GCP_PROJECTS = list(GCP_PROJECTS)
except:
    st.error("🚨 Błąd: Brak listy GCP_PROJECT_IDS w secrets!")
    st.stop()

# --- BRAMKA LOGOWANIA Z HASŁEM ---
if "operator" not in st.session_state:
    st.set_page_config(page_title="🧪 Szturchacz EW TEST", layout="wide", page_icon="🧪")
    st.title("🧪 Szturchacz EW TEST")

    # 🩺 baza musi odpowiadać — inaczej od razu czytelny powód zamiast kręcenia się
    _powod_bazy = sprawdz_baze(db, col("admin_config"))
    if _powod_bazy:
        pokaz_blad_bazy_i_stop(_powod_bazy)
    
    _login_ops = [
        "Sylwia",
        "Emilia", "Oliwia", "Magda", "Ewelina", "Iwona", "Marlena",
        "EwelinaG", "Andrzej", "Marta", "Klaudia", "Kasia", "Romana",
        "oliwia_m", "klaudia_k", "Igor",
    ]
    
    # Flaga "pracuje" (Wieżowiec → Ustawienia operatorów). Brak wartości = pracuje.
    # Czytamy DOKUMENT PO DOKUMENCIE (jak reszta kodu) — listowanie całej kolekcji
    # bywa zablokowane regułami Firestore i cicho zwracało pustkę → lista nie malała.
    _ukryci = 0
    _blad_odczytu = None
    _ops_pracujacy = []
    # 🟥 JEDNO zapytanie zbiorcze o wszystkich operatorów (zamiast 14 po kolei), z limitem czasu.
    _cfg_ops = None
    try:
        _refs = [db.collection(col("operator_configs")).document(_o) for _o in _login_ops]
        _cfg_ops = {}
        try:
            _snaps = list(db.get_all(_refs, retry=None, timeout=8))
        except TypeError:
            _snaps = list(db.get_all(_refs))   # starsza biblioteka bez retry/timeout
        for _sn in _snaps:
            _cfg_ops[_sn.id] = (_sn.to_dict() or {}) if getattr(_sn, "exists", False) else {}
    except Exception as _e:
        _cfg_ops = None
        _blad_odczytu = str(_e)[:200]
    for _o in _login_ops:
        if _cfg_ops is None:
            _ops_pracujacy.append(_o)      # błąd odczytu → nie gub operatora
            continue
        _od = _cfg_ops.get(_o) or {}
        if _od.get("pracuje", True):
            _ops_pracujacy.append(_o)
        else:
            _ukryci += 1
    if _ops_pracujacy:
        _login_ops = _ops_pracujacy
    if _blad_odczytu:
        st.warning(f"⚠️ Nie udało się sprawdzić obsady: {_blad_odczytu}")
    elif _ukryci:
        st.caption(f"Obsada: {len(_login_ops)} operatorów (ukryto nieaktywnych: {_ukryci})")
    op_login = st.selectbox("Operator:", _login_ops, key="login_op_select")
    pw_login = st.text_input("Hasło:", type="password", key="login_pw_input")
    
    if st.button("🔓 Zaloguj", type="primary"):
        if not pw_login:
            st.error("❌ Wpisz hasło.")
        else:
            try:
                _cfg_data = db.collection(col("operator_configs")).document(op_login).get().to_dict() or {}
            except Exception:
                _cfg_data = {}
            # 🟥 Operator może pracować w KILKU grupach — każda ma własne hasło.
            #    To hasło rozstrzyga, w której roli się loguje.
            _pw_map = dict(_cfg_data.get("passwords") or {})
            if not _pw_map and _cfg_data.get("password"):
                _pw_map = {"": _cfg_data.get("password")}      # zgodność wstecz
            _ROLE_REV = {"DE": "Operatorzy_DE", "FR": "Operatorzy_FR",
                         "UK": "OPERATORZY_UK", "PL": "OPERATORZY_PL"}
            _grupa_zal = next((_g for _g, _p in _pw_map.items() if _p and _p == pw_login), None)

            if not _pw_map:
                st.error("❌ Hasło nie zostało jeszcze nadane. Skontaktuj się z Sylwią.")
            elif _grupa_zal is None:
                st.error("❌ Nieprawidłowe hasło.")
            elif not _cfg_data.get("pracuje", True):
                st.error("🚫 Konto nieaktywne — nie jesteś w bieżącej obsadzie. Zgłoś się do administratora.")
            else:
                st.session_state.operator = op_login
                if _grupa_zal:
                    # rola na TĘ sesję wynika z użytego hasła
                    st.session_state["_rola_sesji"] = _ROLE_REV.get(_grupa_zal, _grupa_zal)
                    st.session_state["_grupa_sesji"] = _grupa_zal
                st.rerun()
    
    st.stop()

# ==========================================
# 🔑 CONFIG I TOŻSAMOŚĆ (identyczne jak prod)
# ==========================================
op_name = st.session_state.operator
cfg_ref = db.collection(col("operator_configs")).document(op_name)
cfg = cfg_ref.get().to_dict() or {}
# 🟥 Rola z hasła użytego przy logowaniu ma pierwszeństwo — ta sama osoba może
#    pracować w kilku grupach i o roli decyduje to, którym hasłem weszła.
if st.session_state.get("_rola_sesji"):
    cfg["role"] = st.session_state["_rola_sesji"]
# 🟥 Stare nazwy ról sprzed rozdzielenia UK i PL → aktualne nazwy grup na forum.
#    Bez tego operator ze starym zapisem (np. „Operatorzy_UK/PL”) pisał na forum jako UK/PL.
_ROLA_LEGACY = {"Operatorzy_UK/PL": "OPERATORZY_UK", "Operatorzy_UK": "OPERATORZY_UK",
                "Operatorzy_PL": "OPERATORZY_PL"}
if cfg.get("role") in _ROLA_LEGACY:
    cfg["role"] = _ROLA_LEGACY[cfg["role"]]

# --- AUTO-SEED (test mode) — TYLKO jeśli operator nie ma jeszcze configu ---
# WAŻNE: nie nadpisuj istniejących ról! Inaczej każdy operator dostaje FR przy logowaniu.
if TEST_MODE and not cfg.get("role"):
    cfg = {
        "role": "Operatorzy_DE",  # default DE dla nowych operatorów
        "assigned_key_index": 1,
        "tel": get_phone_cfg(op_name)[0] if "get_phone_cfg" in dir() else False,
    }
    cfg_ref.set(cfg, merge=True)

# --- PROJEKT GCP ---
fixed_key_idx = int(cfg.get("assigned_key_index", 1))
if fixed_key_idx < 1 or fixed_key_idx > len(GCP_PROJECTS):
    fixed_key_idx = 1
    st.warning(f"⚠️ Nieprawidłowy indeks projektu. Domyślnie: 1.")

project_index = fixed_key_idx - 1
current_gcp_project = GCP_PROJECTS[project_index]
st.session_state.vertex_project_index = project_index

# --- URL PROMPTU (kaskada: override → default warstwy B → cfg fallback) ---
# 1. Sprawdź czy operator ma override w panelu Prompty
PROMPT_URL = ""
PROMPT_NAME = ""
PROMPT_FILENAME = ""
PROMPT_GITHUB_LINK = ""
PROMPT_LAYER = ""

try:
    _ovr_doc = db.collection(col("operator_overrides")).document(op_name).get().to_dict() or {}
    if _ovr_doc.get("prompt_url"):
        PROMPT_URL = _ovr_doc.get("prompt_url", "")
        PROMPT_NAME = _ovr_doc.get("prompt_name", "")
        PROMPT_FILENAME = _ovr_doc.get("prompt_filename", "")
        PROMPT_GITHUB_LINK = _ovr_doc.get("prompt_github_link", "")
        PROMPT_LAYER = "C (override)"
except Exception:
    pass

# 2. Jeśli brak override — sprawdź default warstwy B
if not PROMPT_URL:
    try:
        _def_doc = db.collection(col("admin_config")).document("default_prompt").get().to_dict() or {}
        if _def_doc.get("prompt_url"):
            PROMPT_URL = _def_doc.get("prompt_url", "")
            PROMPT_NAME = _def_doc.get("prompt_name", "")
            PROMPT_FILENAME = _def_doc.get("prompt_filename", "")
            PROMPT_GITHUB_LINK = _def_doc.get("prompt_github_link", "")
            PROMPT_LAYER = "B (default)"
    except Exception:
        pass

# 3. Fallback do cfg (stara logika, dla operatorów którzy mają cfg.prompt_url ustawione)
if not PROMPT_URL:
    PROMPT_URL = cfg.get("prompt_url", "")
    PROMPT_NAME = cfg.get("prompt_name", "Nieprzypisany")
    PROMPT_LAYER = "A (prod fallback)"

# Zaktualizuj cfg żeby było dostępne w innych miejscach
cfg["prompt_url"] = PROMPT_URL
cfg["prompt_name"] = PROMPT_NAME
cfg["prompt_filename"] = PROMPT_FILENAME
cfg["prompt_github_link"] = PROMPT_GITHUB_LINK
cfg["prompt_layer"] = PROMPT_LAYER

# v13: globalny tryb zamawiania kuriera (Wiezowiec -> zakladka Zastepstwa). Czytany swiezo co
# rerun i wstrzykiwany do PARAMETROW STARTOWYCH; jeden prompt v13 rozgalezia sie na tej wartosci.
# Zmiana wchodzi w zycie od razu dzieki poprawce cache_key (hash calego promptu).
try:
    _kc = db.collection(col("admin_config")).document("kurier_config").get().to_dict() or {}
    KURIER_MODE = _kc.get("mode", "operatorzy")
except Exception:
    KURIER_MODE = "operatorzy"
if KURIER_MODE not in ("atomowki", "operatorzy"):
    KURIER_MODE = "operatorzy"

# Toast przy zmianie prompta
_last_prompt = st.session_state.get("_last_prompt_url", None)
if _last_prompt and _last_prompt != PROMPT_URL:
    st.toast(f"📄 Zmieniono prompt na: {PROMPT_NAME}", icon="🔄")
st.session_state["_last_prompt_url"] = PROMPT_URL

if not PROMPT_URL:
    st.error("🚨 Brak przypisanego promptu! Poproś admina o ustawienie w Wieżowcu (zakładka Prompty).")
    st.stop()

# Inicjalizacja Vertex AI
if 'vertex_init_done' not in st.session_state or st.session_state.get('last_project') != current_gcp_project:
    try:
        creds_info = json.loads(st.secrets["FIREBASE_CREDS"])
        creds = service_account.Credentials.from_service_account_info(creds_info)
        vertexai.init(
            project=current_gcp_project,
            location=st.secrets["GCP_LOCATION"],
            credentials=creds
        )
        st.session_state.vertex_init_done = True
        st.session_state.last_project = current_gcp_project
    except Exception as e:
        st.error(f"Błąd inicjalizacji Vertex AI ({current_gcp_project}): {e}")
        st.stop()

# Flaga "pracuje": odznaczenie w Wieżowcu odcina dostęp przy najbliższym przeładowaniu.
if not cfg.get("pracuje", True):
    st.error("🚫 Twoje konto zostało oznaczone jako nieaktywne. Zgłoś się do administratora.")
    if st.button("🚪 Wyloguj"):
        st.session_state.clear()
        st.rerun()
    st.stop()

# --- MAPOWANIE GRUPY OPERATORA ---
ROLE_TO_GRUPA = {
    "Operatorzy_DE": "DE",
    "Operatorzy_FR": "FR",
    "OPERATORZY_UK": "UK",      # 🟥 UK i PL na forum WIELKIMI literami
    "OPERATORZY_PL": "PL",
    "Operatorzy_UK": "UK",      # tolerancja pisowni
    "Operatorzy_PL": "PL",
    "Operatorzy_UK/PL": "UK",   # LEGACY: stara wspólna grupa → UK
}
operator_grupa = ROLE_TO_GRUPA.get(cfg.get("role", "Operatorzy_DE"), "DE")

# ── OBSADA DNIA: kto danego dnia pracował, w jakiej grupie i czy był dzwoniący ──
# Osobny zapis (NIE flaga przy telefonie) — pozwala odtworzyć historię, gdy ustawienia się zmienią.
# Zmiana grupy lub ustawień w ciągu dnia tworzy KOLEJNY wpis z godziną.
def ew_log_obsada(_nick, _grupa):
    try:
        _dzw, _jez, _ = get_phone_cfg(_nick)
        _tz = pytz.timezone('Europe/Warsaw')
        _dzien = datetime.now(_tz).strftime("%Y-%m-%d")
        _klucz = f"{_dzien}|{_nick}|{_grupa}|{int(_dzw)}|{','.join(sorted(_jez))}"
        if st.session_state.get("_obsada_klucz") == _klucz:
            return
        _doc_id = f"{_nick}__{_grupa}__{int(_dzw)}__{'-'.join(sorted(_jez)) or 'brak'}"
        db.collection(col("ew_phone_log")).document(_dzien).collection("obsada").document(_doc_id).set({
            "operator": _nick,
            "grupa": _grupa,
            "dzwoni": bool(_dzw),
            "jezyki": _jez,
            "dzien": _dzien,
            "od_godziny": datetime.now(_tz).strftime("%H:%M"),
            "created_at": firestore.SERVER_TIMESTAMP,
        }, merge=True)
        st.session_state["_obsada_klucz"] = _klucz
    except Exception:
        pass

ew_log_obsada(op_name, operator_grupa)

# --- FUNKCJE POMOCNICZE (identyczne jak prod) ---
def parse_pz(text):
    if not text: return None
    match = re.search(r'(PZ\d+)', text, re.IGNORECASE)
    if match: return match.group(1).upper()
    return None

def log_stats(op_name, start_pz, end_pz, proj_idx):
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    time_str = datetime.now(tz_pl).strftime("%H:%M")
    doc_ref = db.collection(col("stats")).document(today).collection("operators").document(op_name)
    upd = {
        "sessions_completed": firestore.Increment(1),
        "session_times": firestore.ArrayUnion([time_str])
    }
    if start_pz and end_pz:
        upd[f"pz_transitions.{start_pz}_to_{end_pz}"] = firestore.Increment(1)
        if end_pz == "PZ6":
            db.collection(col("global_stats")).document("totals").collection("operators").document(op_name).set({"total_diamonds": firestore.Increment(1)}, merge=True)
    doc_ref.set(upd, merge=True)
    db.collection(col("key_usage")).document(today).set({str(proj_idx + 1): firestore.Increment(1)}, merge=True)


# ==========================================
# 🏢 FUNKCJE WIEŻOWCA (NOWE)
# ==========================================
# TEL=True → operator dzwoni SAM (checklista §8.5). TEL=False → prompt ZAWSZE deleguje
# telefon do Telefonistów; taki operator NIE widzi woreczka telefonicznego.
# Magda: zdjęta z dzwoniących — od teraz wyłącznie zleca telefony.
# ── Modul Telefony: KONFIG TELEFONICZNY per osoba z Firestore (operator_configs/{nick}) ──
# Zrodlo prawdy: pola dzwoni / jezyki_dzwoniacy / woreczek_telefon. Gdy brak w Firestore →
# fallback do zaszytych slownikow powyzej (zasiew). Kanoniczny kod jezyka = ENG (EN->ENG).
# Cache per rerun (slownik modulowy zeruje sie przy kazdym przeladowaniu skryptu Streamlit).
_PHONE_CFG_CACHE = {}
def _norm_lang(l):
    l = str(l).upper().strip()
    return "ENG" if l == "EN" else l
def get_phone_cfg(nick):
    """Zwraca (dzwoni: bool, jezyki: list[str] ENG, woreczek: 'woreczek'|'forum')."""
    if nick in _PHONE_CFG_CACHE:
        return _PHONE_CFG_CACHE[nick]
    # 🟥 JEDYNE ŹRÓDŁO PRAWDY: Wieżowiec → Ustawienia operatorów.
    # Brak zapisanego ustawienia = NIE dzwoni (żadnych zaszytych list).
    try:
        _d = db.collection(col("operator_configs")).document(nick).get().to_dict() or {}
    except Exception:
        _d = {}
    _dzwoni = bool(_d.get("dzwoni", False))
    _jezyki = [_norm_lang(x) for x in (_d.get("jezyki_dzwoniacy") or [])]
    _wor = _d.get("woreczek_telefon", "forum")
    if _wor not in ("woreczek", "forum"):
        _wor = "forum"
    res = (bool(_dzwoni), _jezyki, _wor)
    _PHONE_CFG_CACHE[nick] = res
    return res


# ── Termin powrotu telefonicznego: +2h, ale w godzinach pracy (9:00-17:00, pon-pt).
# Gdy +2h wypada po 17:00 lub w weekend → następny dzień roboczy o 9:00.
TEL_PRACA_OD, TEL_PRACA_DO = 9, 17

def tel_return_time():
    _tz = pytz.timezone("Europe/Warsaw")
    _r = datetime.now(_tz) + timedelta(hours=2)
    if _r.hour >= TEL_PRACA_DO or _r.weekday() >= 5:
        _r = (_r + timedelta(days=1)).replace(hour=TEL_PRACA_OD, minute=0, second=0, microsecond=0)
        while _r.weekday() >= 5:
            _r += timedelta(days=1)
    elif _r.hour < TEL_PRACA_OD:
        _r = _r.replace(hour=TEL_PRACA_OD, minute=0, second=0, microsecond=0)
    return _r

MAIL_INICJALY = {
    "Emilia": "EM", "Oliwia": "OL", "Magda": "MG", "Ewelina": "EW",
    "Marta": "MA", "Klaudia": "KL", "Kasia": "KS", "oliwia_m": "OM",
    "Iwona": "IW", "Marlena": "ML", "Sylwia": "SY",
    "EwelinaG": "EG", "Andrzej": "AN", "Romana": "RO",
}

# Mapowanie: nazwa operatora w Stats/UI (dropdown) → LOGIN na forum.
# PRYWATNOŚĆ (brief §3.2): ten login trafia do UserRzeczywisty w CreatePost (forum_module.forum_write).
# MUSI być realnym loginem-członkiem grupy — inaczej forum ODRZUCI wpis.
# Część loginów ma suffiks "_<inicjał nazwiska>" (ewelina_g, marlena_b, kasia_k, andrzej_t) — nie da się
# tego wyliczyć z nazwy, więc jest jawnym wpisem. Fallback (brak wpisu) = op_name.lower().
OPERATOR_FORUM_NICK = {
    "EwelinaG": "ewelina_g",   # operator EwelinaG → login forum ewelina_g
    "Marlena":  "marlena_b",   # Marlena → marlena_b
    "Kasia":    "kasia_k",     # Kasia → kasia_k (operator FR dzwoniący)
    "Andrzej":  "andrzej_t",   # Andrzej → andrzej_t
    "Oliwia":   "oliwia",      # Oliwia (operator) → oliwia
    "oliwia_m": "oliwia_m",    # INNA osoba: sprzedawca + operator DE → oliwia_m
    "Klaudia":  "klaudia",     # operator Klaudia (DE) → klaudia. UWAGA: "klaudia_k" to INNA osoba.
    "klaudia_k": "klaudia_k",  # (12.2026) operator FR (wcześniej sprzedawca FR) → login forum klaudia_k
    "Igor":     "igor",        # (12.2026) operator DE → login forum igor
    # Reszta = po prostu mała litera nazwy (obsługuje fallback op_name.lower()):
    # Emilia→emilia, Magda→magda, Ewelina→ewelina, Iwona→iwona, Marta→marta, Sylwia→sylwia, Romana→romana.
}

def get_forum_nick(op_name):
    """Zwraca LOGIN operatora na forum (= UserRzeczywisty w CreatePost, brief §3.2).
    Jawne wyjątki (OPERATOR_FORUM_NICK) mają pierwszeństwo; reszta → op_name małymi literami."""
    if op_name in OPERATOR_FORUM_NICK:
        return OPERATOR_FORUM_NICK[op_name]
    return op_name.lower()

# Pełna lista operatorów do dropdown logowania
ALL_OPERATORS = [
    "Sylwia",  # admin też loguje się jako operator
    "Emilia", "Oliwia", "Magda", "Ewelina", "Iwona", "Marlena",
    "EwelinaG", "Andrzej", "Marta", "Klaudia", "Kasia", "Romana",
    "oliwia_m",  # nowa — operator + sprzedawca
    "klaudia_k", # (12.2026) była sprzedawca FR → operator FR (telefonistka)
    "Igor",      # (12.2026) operator DE, nie dzwoni
]


# ==========================================
# 🟥 KOLEJKA SZTURCHANIA — NAJPIERW DZIAŁANIA PROWADZĄCE DO ODBIORU (11.2026)
# ==========================================
# Grupa działania liczona z tagu sprawy (PZ, WYBUDZ_NA, ZLEC_NA, NEXT). W obrębie grupy: NEXT wstecz
# od najstarszego, potem NEXT na dziś. Zaległa data NIGDY nie przenosi sprawy do wyższej grupy.
KOLEJKA_GRUPY = {
    1: "wybudzenie kuriera",
    2: "zlecenie kuriera na dziś",
    3: "PZ9 / problem z odbiorem",
    4: "gotowe do zlecenia (UPS-PZ4, FedEx-PZ5)",
    5: "PZ4 FedEx — zdjęcie",
    6: "PZ3A",
    7: "PZ3B",
    8: "PZ0 / pusta koperta",
    9: "PZ2",
    10: "PZ1",
    11: "PZ8 — kontrola odbioru",
    12: "PZ10 — transport",
    13: "porzucona — wraca przed zielonkami",
    14: "PZ11 — zielonka",
    15: "PZ12",
}
PORZUCONA_PO_MIN = 60            # pobrana, niezakończona, bez ruchu → wraca do puli tego samego dnia
DNI_BEZ_DELIVERED = 7            # PZ0 bez Delivered wchodzi do obróbki dopiero po 7 dniach od zamówienia (07.12.2026: z 10 na 7)
DNI_DOSYLKA = 7                  # dosyłka (para z Wieżowca) — po 7 dniach, roboczo dostarczona


def _kol_data_ddmm(ddmm, dzis):
    """'27.10' → date (rok z poprawką na przełom roku); '27.10.26' → dokładnie ta data; None gdy nieczytelne."""
    _m = re.match(r'(\d{1,2})\.(\d{1,2})(?:\.(\d{2}|\d{4})(?!\d))?', str(ddmm or "").strip())
    if not _m:
        return None
    if _m.group(3):
        _rok = int(_m.group(3)) + (2000 if len(_m.group(3)) == 2 else 0)
        try:
            return datetime(_rok, int(_m.group(2)), int(_m.group(1))).date()
        except ValueError:
            return None
    for _rok in (dzis.year, dzis.year - 1, dzis.year + 1):
        try:
            _d = datetime(_rok, int(_m.group(2)), int(_m.group(1))).date()
        except ValueError:
            continue
        if abs((_d - dzis).days) <= 183:
            return _d
    return None


def _kol_delivered(tekst):
    _t = str(tekst or "").lower()
    return bool(re.search(r'(?<![a-z])delivered\b', _t)) and not re.search(r'not\s+delivered', _t)


def _kol_data_zamowienia(tekst):
    _b = str(tekst or "")
    for _zr in (_b.split("\n", 1)[0], _b[:300]):
        _m = re.search(r'(\d{4})-(\d{2})-(\d{2})|(\d{2})\.(\d{2})\.(\d{4})', _zr)
        if _m:
            try:
                if _m.group(1):
                    return datetime(int(_m.group(1)), int(_m.group(2)), int(_m.group(3))).date()
                return datetime(int(_m.group(6)), int(_m.group(5)), int(_m.group(4))).date()
            except Exception:
                continue
    return None


def ew_kategoria_kolejki(data, dzis):
    """(grupa 1–15 albo None = jeszcze nie do obróbki, data_odniesienia 'RRRR-MM-DD')."""
    _txt = str(data.get("pelna_linia_szturchacza") or "")
    _ds = dzis.strftime("%Y-%m-%d")
    _mt = re.search(r'c#\s*:', _txt, re.IGNORECASE)
    _tag = _txt[_mt.start():_mt.start() + 1500] if _mt else ""
    _tl = _tag.lower()

    # data w grupie: NEXT z tagu → data zaległości z Wieżowca → dziś
    _ref = None
    _mn = re.search(r'next\s*=\s*([^\s;|\]]+)', _tag, re.IGNORECASE)
    if _mn:
        _ref = _kol_data_ddmm(_mn.group(1), dzis)
    if _ref is None and str(data.get("dlug_od") or "")[:10]:
        _ref_s = str(data.get("dlug_od"))[:10]
    else:
        _ref_s = _ref.strftime("%Y-%m-%d") if _ref else _ds

    # 🟥 (11.2026) sprawa DOLANA ręcznie z długu dnia w Wieżowcu → wydajemy dziś mimo filtrów
    _wymus = str(data.get("wymus_wydanie") or "")[:10] == _ds
    # ⏸️ TYMCZASOWO (15.11.2026): dosyłki (kreski „- - - -” w polach etapów) nie są wydawane operatorkom
    if not _wymus and any(re.match(r'^\s*-\s+-\s+-\s+-(\s|$)', _l) for _l in _txt.split("\n")[1:]):
        return None, _ref_s

    # sprawa porzucona dziś (pobrana i niezakończona) → przed zielonkami
    if str(data.get("porzucona_dnia") or "")[:10] == _ds:
        return 13, _ref_s

    if not _tag:
        # pusta koperta = PZ0. Bez Delivered → do obróbki dopiero po 7 dniach od daty zamówienia
        # (para dosyłka ↔ zamówienie pierwotne: o wejściu decyduje Wieżowiec — wpadają razem)
        if not _kol_delivered(_txt) and not (data.get("dosylka_do") or data.get("dosylki")):
            _dz = _kol_data_zamowienia(_txt)
            if (_dz is not None and (_dz + timedelta(days=DNI_BEZ_DELIVERED)) > dzis
                    and str(data.get("dlug_dzien") or "")[:10] != _ds and not _wymus):
                # 🟥 (11.2026) sprawa z DZISIEJSZEGO długu dnia nigdy nie jest chowana (Wieżowiec liczy z aktualnego wsadu)
                return None, _ref_s
            if _dz is not None and not str(data.get("dlug_od") or ""):
                _ref_s = (_dz + timedelta(days=DNI_BEZ_DELIVERED)).strftime("%Y-%m-%d")
        return 8, _ref_s

    _mp = re.search(r'pz\s*=\s*(pz\s*\d+\s*[ab]?)', _tl)
    _pz = re.sub(r'\s+', '', _mp.group(1)).upper() if _mp else "PZ0"

    # wybudzenie kuriera należne (także na PZ8) — WYBUDZ_NA ≤ dziś i jeszcze nie WYBUDZONY
    _mw = re.search(r'wybudz_na\s*=\s*(\d{1,2}\.\d{1,2}(?:\.\d{2,4})?)', _tl)
    if _mw and not re.search(r'wybudzony\s*=', _tl):
        _dw = _kol_data_ddmm(_mw.group(1), dzis)
        if _dw is not None and _dw <= dzis:
            return 1, _dw.strftime("%Y-%m-%d")
    # zlecenie kuriera należne — ZLEC_NA ≤ dziś i jeszcze nie ZLECONY; zawieszone PZ6/PZ7 = niedokończone zlecenie
    _mz = re.search(r'zlec_na\s*=\s*(\d{1,2}\.\d{1,2}(?:\.\d{2,4})?)', _tl)
    if _mz and not re.search(r'zlecony\s*=', _tl):
        _dz2 = _kol_data_ddmm(_mz.group(1), dzis)
        if _dz2 is not None and _dz2 <= dzis:
            return 2, _dz2.strftime("%Y-%m-%d")
    if _pz in ("PZ6", "PZ7"):
        return 2, _ref_s
    if _pz == "PZ9" or "problem_towar" in _tl:
        return 3, _ref_s
    if _pz == "PZ5":
        return 4, _ref_s
    if _pz == "PZ4":
        _ups = ("ups" in _tl and "fedex" not in _tl) or (
            "fedex" not in _tl and "fedex" not in _txt.lower() and re.search(r'\bups\b|\b1z[0-9a-z]{6,}', _txt.lower()))
        return (4 if _ups else 5), _ref_s
    _mapa = {"PZ3A": 6, "PZ3": 6, "PZ3B": 7, "PZ0": 8, "PZ2": 9, "PZ1": 10,
             "PZ8": 11, "PZ10": 12, "PZ11": 14, "PZ12": 15}
    return _mapa.get(_pz, 8), _ref_s


_EW_DNI_TYG = ("pn", "wt", "śr", "czw", "pt", "sob", "nd")


@st.cache_data(ttl=300, show_spinner=False)
def ew_dni_wolne():
    """📅 Dni wolne zaznaczone w Wieżowcu (zakładka 📅 Dni wolne): {"RRRR-MM-DD": ["MY", "DE", …]}."""
    try:
        _d = db.collection(col("admin_config")).document("dni_wolne").get().to_dict() or {}
        return {str(k): [str(x) for x in (v or [])] for k, v in (_d.get("dni") or {}).items()}
    except Exception:
        return {}


def ew_kalendarz_roboczy(start, ile=15, grupa=None):
    """(dzień_tygodnia, 'wt 10.11.26, śr 11.11.26, …') — kolejne DNI ROBOCZE od dnia startu (włącznie):
    pn–pt bez dni wolnych z Wieżowca („MY” = nie pracujemy + dni wolne kraju sprawy).
    Liczy PROGRAM — AI nie liczy dni tygodnia samo (myliło się i dawało terminy na weekend)."""
    _wolne = ew_dni_wolne()
    _g = "UK" if grupa == "UKPL" else grupa
    _d, _lista, _limit = start, [], 0
    while len(_lista) < ile and _limit < 400:
        _kto = _wolne.get(_d.strftime("%Y-%m-%d"), [])
        if _d.weekday() < 5 and "MY" not in _kto and not (_g and _g in _kto):
            _lista.append(f"{_EW_DNI_TYG[_d.weekday()]} {_d.strftime('%d.%m.%y')}")
        _d = _d + timedelta(days=1)
        _limit += 1
    return _EW_DNI_TYG[start.weekday()], ", ".join(_lista)


def ew_daty_tagu_w_weekend(tekst, grupa=None):
    """[(pole, data_w_tagu, opis_dnia, poprawna_data)] dla dat w TAGu wypadających w sobotę/niedzielę
    albo w dzień wolny z Wieżowca („MY” lub święto kraju sprawy). Poprawna = najbliższy kolejny dzień roboczy."""
    _wolne = ew_dni_wolne()
    _g = "UK" if grupa == "UKPL" else grupa

    def _wolny(d):
        _kto = _wolne.get(d.strftime("%Y-%m-%d"), [])
        return d.weekday() >= 5 or "MY" in _kto or bool(_g and _g in _kto)

    _out = []
    _m = re.search(r'c#\s*:[^\n]{0,1500}', str(tekst or ""), re.IGNORECASE)
    if not _m:
        return _out
    _dzis = datetime.now(pytz.timezone('Europe/Warsaw')).date()
    for _pole, _wart in re.findall(r'(next|zlec_na|wybudz_na)\s*=\s*(\d{1,2}\.\d{1,2}(?:\.\d{2,4})?)',
                                   _m.group(0), re.IGNORECASE):
        _d = _kol_data_ddmm(_wart, _dzis)
        if _d is not None and _wolny(_d):
            _pop, _lim = _d + timedelta(days=1), 0
            while _wolny(_pop) and _lim < 60:
                _pop += timedelta(days=1)
                _lim += 1
            _opis = (_EW_DNI_TYG[_d.weekday()] if _d.weekday() >= 5
                     else f"{_EW_DNI_TYG[_d.weekday()]} — dzień wolny")
            _out.append((_pole.upper(), _wart, _opis, f"{_pop.strftime('%d.%m.%y')} ({_EW_DNI_TYG[_pop.weekday()]})"))
    return _out


def ew_next_za_daleko(tekst, grupa=None, ile_roboczych=1):
    """🟥 (08.12.2026) Czekamy na forum (FORUM_X=czekam… / ACTIVE_FORUM), a NEXT w TAGu jest dalej niż
    +2 dni robocze i w tagu nie ma kotwicy ani daty kuriera → (NEXT, najpóźniejsza dozwolona data). Inaczej None.
    Etap prawny, klient zablokowany i PZ12 mają własne terminy — pomijane."""
    _m = re.search(r'c#\s*:[^\n]{0,1500}', str(tekst or ""), re.IGNORECASE)
    if not _m:
        return None
    _tag = _m.group(0)
    _tl = _tag.lower()
    _czeka_forum = bool(re.search(r'forum_[a-z]+\s*=\s*czekam', _tl)
                        or re.search(r'active_forum\s*=\s*[a-z]', _tl))
    if not _czeka_forum:
        return None
    if re.search(r'kotwica|zlec_na|zlecony|wybudz|powod_do|etap_prawny|zablokowany|pz\s*=\s*pz12', _tl):
        return None
    _mn = re.search(r'next\s*=\s*(\d{1,2}\.\d{1,2}(?:\.\d{2,4})?)', _tag, re.IGNORECASE)
    if not _mn:
        return None
    _dzis = datetime.now(pytz.timezone('Europe/Warsaw')).date()
    _d = _kol_data_ddmm(_mn.group(1), _dzis)
    if _d is None:
        return None
    _wolne = ew_dni_wolne()
    _g = "UK" if grupa == "UKPL" else grupa

    def _wolny(d):
        _kto = _wolne.get(d.strftime("%Y-%m-%d"), [])
        return d.weekday() >= 5 or "MY" in _kto or bool(_g and _g in _kto)

    _lim, _n, _c = None, 0, _dzis
    while _n < ile_roboczych:
        _c += timedelta(days=1)
        if not _wolny(_c):
            _n += 1
    _lim = _c
    if _d > _lim:
        return (_mn.group(1), _lim.strftime('%d.%m.%y'))
    return None


def ew_zwolnij_porzucone(grupa, op_name=None):
    """Sprawy pobrane i niezakończone, bez ruchu ≥ 60 min → z powrotem do puli (tego samego dnia),
    z oznaczeniem porzucona_dnia — w kolejce stają przed zielonkami. Woreczek telefoniczny nie jest ruszany."""
    _teraz_utc = datetime.now(pytz.utc)
    _dzis = datetime.now(pytz.timezone('Europe/Warsaw')).strftime("%Y-%m-%d")
    _zwolnione = 0
    for _st in ("przydzielony", "w_toku"):
        try:
            _docs = (db.collection(col("ew_cases")).where("grupa", "==", grupa)
                     .where("status", "==", _st).limit(500).get())
        except Exception:
            continue
        for _d in _docs:
            _dd = _d.to_dict() or {}
            if _dd.get("telefon_do_wykonania"):
                continue
            _ost = _dd.get("ostatnia_aktywnosc") or _dd.get("started_at") or _dd.get("assigned_at")
            try:
                _min = (_teraz_utc - _ost).total_seconds() / 60.0 if _ost else 10 ** 6
            except Exception:
                _min = 10 ** 6
            if _min < PORZUCONA_PO_MIN:
                continue
            try:
                db.collection(col("ew_cases")).document(_d.id).update({
                    "status": "wolny",
                    "assigned_to": None,
                    "assigned_at": None,
                    "porzucona_dnia": _dzis,
                    "porzucona_przez": _dd.get("assigned_to") or "",
                    "porzucona_o": firestore.SERVER_TIMESTAMP,
                })
                _zwolnione += 1
            except Exception:
                pass
    return _zwolnione


def _ew_moja_sesja():
    """Identyfikator TEJ karty przeglądarki (sesji Streamlit)."""
    try:
        from streamlit.runtime.scriptrunner import get_script_run_ctx
        _ctx = get_script_run_ctx()
        return str(_ctx.session_id) if _ctx else ""
    except Exception:
        return ""


def _ew_sesja_zyje(sid):
    """Czy karta o tym identyfikatorze jest nadal otwarta. Gdy nie da się tego sprawdzić → True
    (bezpiecznie: nie wydajemy sprawy drugi raz; i tak wróci do puli po 60 min bez ruchu)."""
    if not sid:
        return False
    if sid == _ew_moja_sesja():
        return True
    try:
        from streamlit.runtime import Runtime
        _mgr = Runtime.instance()._session_mgr
        if hasattr(_mgr, "is_active_session"):
            return bool(_mgr.is_active_session(sid))
        if hasattr(_mgr, "get_active_session_info"):
            return _mgr.get_active_session_info(sid) is not None
    except Exception:
        pass
    return True


def ew_przejmij_wolna(doc_id, zmiany):
    """🟥 Przejęcie sprawy w transakcji: tylko jeśli NADAL jest wolna. Dwie karty / dwie operatorki
    klikające w tej samej chwili nie dostaną tej samej sprawy. True = przejęta przez nas."""
    _ref = db.collection(col("ew_cases")).document(doc_id)
    try:
        _tx = db.transaction()

        @firestore.transactional
        def _w_transakcji(transaction, ref):
            _snap = ref.get(transaction=transaction)
            if not _snap.exists or (_snap.to_dict() or {}).get("status") != "wolny":
                return False
            transaction.update(ref, zmiany)
            return True

        return bool(_w_transakcji(_tx, _ref))
    except Exception:
        # awaryjnie (gdyby transakcja była niedostępna): sprawdzenie + zapis
        try:
            if ((_ref.get().to_dict() or {}).get("status")) != "wolny":
                return False
            _ref.update(zmiany)
            return True
        except Exception:
            return False


def ew_moja_niedokonczona(grupa, op_name):
    """Pobrana, a niezakończona sprawa TEJ operatorki (np. po wywaleniu przeglądarki) — wraca do niej pierwsza.
    🟥 Sprawa otwarta w INNEJ, wciąż otwartej karcie tej operatorki NIE jest zwracana (bez dublowania kart)."""
    _ja = _ew_moja_sesja()
    for _st in ("w_toku", "przydzielony"):
        try:
            _docs = (db.collection(col("ew_cases")).where("assigned_to", "==", op_name)
                     .where("status", "==", _st).limit(20).get())
        except Exception:
            continue
        for _d in _docs:
            _dd = _d.to_dict() or {}
            if grupa and _dd.get("grupa") and _dd.get("grupa") != grupa:
                continue
            if _dd.get("telefon_do_wykonania"):
                continue
            _sk = _dd.get("sesja_karty") or ""
            if _sk and _sk != _ja and _ew_sesja_zyje(_sk):
                continue                      # otwarta w innej karcie — nie ruszamy
            try:
                db.collection(col("ew_cases")).document(_d.id).update(
                    {"sesja_karty": _ja, "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP})
            except Exception:
                pass
            _dd["_doc_id"] = _d.id
            return _dd
    return None


def ew_get_next_case(grupa, op_name):
    """Zwykła kolejka; gdy w grupie nie ma już żadnej zwykłej sprawy → 📞 woreczek „wysypuje się” (na końcu)."""
    _c = _ew_get_next_case_std(grupa, op_name)
    if _c:
        return _c
    try:
        _w = ew_woreczek_next(grupa, op_name)
    except Exception:
        _w = None
    if _w:
        # jak przy ręcznym „📞 Pobierz sprawę” — czysty start sprawy telefonicznej
        try:
            st.session_state.chat_nrzam = _w.get("numer_zamowienia")
            for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
                st.session_state.pop(_k, None)
        except Exception:
            pass
    return _w


# ==========================================
# 📞 WORECZEK NA KOŃCU KOLEJKI (11.2026)
# ==========================================
# Woreczek wysypuje się dopiero, gdy w grupie nie ma już ŻADNEJ zwykłej sprawy. Kolejność — stała:
#   A) telefonistka już ODPOWIEDZIAŁA na forum → każda operatorka (przerobienie odpowiedzi do tagów),
#   B) zlecone telefonistkom, bez odpowiedzi, minęły 2h od zlecenia → tylko DZWONIĄCA w swoim języku,
#   C) „+2” (nasza nieudana próba), minęły 2h → tylko DZWONIĄCA w swoim języku,
#   D) bez odpowiedzi, zlecenie z WCZEŚNIEJSZEGO dnia → podbicie wpisu (niedzwoniąca albo dzwoniąca
#      bez tego języka). Zlecenia z dzisiaj NIE są podbijane.
# W każdej grupie: najstarsze zlecenie pierwsze. Sprawa pobrana z woreczka jest blokowana na 60 min,
# żeby dwie operatorki nie wzięły jej naraz.
WORECZEK_BLOKADA_MIN = 60
WORECZEK_SPRAWDZ_FORUM_MAX = 6          # ile spraw maks. sprawdzamy na forum przy jednym pobraniu


class _CelTelefoniczny:
    """Filtr wątków dla check_forum_answer: tylko wątki telefoniczne CZATOSZTUR_…"""
    def __contains__(self, cel):
        return "CZATOSZTUR" in str(cel or "").upper()


def _ew_wor_czas(v):
    try:
        return v.astimezone(pytz.timezone("Europe/Warsaw")) if v is not None and hasattr(v, "astimezone") else None
    except Exception:
        return None


@st.cache_data(ttl=300, show_spinner=False)
def _ew_wor_odp_wspolna(nr):
    """🟥 (25.11.2026) odpowiedź telefonistki sprawdzana raz na 5 min dla WSZYSTKICH kart (nie przy każdym kliknięciu)."""
    if not (FORUM_ENABLED and check_forum_answer is not None and nr):
        return False
    try:
        return bool((check_forum_answer(db, col, str(nr), cel_filter=_CelTelefoniczny()) or {}).get("answered"))
    except Exception:
        return False


def _ew_wor_odpowiedziana(doc_id, nr):
    """Czy telefonistka odpowiedziała pod zleceniem? (bufor wspólny, 5 min)"""
    return _ew_wor_odp_wspolna(str(nr or ""))


def _ew_wor_zajeta(x, op_name, now):
    """🟥 (30.11.2026) Blokada na KARTĘ (jak zwykłe sprawy): sprawa trzymana przez INNĄ kartę — także tej samej
    operatorki — jest zajęta przez WORECZEK_BLOKADA_MIN minut. Stare wpisy bez karty: blokada na osobę."""
    _kto = x.get("woreczek_wziety_przez") or ""
    _kiedy = _ew_wor_czas(x.get("woreczek_wziety_at"))
    if not (_kto and _kiedy and (now - _kiedy) < timedelta(minutes=WORECZEK_BLOKADA_MIN)):
        return False
    _karta = x.get("woreczek_wziety_karta") or ""
    if _karta:
        return _karta != _ew_moja_sesja()
    return _kto != op_name


def ew_woreczek_zablokuj(doc_id, op_name):
    """Transakcyjnie: sprawa z woreczka dla TEJ operatorki (jeśli nikt inny jej właśnie nie trzyma)."""
    _ref = db.collection(col("ew_cases")).document(doc_id)
    _now = datetime.now(pytz.timezone("Europe/Warsaw"))
    try:
        _tx = db.transaction()

        @firestore.transactional
        def _w(transaction, ref):
            _snap = ref.get(transaction=transaction)
            _x = (_snap.to_dict() or {}) if _snap.exists else {}
            if not _x.get("telefon_do_wykonania") or _ew_wor_zajeta(_x, op_name, _now):
                return False
            transaction.update(ref, {"woreczek_wziety_przez": op_name,
                                     "woreczek_wziety_karta": _ew_moja_sesja(),
                                     "woreczek_wziety_at": firestore.SERVER_TIMESTAMP})
            return True

        return bool(_w(_tx, _ref))
    except Exception:
        try:
            _x = _ref.get().to_dict() or {}
            if not _x.get("telefon_do_wykonania") or _ew_wor_zajeta(_x, op_name, _now):
                return False
            _ref.update({"woreczek_wziety_przez": op_name, "woreczek_wziety_karta": _ew_moja_sesja(),
                         "woreczek_wziety_at": firestore.SERVER_TIMESTAMP})
            return True
        except Exception:
            return False


def ew_woreczek_jako_case(doc_id, w):
    """Sprawa z woreczka w tym samym kształcie co ręczne „📞 Pobierz sprawę”."""
    return {
        "_doc_id": doc_id,
        "numer_zamowienia": w.get("numer_zamowienia", "?"),
        "grupa": w.get("grupa", "?"),
        "_reverse_mode": True,
        "_reverse_type": "FORUM",
        "_reverse_no_pool": False,
        "_phone_mode": True,
        "telefon_pz": (w.get("telefon_pz") or "").upper().strip(),
        "telefon_jezyk": w.get("telefon_jezyk", ""),
        "pelna_linia_szturchacza": w.get("telefon_wsad", ""),
        "priority_icon": "📞",
        "priority_label": "telefon (woreczek)",
        "score": 0,
    }


def _ew_wor_plain(v):
    """Czas z Firestore → zwykły datetime (bezpieczny dla bufora st.cache_data)."""
    try:
        if isinstance(v, datetime):
            return datetime.fromtimestamp(v.timestamp(), tz=pytz.utc)
    except Exception:
        pass
    return v


@st.cache_data(ttl=60, show_spinner=False)
def _ew_wor_docs_grupy(grupa):
    """Sprawy woreczka grupy (bez tych, które idą jak zwykłe). Bufor 60 s — wspólny dla licznika i listy."""
    try:
        _dz = datetime.now(pytz.timezone("Europe/Warsaw")).date()
        _out = []
        for d in db.collection(col("ew_cases")).where("telefon_do_wykonania", "==", True).limit(5000).stream():
            _x = d.to_dict() or {}
            if _x.get("grupa") == grupa and not ew_woreczek_jak_standard(_x, _dz):
                _out.append((d.id, {k: _ew_wor_plain(_x.get(k)) for k in (
                    "numer_zamowienia", "telefon_status", "telefon_jezyk", "telefon_flagged_at", "telefon_retry_at",
                    "telefon_wroc_o", "woreczek_sprawdzono_at", "woreczek_wziety_przez", "woreczek_wziety_at",
                    "woreczek_wziety_karta")}))
        return _out
    except Exception:
        return []


def ew_woreczek_policz(grupa):
    """Ile spraw jest w woreczku grupy (wszystkie, bez względu na gotowość)."""
    return len(_ew_wor_docs_grupy(grupa))


def ew_woreczek_stan(grupa, op_name):
    """🟥 (17.12.2026) PRAWDZIWY licznik woreczka dla TEJ operatorki: które sprawy może wziąć TERAZ, a które czekają
    — z powodem przy każdej. Te same reguły co ew_woreczek_next (B, C, D, E). Krok A (telefonistka już odpisała)
    sprawdzany jest dopiero przy pobieraniu (odczyt forum) — sprawa „czeka” może wtedy wpaść wcześniej.
    Zwraca (teraz: [(nr, powód)], czeka: [(nr, powód)])."""
    _tz = pytz.timezone("Europe/Warsaw")
    _now = datetime.now(_tz)
    _dzis = _now.date()
    try:
        _dzwoni, _langs = get_phone_cfg(op_name)[0], get_phone_cfg(op_name)[1]
    except Exception:
        _dzwoni, _langs = False, []
    _teraz, _czeka = [], []
    _wpisy = sorted(_ew_wor_docs_grupy(grupa),
                    key=lambda r: (_ew_wor_czas(r[1].get("telefon_flagged_at")) or _now).timestamp())
    for _id, x in _wpisy:
        _nr = str(x.get("numer_zamowienia") or "?")
        if _ew_wor_zajeta(x, op_name, _now):
            _czeka.append((_nr, f"obsługuje ją teraz {x.get('woreczek_wziety_przez') or 'inna osoba'}"))
            continue
        _jz = (x.get("telefon_jezyk") or "").upper().strip()
        _moze = bool(_dzwoni) and (not _langs or not _jz or _jz in _langs)
        _zlec = _ew_wor_czas(x.get("telefon_flagged_at"))
        _termin = _ew_wor_czas(x.get("telefon_retry_at") or x.get("telefon_wroc_o"))
        if _termin is None and _zlec is not None:
            _termin = _zlec + timedelta(hours=2)
        _gotowa = _termin is None or _termin <= _now
        _status = (x.get("telefon_status") or "").strip()
        _wcz = _zlec is not None and _zlec.date() < _dzis
        if _gotowa:
            if _status == "czeka" and _moze:
                _teraz.append((_nr, "do zadzwonienia — minęły 2h, telefonistka nie odpisała"))
            elif _status != "czeka" and _moze:
                _teraz.append((_nr, "ponowna próba (+2) — nasza wcześniejsza próba nieudana"))
            else:
                _teraz.append((_nr, "podbicie wpisu do telefonistów — " + ("zlecenie z wcześniejszego dnia" if _wcz
                                                                           else "minęły 2h bez telefonu")))
            continue
        _o = (f"zlecone {'dziś' if (_zlec and _zlec.date() == _dzis) else (_zlec.strftime('%d.%m') if _zlec else '?')}"
              f"{(' o ' + _zlec.strftime('%H:%M')) if _zlec else ''}")
        _spr = _ew_wor_czas(x.get("woreczek_sprawdzono_at"))
        if _spr and (not _zlec or _spr >= _zlec):
            _do = _termin.astimezone(_tz).strftime("%H:%M") if _termin else "?"
            _czeka.append((_nr, f"{_o}, kanały już sprawdzone — czeka na telefonistkę do {_do} "
                                f"(odpisze wcześniej → wpadnie od razu)"))
        else:
            _teraz.append((_nr, f"{_o}, telefonistka jeszcze nie odpisała — do sprawdzenia kanałów klienta (bez telefonu)"))
    return _teraz, _czeka


def ew_woreczek_next(grupa, op_name):
    """📞 Następna sprawa z woreczka wg kolejności A→B→C→D→E (E = reszta, gdy zwykła kolejka pusta). None = nic wolnego."""
    _tz = pytz.timezone("Europe/Warsaw")
    _now = datetime.now(_tz)
    _dzis = _now.date()
    _dzwoni, _langs = get_phone_cfg(op_name)[0], get_phone_cfg(op_name)[1]
    _skip = st.session_state.get("ew_skipped_ids", set())
    try:
        _docs = [d for d in db.collection(col("ew_cases")).where("telefon_do_wykonania", "==", True).limit(5000).stream()
                 if (d.to_dict() or {}).get("grupa") == grupa and d.id not in _skip]
    except Exception:
        return None

    _wpisy = []
    for d in _docs:
        x = d.to_dict() or {}
        if _ew_wor_zajeta(x, op_name, _now):
            continue
        _jz = (x.get("telefon_jezyk") or "").upper().strip()
        _moze_dzwonic = bool(_dzwoni) and (not _langs or not _jz or _jz in _langs)
        _zlec = _ew_wor_czas(x.get("telefon_flagged_at"))
        _termin = _ew_wor_czas(x.get("telefon_retry_at") or x.get("telefon_wroc_o"))
        if _termin is None and _zlec is not None:
            _termin = _zlec + timedelta(hours=2)
        _gotowa_2h = _termin is None or _termin <= _now
        _status = (x.get("telefon_status") or "").strip()
        _wczesniej = _zlec is not None and _zlec.date() < _dzis
        _klucz_czasu = (_zlec or _now).timestamp()
        _wpisy.append((d.id, x, _status, _moze_dzwonic, _gotowa_2h, _wczesniej, _klucz_czasu))

    if not _wpisy:
        return None
    _wpisy.sort(key=lambda r: r[6])           # najstarsze zlecenie pierwsze

    def _weź(doc_id, x, powod):
        if ew_woreczek_zablokuj(doc_id, op_name):
            _c = ew_woreczek_jako_case(doc_id, x)
            _c["kolejka_grupa"] = f"📞 woreczek — {powod}"
            return _c
        return None

    # A) odpowiedź telefonistki jest (sprawdzamy na forum tylko kilka najstarszych zleceń)
    _sprawdzone = 0
    for doc_id, x, _status, *_r in _wpisy:
        if _status != "czeka":
            continue
        if _sprawdzone >= WORECZEK_SPRAWDZ_FORUM_MAX:
            break
        _sprawdzone += 1
        if _ew_wor_odpowiedziana(doc_id, x.get("numer_zamowienia")):
            _c = _weź(doc_id, x, "telefonistka odpowiedziała")
            if _c:
                return _c
    # B) zlecone, bez odpowiedzi, 2h minęły → dzwoniąca w swoim języku
    for doc_id, x, _status, _moze, _gotowa, _wcz, _k in _wpisy:
        if _status == "czeka" and _moze and _gotowa:
            _c = _weź(doc_id, x, "do zadzwonienia")
            if _c:
                return _c
    # C) „+2” — nasza nieudana próba, 2h minęły → dzwoniąca w swoim języku
    for doc_id, x, _status, _moze, _gotowa, _wcz, _k in _wpisy:
        if _status != "czeka" and _moze and _gotowa:
            _c = _weź(doc_id, x, "ponowna próba (+2)")
            if _c:
                return _c
    # D) 🟥 (25.11.2026) kto NIE może zadzwonić (niedzwoniąca albo inny język): 2h minęły bez telefonu
    #    (zlecenie z wcześniejszego dnia, dzisiejsze po 2h albo „+2” po naszej nieudanej próbie)
    #    → PODBICIE wpisu do telefonistów, TAG, sprawa WYCHODZI z woreczka; odpowiedź wróci wsadem odwrotnym FORUM
    for doc_id, x, _status, _moze, _gotowa, _wcz, _k in _wpisy:
        if not _moze and _gotowa:
            _c = _weź(doc_id, x, "podbicie wpisu do telefonistów (" + ("zlecenie z wcześniejszego dnia" if _wcz
                                   else "minęły 2h bez telefonu") + ")")
            if _c:
                _c["_woreczek_podbicie"] = True
                _c["_bez_powrotu_do_woreczka"] = True
                return _c
    # E) 🟥 (24.11.2026) zwykła kolejka pusta → woreczek wysypuje RESZTĘ (zlecenia bez odpowiedzi,
    #    przed upływem 2h albo nie do zadzwonienia przez tę operatorkę), najstarsze zlecenie pierwsze.
    #    Bez telefonu i BEZ podbicia — tylko sprawdzenie kanałów klienta (patrz nagłówek [TELEFON_WORECZEK — WCZEŚNIE]).
    for doc_id, x, _status, _moze, _gotowa, _wcz, _k in _wpisy:
        _z = _ew_wor_czas(x.get("telefon_flagged_at"))
        # 🟥 (30.11.2026) już sprawdzona po zleceniu („czekamy na wynik telefonu”) → nie wydawaj w kółko;
        #    wróci sama: po odpowiedzi telefonistki (krok A) albo po 2h (kroki B–D)
        _spr = _ew_wor_czas(x.get("woreczek_sprawdzono_at"))
        if _spr and (not _z or _spr >= _z):
            continue
        _o = f"zlecone {'dziś' if (_z and _z.date() == _dzis) else (_z.strftime('%d.%m') if _z else '?')}" \
             f"{(' o ' + _z.strftime('%H:%M')) if _z else ''}, telefonistka jeszcze nie odpowiedziała"
        _c = _weź(doc_id, x, _o)
        if _c:
            _c["_woreczek_wczesnie"] = True
            _c["_bez_powrotu_do_woreczka"] = True
            return _c
    return None


def _ew_poprzedni_dzien_roboczy(d):
    _w = ew_dni_wolne()
    _x = d - timedelta(days=1)
    for _ in range(30):
        if _x.weekday() < 5 and "MY" not in _w.get(_x.strftime("%Y-%m-%d"), []):
            return _x
        _x -= timedelta(days=1)
    return _x


def ew_woreczek_jak_standard(data, dzis):
    """🟥 (11.2026) Sprawa z woreczka telefonicznego, którą Szturchacz wydaje jak ZWYKŁĄ:
    • język zlecenia ES/IT (nikt u nas nie dzwoni — woreczka w ogóle nie powinno być),
    • zlecenie telefonu starsze niż 1 dzień roboczy (woreczek nie może być „czarną dziurą”)."""
    if not data.get("telefon_do_wykonania"):
        return False
    if jezyk_bez_operatora(str(data.get("telefon_jezyk") or "").upper()):
        return True
    # 📵 (10.12.2026) telefoniści tej sprawy oznaczeni w Wieżowcu jako niedostępni → idzie jak zwykła (inny kanał)
    if TELDOST_ENABLED:
        try:
            if tel_niedostepni_dla(grupa_tel_sprawy(data), odczytaj_niedostepnych_tel(db, _COL_PREFIX)):
                return True
        except Exception:
            pass
    _tf = data.get("telefon_flagged_at")
    try:
        _d = _tf.astimezone(pytz.timezone('Europe/Warsaw')).date() if _tf else None
    except Exception:
        _d = None
    return bool(_d and _d < _ew_poprzedni_dzien_roboczy(dzis))


def ew_klucz_kolejki(grp, ref, data, dzis):
    """🟥 (11.2026) KOLEJNOŚĆ WYDAWANIA:
      1 wybudzenie kuriera · 2 zlecenie kuriera na dziś · 3 gotowe do zlecenia (UPS-PZ4, FedEx-PZ5) ·
      4 FedEx — zdjęcie · 5 puste koperty (nowe i zaległe razem, od najdawniej doręczonej) ·
      6 PRZETERMINOWANE pozostałe (były już w planie wcześniej i nikt ich nie wziął) — od najstarszej ·
      7 dzisiejsze pozostałe wg rodzaju (PZ9, PZ3A, PZ3B, PZ2, PZ1, PZ8, PZ10, porzucone, PZ11, PZ12)."""
    _ds = dzis.strftime("%Y-%m-%d")
    if grp in (1, 2):
        return (grp, 0, ref)
    # 🟥 (11.2026) WISI w planie dłużej niż 1 dzień roboczy (nikt jej nie bierze) albo przywrócona z Wieżowca
    #    „na początek kolejki” → zaraz za wybudzeniem i zleceniem kuriera, przed całą resztą
    _wp0 = str(data.get("w_planie_od") or "")[:10]
    try:
        _wisi = bool(_wp0) and datetime.strptime(_wp0, "%Y-%m-%d").date() < _ew_poprzedni_dzien_roboczy(dzis)
    except Exception:
        _wisi = False
    if grp != 13 and (_wisi or str(data.get("priorytet_od") or "")[:10] == _ds):
        return (2, 1, ref)
    if grp in (4, 5):
        return (grp - 1, 0, ref)
    if grp == 8:
        return (5, 0, ref)
    _wp = str(data.get("w_planie_od") or "")[:10]
    if grp != 13 and _wp and _wp < _ds:
        return (6, 0, ref)
    return (7, grp, ref)


def _ew_get_next_case_std(grupa, op_name):
    """🟥 KOLEJKA OPERATORKI (11.2026) — tylko WŁASNA grupa.
      0) własna niedokończona sprawa (pobrana, niezakończona) — najpierw,
      1) kolejność działań/PZ (KOLEJKA_GRUPY) — najpierw to, co prowadzi do odbioru skrzyni,
      2) w grupie: NEXT wstecz od najstarszego, potem NEXT na dziś,
      3) przy tej samej dacie: przeliczone dla mnie → dla osoby z tym samym telefonem → nieprzeliczone → reszta.
    PZ0 / pusta koperta bez Delivered: dopiero po 7 dniach od daty zamówienia.
    Woreczek telefoniczny, sprawy czekające na forum i pominięte w tej sesji — jak dotąd poza kolejką."""
    _moja = ew_moja_niedokonczona(grupa, op_name)
    if _moja:
        return _moja
    try:
        ew_zwolnij_porzucone(grupa, op_name)
    except Exception:
        pass
    skipped_ids = st.session_state.get("ew_skipped_ids", set())
    my_tel = get_phone_cfg(op_name)[0]
    _dzis_d = datetime.now(pytz.timezone('Europe/Warsaw')).date()

    try:
        q = (db.collection(col("ew_cases"))
             .where("grupa", "==", grupa)
             .where("status", "==", "wolny")
             .limit(5000))
        all_free = [d for d in q.get() if d.id not in skipped_ids
                    and (not (d.to_dict() or {}).get("telefon_do_wykonania")
                         or ew_woreczek_jak_standard(d.to_dict() or {}, _dzis_d))]
    except Exception:
        return None

    if not all_free:
        return None

    _tel_cache = {}
    _kandydaci = []   # (klucz_sortowania, doc)
    for d in all_free:
        data = d.to_dict() or {}
        # Pomiń forum_action — czeka na uwolnienie nocnych ruchów
        if data.get("autopilot_status") == "forum_action":
            continue
        try:
            _grp, _ref = ew_kategoria_kolejki(data, _dzis_d)
        except Exception:
            _grp, _ref = 8, _dzis_d.strftime("%Y-%m-%d")
        if _grp is None:
            continue                       # PZ0 bez Delivered przed upływem 7 dni — jeszcze nie do obróbki
        assigned_op = data.get("autopilot_assigned_to", "") or ""
        is_calculated = data.get("autopilot_status") == "calculated"
        if is_calculated and assigned_op == op_name:
            _kto = 0
        elif is_calculated and assigned_op:
            if assigned_op not in _tel_cache:
                _tel_cache[assigned_op] = get_phone_cfg(assigned_op)[0]
            _kto = 1 if _tel_cache[assigned_op] == my_tel else 3
        else:
            _kto = 2
        _kl = ew_klucz_kolejki(_grp, _ref, data, _dzis_d)
        _kandydaci.append((_kl + (_kto, -(data.get("score", 0) or 0), _grp), d))

    if not _kandydaci:
        return None
    _kandydaci.sort(key=lambda x: x[0])
    _ja = _ew_moja_sesja()
    doc = None
    for _klucz, _d in _kandydaci[:40]:
        if ew_przejmij_wolna(_d.id, {
            "status": "przydzielony",
            "assigned_to": op_name,
            "assigned_at": firestore.SERVER_TIMESTAMP,
            "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP,
            "sesja_karty": _ja,
            "porzucona_dnia": firestore.DELETE_FIELD,
            "kolejka_grupa": (("przeterminowana — " if _klucz[0] == 6 else "")
                              + KOLEJKA_GRUPY.get(_klucz[-1], str(_klucz[-1]))),
        }):
            doc = _d
            break                              # inaczej: ktoś wziął ją ułamek sekundy wcześniej → następna
    if doc is None:
        return None
    data = doc.to_dict()
    # 🟥 para dosyłka ↔ zamówienie pierwotne: drugie zamówienie z pary od razu dla TEJ SAMEJ operatorki
    #    (dostanie je jako następne — „własna niedokończona” w tej karcie); nikt inny nie pisze do tego klienta
    try:
        for _nr_p in ([data.get("dosylka_do")] if data.get("dosylka_do") else []) + list(data.get("dosylki") or []):
            _nr_p = str(_nr_p or "").strip()
            if not _nr_p:
                continue
            for _dp in (db.collection(col("ew_cases")).where("numer_zamowienia", "==", _nr_p).limit(3).get()):
                _ddp = _dp.to_dict() or {}
                if ew_kategoria_kolejki(_ddp, _dzis_d)[0] is None:
                    continue                       # ⏸️ dosyłka tymczasowo wyłączona — nie przydzielamy
                if _ddp.get("grupa") == grupa and not _ddp.get("telefon_do_wykonania"):
                    ew_przejmij_wolna(_dp.id, {
                        "status": "przydzielony", "assigned_to": op_name,
                        "assigned_at": firestore.SERVER_TIMESTAMP,
                        "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP,
                        "sesja_karty": _ja, "porzucona_dnia": firestore.DELETE_FIELD,
                        "kolejka_grupa": "para z dosyłką",
                    })
    except Exception:
        pass
    data.pop("porzucona_dnia", None)
    data["_doc_id"] = doc.id
    return data


# ==========================================
# 🟥 DOSYŁKI — DRUGA SPRAWA Z PARY DLA AI (11.2026)
# ==========================================
def _ew_doc_po_numerze(nr):
    nr = str(nr or "").strip()
    if not nr:
        return None
    try:
        _d = db.collection(col("ew_cases")).document("ew_" + re.sub(r'[/\\.#$\[\]]', '_', nr)).get()
        if _d.exists:
            return _d.to_dict() or {}
        _q = db.collection(col("ew_cases")).where("numer_zamowienia", "==", nr).limit(3).get()
        for _x in _q:
            return _x.to_dict() or {}
    except Exception:
        pass
    return None


def ew_kontekst_pary(nrzam):
    """Tekst dla AI: powiązanie dosyłka ↔ zamówienie pierwotne (sparowane przez Wieżowiec) + stan
    i historia drugiego zamówienia z pary. Pusty tekst, gdy brak pary."""
    try:
        _ja = _ew_doc_po_numerze(nrzam) or {}
        _pierwotne = str(_ja.get("dosylka_do") or "").strip()
        _dosylki = [str(x) for x in (_ja.get("dosylki") or []) if str(x).strip()]
        if not _pierwotne and not _dosylki:
            return ""
        _linie = ["", "[POWIĄZANIE DOSYŁKI — sparowane automatycznie przez Wieżowiec, §6.12]"]
        if _pierwotne:
            _linie.append(f"To zamówienie ({nrzam}) jest DOSYŁKĄ do zamówienia pierwotnego {_pierwotne}.")
        if _dosylki:
            _linie.append(f"Do tego zamówienia ({nrzam}) jest DOSYŁKA: {', '.join(_dosylki)}.")
        for _nr2 in ([_pierwotne] if _pierwotne else []) + _dosylki:
            _d2 = _ew_doc_po_numerze(_nr2) or {}
            _lin2 = str(_d2.get("pelna_linia_szturchacza") or "")
            _tag2 = re.search(r'c#\s*:[^\n]{0,400}', _lin2, re.IGNORECASE)
            _linie.append(f"— {_nr2}: status w kolejce={_d2.get('status', '?')}"
                          + (f"; tag: {_tag2.group(0)}" if _tag2 else "; tag: brak"))
            if FORUM_ENABLED:
                try:
                    _fc2 = auto_load_forum_context(db, col, _nr2)
                    if _fc2:
                        _linie.append(f"  Forum {_nr2} (wspólna historia):\n{str(_fc2)[:3000]}")
                except Exception:
                    pass
        _linie.append("Każde zamówienie z pary ma WŁASNY etap, NEXT i rozliczenie. Informacja operatora ma pierwszeństwo.")
        return "\n".join(_linie)
    except Exception:
        return ""


def ew_heartbeat_sprawy(op_name):
    """Ślad „ostatniej aktywności” w pobranej sprawie (co najmniej co 2 min przy pracy).
    Gdy sprawa w międzyczasie wróciła do puli (60 min bez ruchu) — odzyskujemy ją, jeśli nikt jej nie wziął;
    gdy wzięła ją inna osoba — po cichu znika z ekranu (bez komunikatu), operatorka bierze następną."""
    _c = st.session_state.get("ew_current_case") or {}
    _id = _c.get("_doc_id")
    if not _id or _c.get("_reverse_no_pool") or _c.get("_phone_mode"):
        return
    _t = time.time()
    if _t - st.session_state.get("_ew_hb_t", 0) < 120:
        return
    st.session_state["_ew_hb_t"] = _t
    _zdjeta = False
    try:
        _ref = db.collection(col("ew_cases")).document(_id)
        _dd = _ref.get().to_dict() or {}
        _s, _kto = _dd.get("status"), _dd.get("assigned_to")
        _ja = _ew_moja_sesja()
        _sk = _dd.get("sesja_karty") or ""
        _zdejmij = False
        if _s in ("przydzielony", "w_toku") and _kto == op_name and _sk and _sk != _ja and _ew_sesja_zyje(_sk):
            _zdejmij = True         # ta sama sprawa jest prowadzona w innej, otwartej karcie → tu znika
        elif _s in ("przydzielony", "w_toku") and _kto == op_name:
            _ref.update({"ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP, "sesja_karty": _ja})
        elif _s == "wolny":
            ew_przejmij_wolna(_id, {"status": "w_toku" if st.session_state.get("chat_started") else "przydzielony",
                                    "assigned_to": op_name, "assigned_at": firestore.SERVER_TIMESTAMP,
                                    "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP, "sesja_karty": _ja,
                                    "porzucona_dnia": firestore.DELETE_FIELD})
        elif _s in ("przydzielony", "w_toku", "zakonczony") and _kto and _kto != op_name:
            _zdejmij = True         # sprawę prowadzi (albo już zamknęła) inna osoba
        if _zdejmij:
            # zdejmujemy sprawę z ekranu tej karty — po cichu, operatorka bierze następną
            st.session_state.ew_current_case = None
            st.session_state.ew_wsad_ready = ""
            st.session_state.messages = []
            st.session_state.chat_started = False
            st.session_state._autopilot_loaded = False
            st.session_state.current_start_pz = None
            st.session_state.chat_nrzam = None
            for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
                st.session_state.pop(_k, None)
            st.session_state["_ew_hb_t"] = 0
            _zdjeta = True
    except Exception:
        pass
    if _zdjeta:
        st.rerun()          # poza try — żeby przeładowanie ekranu nie zostało połknięte


def ew_get_fresh_case(grupa, op_name):
    """Pobierz case ŚWIEŻAK.
    
    Logika:
    1. Najpierw szuka NIEPRZELICZONEGO (autopilot_status=null/"")
    2. Jeśli brak — fallback do CALCULATED (przelicz ponownie)
    3. Pomija forum_action (czeka na uwolnienie)
    """
    skipped_ids = st.session_state.get("ew_skipped_ids", set())
    
    try:
        q = (db.collection(col("ew_cases"))
             .where("grupa", "==", grupa)
             .where("status", "==", "wolny")
             .limit(5000))
        all_free_raw = q.get()
        all_free_raw = sorted(all_free_raw, key=lambda d: d.to_dict().get("score", 0), reverse=True)
        # Case w WORECZKU telefonicznym NIE jest w puli standardu (obsługiwany telefonem, nie 2x).
        all_free = [d for d in all_free_raw if d.id not in skipped_ids
                    and not (d.to_dict() or {}).get("telefon_do_wykonania")]
        # PZ0 bez Delivered przed upływem 7 dni od zamówienia — jeszcze nie do obróbki (także świeżakiem)
        _dzis_f = datetime.now(pytz.timezone('Europe/Warsaw')).date()
        all_free = [d for d in all_free if ew_kategoria_kolejki(d.to_dict() or {}, _dzis_f)[0] is not None]
    except Exception:
        return None
    
    # Krok 1: nieprzeliczone (priorytet), Krok 2: fallback do calculated (przelicz ponownie)
    _lista = [(d, "nieprzeliczony") for d in all_free
              if (d.to_dict() or {}).get("autopilot_status") in (None, "", "bumped")]
    _lista += [(d, "calculated_recalc") for d in all_free
               if (d.to_dict() or {}).get("autopilot_status") == "calculated"]
    _ja = _ew_moja_sesja()
    doc = None
    fresh_source = None
    for _d, _zr in _lista[:40]:
        update_data = {
            "status": "przydzielony",
            "assigned_to": op_name,
            "assigned_at": firestore.SERVER_TIMESTAMP,
            "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP,
            "sesja_karty": _ja,
            "processed_via": "swiezak_pending",
        }
        if _zr == "calculated_recalc":
            update_data["autopilot_messages"] = firestore.DELETE_FIELD
        if ew_przejmij_wolna(_d.id, update_data):
            doc, fresh_source = _d, _zr
            break
    
    if not doc:
        return None
    
    data = doc.to_dict()
    data["_doc_id"] = doc.id
    data["_is_swiezak"] = True
    data["_swiezak_source"] = fresh_source
    if fresh_source == "calculated_recalc":
        data.pop("autopilot_messages", None)
    return data


def ew_count_fresh_available(grupa):
    """Licz nieprzeliczone + calculated casy w grupie."""
    try:
        q = (db.collection(col("ew_cases"))
             .where("grupa", "==", grupa)
             .where("status", "==", "wolny")
             .limit(5000))
        all_free = q.get()
        unprocessed = 0
        calculated = 0
        for d in all_free:
            _dd = d.to_dict() or {}
            if _dd.get("telefon_do_wykonania"):
                continue  # w woreczku → nie liczy się do puli standardu
            ap = _dd.get("autopilot_status")
            if ap in (None, "", "bumped"):
                unprocessed += 1
            elif ap == "calculated":
                calculated += 1
        return {"unprocessed": unprocessed, "calculated": calculated, "total": unprocessed + calculated}
    except Exception:
        return {"unprocessed": 0, "calculated": 0, "total": 0}


def ew_get_pool_diagnostics(grupa, op_name):
    """Diagnostyka puli casów — co się dzieje gdy operator dostaje 'Brak wolnych'."""
    skipped_ids = st.session_state.get("ew_skipped_ids", set())
    diag = {
        "grupa": grupa,
        "total_wolne": 0,
        "forum_action": 0,
        "nieprzeliczone": 0,
        "calculated_dla_mnie": 0,
        "calculated_dla_innych_TEL_ten_sam": 0,
        "calculated_dla_innych_TEL_inny": 0,
        "skipped_w_sesji": len(skipped_ids),
    }
    my_tel = get_phone_cfg(op_name)[0]
    try:
        q = (db.collection(col("ew_cases"))
             .where("grupa", "==", grupa)
             .where("status", "==", "wolny")
             .limit(5000))
        all_free = q.get()
        diag["total_wolne"] = len(all_free)
        
        for d in all_free:
            if d.id in skipped_ids:
                continue
            data = d.to_dict()
            if data.get("telefon_do_wykonania"):
                continue  # w woreczku → poza pulą standardu
            ap = data.get("autopilot_status")
            assigned = data.get("autopilot_assigned_to", "")
            
            if ap == "forum_action":
                diag["forum_action"] += 1
            elif ap in (None, "", "bumped"):
                diag["nieprzeliczone"] += 1
            elif ap == "calculated":
                if assigned == op_name:
                    diag["calculated_dla_mnie"] += 1
                elif assigned:
                    other_tel = get_phone_cfg(assigned)[0]
                    if other_tel == my_tel:
                        diag["calculated_dla_innych_TEL_ten_sam"] += 1
                    else:
                        diag["calculated_dla_innych_TEL_inny"] += 1
                else:
                    diag["nieprzeliczone"] += 1
    except Exception:
        pass
    return diag


def ew_restore_active_case(grupa, op_name):
    """Po ponownym wejściu (np. wywaliło przeglądarkę) — własna pobrana, niezakończona sprawa.
    🟥 Wcześniej szukało wśród DOWOLNYCH 10 spraw operatorki (także zakończonych) — przy dłuższej historii
    aktywna sprawa nie była znajdowana i „znikała” w statusie w toku."""
    try:
        return ew_moja_niedokonczona(grupa, op_name)
    except Exception:
        return None

TELEFON_CZEKAMY_H = 2   # umowny czas na wynik telefonu (godziny) — przed nim nie podbijamy


def _ew_wor_dokumenty(doc_id=None, nr=None):
    """Dokumenty sprawy w woreczku: po doc_id albo po numerze zamówienia."""
    _out = []
    try:
        if doc_id:
            _d = db.collection(col("ew_cases")).document(doc_id).get()
            if getattr(_d, "exists", False) and (_d.to_dict() or {}).get("telefon_do_wykonania"):
                _out.append((_d.id, _d.to_dict() or {}))
        if nr:
            for _d in db.collection(col("ew_cases")).where("numer_zamowienia", "==", str(nr)).limit(10).stream():
                _x = _d.to_dict() or {}
                if _x.get("telefon_do_wykonania") and _d.id not in [o[0] for o in _out]:
                    _out.append((_d.id, _x))
    except Exception:
        pass
    return _out


def _ew_telefon_swiezy(x, now=None):
    """Godzina zlecenia telefonu, jeśli od zlecenia NIE minął umowny czas (2h); inaczej None."""
    _z = _ew_wor_czas(x.get("telefon_flagged_at"))
    _now = now or datetime.now(pytz.timezone("Europe/Warsaw"))
    if _z and (_now - _z) < timedelta(hours=TELEFON_CZEKAMY_H) and (x.get("telefon_status") or "czeka") == "czeka":
        return _z
    return None


def ew_zdejmij_z_woreczka(doc_id=None, nr=None):
    """🟥 (30.11.2026) KAŻDE zakończenie sprawy tagiem zdejmuje ją z woreczka — bez względu na to, skąd przyszła
    (zwykła kolejka, woreczek, wsad odwrotny WA/MAIL/FORUM). Wyjątek: telefon zlecony < 2h temu i telefonistka
    jeszcze nie odpowiedziała → sprawa ZOSTAJE w woreczku (zwalniamy tylko blokadę karty)."""
    _n = 0
    for _id, _x in _ew_wor_dokumenty(doc_id, nr):
        _blok = {"woreczek_wziety_przez": firestore.DELETE_FIELD, "woreczek_wziety_at": firestore.DELETE_FIELD,
                 "woreczek_wziety_karta": firestore.DELETE_FIELD}
        try:
            _nr_x = str(_x.get("numer_zamowienia") or nr or "")
            if _ew_telefon_swiezy(_x) and not _ew_wor_odp_wspolna(_nr_x):
                _u0 = dict(_blok)
                _u0["woreczek_sprawdzono_at"] = firestore.SERVER_TIMESTAMP     # czekamy na wynik telefonu
                db.collection(col("ew_cases")).document(_id).update(_u0)
                continue
            _u = dict(_blok)
            _u.update({"telefon_do_wykonania": False, "telefon_status": "zrobiony"})
            db.collection(col("ew_cases")).document(_id).update(_u)
            _n += 1
        except Exception:
            pass
    return _n


def ew_naglowek_czekamy_na_telefon(nr):
    """Nagłówek dla AI, gdy telefon zlecono < 2h temu (dowolne źródło sprawy). Pusty, gdy nie dotyczy."""
    if not nr:
        return ""
    for _id, _x in _ew_wor_dokumenty(None, nr):
        _z = _ew_telefon_swiezy(_x)
        if _z:
            _do = _z + timedelta(hours=TELEFON_CZEKAMY_H)
            return ("[TELEFON — CZEKAMY NA WYNIK]\n"
                    f"Telefon w tej sprawie zlecono dziś o {_z.strftime('%H:%M')}. Umowny czas na wynik telefonu "
                    f"mija o {_do.strftime('%H:%M')}.\n"
                    "- FORUM_CONTEXT zawiera odpowiedź telefonisty albo klient przysłał nową informację → prowadź "
                    "sprawę normalnie.\n"
                    f"- Brak odpowiedzi i brak nowych informacji → do {_do.strftime('%H:%M')} NIE podbijasz wpisu, "
                    "NIE dzwonisz, NIE zlecasz telefonu ponownie i NIE piszesz do klienta. W INSTRUKCJI DLA "
                    f"OPERATORA napisz tylko: „📞 Czekamy na wynik telefonu (zlecony o {_z.strftime('%H:%M')}, "
                    f"umowny czas do {_do.strftime('%H:%M')})”. TAG bez zmian stanu (te same USTALENIA i ten sam "
                    "NEXT). Sprawa zostaje w woreczku.\n\n")
    return ""


def ew_complete_case(case_doc_id, result_tag=None, result_pz=None):
    upd = {"status": "zakonczony", "completed_at": firestore.SERVER_TIMESTAMP}
    if result_tag: upd["result_tag"] = result_tag
    if result_pz: upd["result_pz"] = result_pz
    db.collection(col("ew_cases")).document(case_doc_id).update(upd)

def ew_release_case(case_doc_id):
    db.collection(col("ew_cases")).document(case_doc_id).update({
        "status": "wolny",
        "assigned_to": None,
        "assigned_at": None,
    })

def ew_count_available(grupa):
    # Case'y w woreczku telefonicznym NIE liczą się do puli standardu (są obsługiwane telefonem).
    _docs = db.collection(col("ew_cases")).where("grupa", "==", grupa).where("status", "==", "wolny").limit(5000).get()
    _dz = datetime.now(pytz.timezone('Europe/Warsaw')).date()
    return sum(1 for d in _docs if not (d.to_dict() or {}).get("telefon_do_wykonania")
               or ew_woreczek_jak_standard(d.to_dict() or {}, _dz))

def _norm_ymd(v):
    """Data (str / date / Timestamp) → 'YYYY-MM-DD' albo None."""
    if not v:
        return None
    if isinstance(v, str):
        return v.strip()[:10]
    try:
        return v.strftime("%Y-%m-%d")
    except Exception:
        return str(v)[:10]

def _get_case_data_obrobki(doc_id):
    """Pobiera data_obrobki case'a z puli (do klasyfikacji z planu / poza planem)."""
    if not doc_id:
        return None
    try:
        d = db.collection(col("ew_cases")).document(doc_id).get()
        if getattr(d, "exists", False):
            return (d.to_dict() or {}).get("data_obrobki")
    except Exception:
        pass
    return None

def ew_log_completion(op_name, channel="standard", grupa=None, data_obrobki=None):
    """Trwała kronika zakończenia ruchu (przeżywa czyszczenie puli ew_cases).

    channel: 'standard' | 'wa' | 'mail' | 'forum' — rozróżnia ruch standardowy od
             wsadu odwrotnego (WA/MAIL/FORUM). cases_completed liczy WSZYSTKIE ruchy
             (standard+odwrotne) — to mianownik skuteczności; pola kanałowe to rozbicie.
    grupa:   DE/FR/UK/PL (grupa CASE'a) — do trwałego licznika grupowego gz_{grupa}.
    data_obrobki: dzień PLANU case'a ('YYYY-MM-DD'). == dziś → ruch „z planu" (gz_ rośnie).
             ≠ dziś lub brak → ruch „poza planem": operatorowi rośnie poza_planem (per RUCH,
             ten sam case kilka razy = tyle razy), a gz_ NIE rośnie — dzięki temu „% z planu
             na dziś" nie przekracza 100% (zaległości nie wpadają do dzisiejszego planu).

    Pola istniejące (cases_completed, completion_times) NIETKNIĘTE — tylko dokładamy.
    """
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    time_str = datetime.now(tz_pl).strftime("%H:%M")
    ch = channel if channel in ("standard", "wa", "mail", "forum") else "standard"
    on_plan = (_norm_ymd(data_obrobki) == today)   # case zaplanowany na DZIŚ?
    upd = {
        "cases_completed": firestore.Increment(1),
        "completion_times": firestore.ArrayUnion([time_str]),
        f"cases_completed_{ch}": firestore.Increment(1),
    }
    if grupa:
        upd["grupa"] = grupa
    if not on_plan:
        upd["poza_planem"] = firestore.Increment(1)   # ruch na case spoza DZISIEJSZEGO planu
    db.collection(col("ew_operator_stats")).document(today).collection("operators").document(op_name).set(upd, merge=True)
    # Trwały licznik grupowy (parent doc) — TYLKO gdy case był w DZISIEJSZYM planie.
    if grupa in ("DE", "FR", "UK", "PL", "UKPL") and on_plan:
        try:
            db.collection(col("ew_operator_stats")).document(today).set(
                {f"gz_{grupa}": firestore.Increment(1)}, merge=True
            )
        except Exception:
            pass

def ew_log_taken(op_name):
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    db.collection(col("ew_operator_stats")).document(today).collection("operators").document(op_name).set({
        "cases_taken": firestore.Increment(1),
    }, merge=True)

def ew_log_skipped(op_name, grupa=None):
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    db.collection(col("ew_operator_stats")).document(today).collection("operators").document(op_name).set({
        "cases_skipped": firestore.Increment(1),
    }, merge=True)
    # Trwały licznik grupowy pominięć (parent doc) — wg grupy CASE'a
    if grupa in ("DE", "FR", "UK", "PL", "UKPL"):
        try:
            db.collection(col("ew_operator_stats")).document(today).set(
                {f"gp_{grupa}": firestore.Increment(1)}, merge=True
            )
        except Exception:
            pass

# ── JEDNOLITY SLOWNIK WYNIKOW TELEFONU (operatorzy i telefonistki liczone tak samo) ──
#   ustalono_termin            — ustalono odbior / kuriera (telefon owocny)
#   ustalono_termin_na_termin  — klient umowil kontakt w innym terminie (sukces czesciowy)
#   nieodebral                 — nie odebral / poczta glosowa
#   nieproduktywne             — rozmowa byla, nic nie ustalono (takze zly numer, "nikt nic nie wie")
TEL_WYNIKI = ("ustalono_termin", "ustalono_termin_na_termin", "nieodebral",
              "nieproduktywne", "zwrot")
# Poza liczbą ROZMÓW (telefon się nie odbył), ale widoczne i do kontroli:
TEL_NIE_ROZMOWA = ("zly_numer", "brak_telefonu")
TEL_SKUTECZNE = ("ustalono_termin", "ustalono_termin_na_termin")

def _norm_wynik(w, kurier=False):
    """Stare oznaczenia (konkret/przelozenie/...) -> nowy slownik. Nowe zostawia bez zmian."""
    w = str(w or "").lower().strip()
    if w in TEL_WYNIKI:
        return w
    return {
        "konkret": "ustalono_termin",
        "przelozenie": "ustalono_termin_na_termin",
        "brak_kontaktu": "nieodebral",
        "poczta": "nieodebral",
        "kontakt_bez_konkretu": "nieproduktywne",
    }.get(w, "nieproduktywne")


# ── Domyślny język telefonu dla grupy kraju (gdy sprawa nie ma jawnego języka) ──
GRUPA_JEZYK = {"DE": "DE", "FR": "FR", "PL": "PL", "UK": "ENG", "UKPL": "ENG"}

def jezyk_sprawy(case=None, grupa=None):
    """Język, w którym trzeba rozmawiać: jawny z case'a, inaczej domyślny dla grupy kraju."""
    _j = ""
    if isinstance(case, dict):
        _j = str(case.get("telefon_jezyk") or "").upper().strip()
    return _j or GRUPA_JEZYK.get(str(grupa or "").upper(), "")

def moze_dzwonic(nick, case=None, grupa=None):
    """🟥 Prawo do wykonania telefonu = dzwoni=TAK ORAZ język sprawy w jego przypisanych językach.
    Sam checkbox nie wystarcza: osoba z ustawionym PL, pracująca dziś w grupie DE, w niemieckiej
    sprawie NIE dzwoni — tylko zleca. Zwraca (bool, jezyk_sprawy, jezyki_operatora)."""
    _dzw, _jez, _ = get_phone_cfg(nick)
    _js = jezyk_sprawy(case, grupa)
    if not _dzw:
        return False, _js, _jez
    if not _jez:
        return False, _js, _jez          # brak ustawionych języków = nie dzwoni
    return (_js in _jez if _js else False), _js, _jez


def ew_log_phone(op_name, numer, wynik, grupa=None, kurier_ustalony=False,
                 zrodlo="operator_dzwoniacy", pz=None, typ_towaru=None,
                 kurier_przewoznik=None, jezyk=None, zlecenie_post_id=None,
                 tresc=None, link=None, post_id=None, zlec_po_tel=None):
    """Trwały log TELEFONU — osobny ruch, NIE wpada do cases_completed („przerobione").
    Źródło prawdy modułu Telefony. Liczniki naliczają się od wdrożenia (brak historii).

    wynik: 'brak_kontaktu' | 'kontakt_bez_konkretu' | 'przelozenie' | 'konkret'
           (efektywny = 'konkret'; diamentofon = konkret + kurier — dopinany po numerze w Wieżowcu)
    kurier_ustalony: telefon dobił do zlecenia kuriera (kandydat na diamentofon).
    zrodlo: 'operator_dzwoniacy' (śledzony imiennie) | 'telefonista_zewn' (kubełek per kraj).
    """
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    time_str = datetime.now(tz_pl).strftime("%H:%M")
    w = _norm_wynik(wynik, kurier_ustalony)   # jednolity slownik statusow
    zr = zrodlo if zrodlo in ("operator_dzwoniacy", "telefonista_zewn") else "operator_dzwoniacy"
    doc = {
        "numer_zamowienia": str(numer or "").strip(),
        "operator": op_name,
        "grupa": grupa or "?",
        "wynik": w,
        "efektywny": (w == "konkret"),
        "kurier_ustalony": bool(kurier_ustalony) and (w == "konkret"),
        "zrodlo": zr,
        "jezyk": (jezyk or "").upper(),
        "zlecenie_post_id": str(zlecenie_post_id or ""),   # zlecenie, ktore wyslalo sprawe do woreczka
        "tresc": str(tresc or "")[:400],       # 🟥 USTALENIA 1:1 — to, co operator wpisał
        "link": link or "",                    # link do wpisu na forum (jeśli powstał)
        "post_id": str(post_id or ""),
        "zlec_po_tel": str(zlec_po_tel or ""),   # zlecenie, które POWSTAŁO po tym telefonie
        "pz": pz or "",
        "typ_towaru": typ_towaru or "",
        "kurier_przewoznik": kurier_przewoznik or "",
        "data_str": today,
        "godzina": time_str,
        "created_at": firestore.SERVER_TIMESTAMP,
    }
    _res_tel = db.collection(col("ew_phone_log")).document(today).collection("calls").add(doc)
    try:
        # numer wpisu został już użyty — czyścimy, żeby nie przykleił się do kolejnej rozmowy
        st.session_state.pop("_ost_wpis_forum", None)
    except Exception:
        pass
    return _res_tel


def _wykryte_odp_telefonistow(forum_ctx):
    """Z tekstu FORUM_CONTEXT wyciąga autorów wpisów będących GRUPĄ telefonistów.
    Format linii: "  [data] AUTOR → ODBIORCA: treść". Imion z wnętrza grupy nie znamy —
    liczymy per grupa (Telefoniści_DE/FR/PL/ENG)."""
    if not forum_ctx:
        return []
    _out = []
    for _ln in str(forum_ctx).split("\n"):
        # "  [YYYY-MM-DD HH:MM] AUTOR → ODBIORCA: treść"  (godzina bywa nieobecna → "?")
        _m = re.match(r'\s*\[\s*(\d{4}-\d{2}-\d{2})?[ T]?(\d{2}:\d{2})?[^\]]*\]\s*([^→>]+?)\s*(?:→|->)', _ln)
        if not _m:
            continue
        _aut = _m.group(3).strip()
        # Autor bywa w formie "Telefonisci_PL(anna)" — grupa + KONKRETNA OSOBA.
        _osoba = ""
        _mo = re.match(r'^([^(]+)\(([^)]+)\)\s*$', _aut)
        if _mo:
            _aut, _osoba = _mo.group(1).strip(), _mo.group(2).strip()
        if _aut.lower().startswith("telefoni"):
            _out.append((_aut, _osoba, _m.group(1) or "", _m.group(2) or ""))
    return _out


def ew_pending_do_oceny(numer, dni_wstecz=7):
    """Telefony telefonistek ze statusem 'do_oceny' dla danego zamówienia — czytane z LOGU,
    nie z pamięci sesji. Dzięki temu ocena jest możliwa także po przeładowaniu strony
    czy przez innego operatora — nic nie zostaje bez możliwości domknięcia."""
    _tz = pytz.timezone('Europe/Warsaw')
    _out = []
    _nr = str(numer or "").strip()
    if not _nr:
        return _out
    for _i in range(dni_wstecz):
        _ds = (datetime.now(_tz) - timedelta(days=_i)).strftime("%Y-%m-%d")
        try:
            for _d in db.collection(col("ew_phone_log")).document(_ds).collection("calls") \
                       .where("numer_zamowienia", "==", _nr).limit(30).stream():
                _v = _d.to_dict() or {}
                if _v.get("wynik") == "do_oceny":
                    _out.append({"dzien": _ds, "id": _d.id, "numer": _nr,
                                 "godzina": _v.get("godzina", ""), "grupa_tel": _v.get("operator", "")})
        except Exception:
            pass
    _out.sort(key=lambda r: f'{r["dzien"]} {r["godzina"]}')
    return _out


def ew_apply_tel_forum_wynik(ai_text, grupa_sprawy=None, numer=None):
    """AI ocenia treść wpisów telefonistek:
       TEL_FORUM_WYNIK=<brak_telefonu|nieodebral|ustalono_termin|ustalono_termin_na_termin|nieproduktywne>[|KURIER]
    Może wystąpić WIELE takich linii — po jednej na nierozliczony wpis. Nieocenione telefony
    bierzemy z LOGU (nie z sesji), więc ocena działa też po przeładowaniu i u innego operatora."""
    if not ai_text:
        return None
    _mk = list(re.finditer(r'TEL_FORUM_WYNIK\s*=\s*([a-zA-Z_]+)(\s*\|\s*KURIER)?', ai_text))
    if not _mk:
        return None
    _pend = ew_pending_do_oceny(numer) if numer else (st.session_state.get("_tel_forum_pending") or [])
    if not _pend:
        return None
    _zrobione = []
    for _i, _m in enumerate(_mk):
        if _i >= len(_pend):
            break
        _w = _m.group(1).strip().lower()
        if _w != "brak_telefonu" and _w not in TEL_WYNIKI:
            _w = _norm_wynik(_w)
        _k = _pend[_i]
        _doc = db.collection(col("ew_phone_log")).document(_k["dzien"]).collection("calls").document(_k["id"])
        try:
            if _w == "brak_telefonu":
                # 🟥 NIGDY nie kasujemy faktu — wpis zostaje, tylko oznaczony jako „nie rozmowa".
                _doc.update({"wynik": "bez_rozmowy", "efektywny": False})
            else:
                _doc.update({"wynik": _w, "efektywny": _w in TEL_SKUTECZNE,
                             "kurier_ustalony": bool(_m.group(2))})
            _zrobione.append(_w)
        except Exception:
            pass
    if _zrobione:
        st.session_state["_tel_forum_pending"] = []
    return _zrobione[0] if _zrobione else None


def _diag_autorzy_forum(forum_ctx):
    """Wszyscy autorzy wpisów widziani w FORUM_CONTEXT — do diagnostyki w interfejsie."""
    _out = []
    for _ln in str(forum_ctx or "").split("\n"):
        _m = re.match(r'\s*\[[^\]]*\]\s*([^→>]+?)\s*(?:→|->)', _ln)
        if _m:
            _out.append(_m.group(1).strip())
    return _out


def _rodzaj_wpisu(tekst):
    """Czy wpis telefonistki to RELACJA Z TELEFONU, czy coś innego.
    Zwraca None, jeśli to telefon; inaczej powód wykluczenia.

    Telefonistki obsługują też kanały pisemne — wklejają WhatsAppa i eBay, potwierdzają
    anulowania, proszą o zamówienie kuriera. To praca, ale NIE telefon i nie może
    trafiać do statystyk telefonicznych ani do kolejki oceny."""
    _t = " " + re.sub(r"\s+", " ", str(tekst or "").lower()).strip() + " "
    _goly = _t.strip()
    if not _goly:
        return "pusty"

    # 1) samo potwierdzenie — „ok", „done", „przyjęte"
    if len(_goly) <= 12 and re.fullmatch(r"[\s\.\-!]*(ok|okej|done|przyjete|przyjęte|jasne|dziekuje|dziękuję)[\s\.\-!]*", _goly):
        return "potwierdzenie"

    # 2) treść z INNEGO KANAŁU — cytat wiadomości klienta
    if re.match(r"^\s*(wa|whatsapp|ebay|mail|email|e-mail)\b", _goly) \
       or _t.count("napisal na wa") or _t.count("napisał na wa") \
       or _t.count("na ebay napisal") or _t.count("na ebay napisał") \
       or _t.count("pisze na wa") or _t.count("wiadomosc z ebay") \
       or (_t.count("ebay") and not _t.count("dzwoni") and not _t.count("odbiera")):
        return "inny_kanal"

    # 3) anulowanie delegacji — telefon przestał być potrzebny
    if _t.count("anulowanie delegacji") or _t.count("telefon nie jest juz potrzebny") \
       or _t.count("telefon nie jest już potrzebny") or _t.count("jest nieaktualna"):
        return "anulowanie"

    # 4) sama prośba o działanie, bez relacji z rozmowy
    if (_t.count("napiszcie do niego") or _t.count("prosze o odbior kurier")
            or _t.count("proszę o odbiór kurier")) \
       and not _t.count("dzwoni") and not _t.count("odbiera") and not _t.count("poczta"):
        return "prosba_o_dzialanie"

    return None


def _oznaczenia_wpisu(_t):
    """Oznaczenia obok statusu — mogą wystąpić razem z KAŻDYM wynikiem.
    Wpis „od wtorku gotowe, prosi o maila z instrukcją" = ustalono_termin + instrukcja."""
    _out = []
    def _ma(*f):
        return any(s in _t for s in f)
    if _ma("instrukcj", "instruction", "jak zapakowac", "jak spakowac", "packing"):
        _out.append("instrukcja_pakowania")
    if _ma("maila", "mailem", "e-mail", "email", "@", "wysla zdjecie", "dosle zdjecie",
           "prosi o mail", "send email", "wysłać na"):
        _out.append("wymaga_maila")
    if _ma("formularz", "reklamacj", "ekspertyz"):
        _out.append("kontakt_ze_sprzedawca")
    if _ma("anulowan", "anulowac", "odwolac odbior", "nikogo nie bedzie"):
        _out.append("anulowanie_odbioru")
    if _ma("prosze o upsa", "proszę o upsa", "prosze o odbior", "proszę o odbiór",
           "prosze o kuriera", "proszę o kuriera", "zamowcie kuriera", "prosze o fedex"):
        _out.append("prosba_o_kuriera")
    if _ma("ebay", "allegro", "na wa", "whatsapp", "wiadomosci na", "inny adres",
           "musimy sobie poradzic"):
        _out.append("zmiana_kanalu")
    return _out


def _klasyfikuj_wpis(tekst):
    """Rozpoznaje wynik rozmowy z treści wpisu telefonistki.
    Zwraca (wynik, kurier, pewne, oznaczenia).

    Kolejność ma znaczenie: brak rozmowy → brak kontaktu → martwy numer/bez wartości →
    umówiony kolejny kontakt (kotwica) → konkretny termin odbioru.
    Wzorce pochodzą z prawdziwych wpisów telefonistek."""
    _t = " " + re.sub(r"\s+", " ", str(tekst or "").lower()) + " "
    if not _t.strip():
        return None, False, False, []
    _ozn = _oznaczenia_wpisu(_t)

    def _ma(*f):
        return any(s in _t for s in f)

    # 0) 🟥 SKRÓTY TELEFONISTEK — jednoznaczne, rozstrzygają od razu.
    #    Pisane różnie: TEL_NIEODEBR, Tel_nieodebr, #tel nieodebrany.
    if _ma("nieodebr", "nie_odebr", "tel_nieodeb", "nieodeb"):
        return "nieodebral", False, True, _ozn
    if _ma("tel_odebr", "tel odebr", "odebr "):
        # rozmowa BYŁA — o wyniku decydują dalsze reguły, ale telefon na pewno się odbył
        _t = _t + " __odebrano__ "

    # 1) wpis NIE relacjonuje rozmowy (zapowiedź, nie relacja)
    if _ma("przyjmuj", "przyjmę", "przyjmuje", "biore na siebie", "biorę na siebie") \
       and not _ma("dzwonilam", "dzwoniłam", "dzwonili", "rozmaw", "odebra", "nie odbiera",
                   "called", "picking up"):
        return "brak_telefonu", False, True, _ozn

    # 2) BRAK KONTAKTU — nie odebrał, poczta, odrzucone
    # 🟥 Samo „poczta" NIE mówi, czy telefonistka się nagrała — to nieproduktywne.
    #    Dopiero „nagrałam się" niesie informację: klient dostał komunikat.
    if _ma("nagralam sie", "nagrałam się", "nagralam", "nagrałam", "zostawilam wiadomosc",
           "zostawiłam wiadomość", "zostawilam wiad"):
        return "nieodebral", False, True, _ozn
    if re.fullmatch(r"[\s\.\-!]*(tel_)?poczta[\s\.\-!]*", _t.strip()):
        return "nieproduktywne", False, True, _ozn

    if _ma("nie lacz", "nie łącz", "zajete", "zajęte", "odrzucaly polaczenie", "odrzucały połączenie",
           "nie idzie polaczenie", "nie przechodzi",
           "nie odbiera", "nie odebra", "nie odbierał", "nie odbiral", "brak kontaktu",
           "poczta", "nagralam sie", "nagrałam się", "zostawilam wiadomosc", "zostawiłam wiadomość",
           "sekretarka", "odrzuca polaczenie", "odrzuca połączenie", "not picking up",
           "no answer", "still not picking", "skrzynka"):
        return "nieodebral", False, True, _ozn

    # 3) 🟥 ZŁY NUMER — wybranie numeru to NIE wykonanie telefonu.
    #    Osobna kategoria: zlecenie zostaje zamknięte, ale rozmowa się nie liczy.
    #    Liczy się dopiero, gdy telefonistka wskaże inny numer albo pokaże, że szukała.
    if _ma("nummer nicht vergeben", "kein anschluss", "nicht vergeben", "falsche nummer",
           "incorrect number", "wrong number", "zly numer", "zły numer",
           "oba telefony nieprawidlowe", "numer nalezy", "numer należy", "nie ten numer"):
        return "zly_numer", False, True, _ozn

    # 3a) NIEPRODUKTYWNE — rozmowa bez wartości dla ściągnięcia części

    if _ma("nieprawidlow",
           "nieprawidłow", "bledny numer", "błędny numer", "nie ten numer", "numer nalezy",
           "numer należy", "inna osoba", "nie da sie dogadac", "dogadac", "nikt nic nie wie",
           "na urlopie", "nie ma nikogo",
           "cancelled the phone call", "rozlaczyl", "rozłączył") \
       or re.search(r"\bnn\b(?!\w)", _t) and _ma("w necie", "adres nn", "brak danych"):
        return "nieproduktywne", False, True, _ozn

    _kur = _ma("kurier", "kuriera", "kurierem", "pickup", "pick up", "dpd", "dhl", "gls", "ups")
    # skrót „ups zam na 06.08" / „zam na" = kurier zamówiony na datę → konkret
    if _ma("zam na", "zamowiony na", "zamówiony na", "zam. na") and re.search(r"\d{1,2}[.,/]\d{1,2}", _t):
        return "ustalono_termin", True, True, _ozn

    # 🟥 Odmowa zwrotu STAREJ części — rozmowa nic nie dała dla ściągnięcia austauschu.
    if _ma("nie odda", "nie zwroci", "nie zwróci", "nie chce oddac", "nie chce oddać",
           "odmawia zwrotu", "nie zamierza"):
        return "nieproduktywne", False, True, _ozn

    # 3c) 🟥 ZWROT — klient rezygnuje z wymiany i oddaje NASZ towar.
    #     Telefon się LICZY (jasny komunikat), ale to nie jest termin odbioru starej części.
    if _ma("zwrot towaru", "zwrot pieniedzy", "zwrot pieniędzy", "rückerstattung", "ruckerstattung",
           "nie chce nowej", "nie chcę nowej", "keinen neuen", "moechte keinen", "möchte keinen",
           "odsyla nowa", "odsyła nową", "rezygnuje",
           # odmiany czasownikowe — telefonistki piszą swobodnie
           "chce zwrocic", "chce zwrócić", "chce oddac", "chce oddać", "chce odeslac",
           "chce odesłać", "odsyla", "odsyła", "zwraca nam", "zwroci nam", "zwróci nam",
           # wadliwy towar = rezygnacja z wymiany
           "popsute", "popsuty", "uszkodzon", "wadliw", "nie dziala", "nie działa",
           "cos jest nie tak", "coś jest nie tak", "defekt", "kaputt"):
        return "zwrot", _kur if "_kur" in dir() else False, True, _ozn

    # 3b) DATA NIEPEWNA — „prawdopodobnie jutro będzie gotowe, ale da znać"
    #     Klient nie potwierdził, więc to obietnica kontaktu, nie ustalony termin.
    if _ma("prawdopodobnie", "chyba", "moze bedzie", "może będzie", "da znac", "da znać",
           "odezwie sie", "odezwie się", "jeszcze da", "ma dac znac", "ma dać znać"):
        return "ustalono_termin_na_termin", _kur, True, _ozn

    # 4) 🟥 TERMIN NA TERMIN = data NASZEGO KOLEJNEGO KONTAKTU (kiedy mamy wrócić),
    #    a NIE data odbioru skrzyni. Odbiór to „ustalono_termin".
    if _ma("prosza o telefon", "proszą o telefon", "prosza o tel", "proszą o tel",
           "prosi o telefon w", "mamy zadzwonic", "mamy zadzwonić", "zadzwonic w",
           "zadzwonić w", "dopytac", "dopytać", "prosi o kontakt w"):
        return "ustalono_termin_na_termin", _kur, True, _ozn

    # „nie ma osoby / trzeba jutro próbować" — rozmowa bez wartości, mimo słowa „jutro"
    # 🟥 „trzeba jutro próbować" = JEST termin kolejnego kontaktu.
    #    Odróżnić od „na urlopie" — tam nie wiadomo kiedy wróci, więc nieproduktywne.
    if _ma("na urlopie", "nie ma nikogo kto") and not _ma("jutro", "kotwica"):
        return "nieproduktywne", False, True, _ozn
    if _ma("trzeba jutro", "probowac jutro", "próbować jutro"):
        return "ustalono_termin_na_termin", False, True, _ozn
    if _ma("nie ma dzis osoby", "nie ma dziś osoby") and not _ma("jutro", "kotwica"):
        return "nieproduktywne", False, True, _ozn

    # sama „kotwica DD.MM" bez innych słów = umówiony kolejny kontakt
    if _ma("kotwica") and re.search(r"\d{1,2}[.,/]\d{1,2}", _t):
        return "ustalono_termin_na_termin", _kur, True, _ozn

    if _ma("kotwica", "prosi o kontakt", "prosi o telefon", "contact them", "check back",
           "jeszcze nie wybudowa", "nie wie kiedy", "jeszcze nie gotow", "nie dadza rady",
           "nie dadzą rady", "za tydzien", "za tydzień", "pod koniec sierpnia", "trzeba jutro",
           "prosza o kontakt", "proszą o kontakt", "kontakt 0", "kontakt pod",
           "o konatk", "prosi o konatk", "kontak "):   # literówki telefonistek
        return "ustalono_termin_na_termin", _kur, True, _ozn

    # 5) KONKRETNY TERMIN / GOTOWOŚĆ
    if _ma("oddzwaniaja", "oddzwaniają", "oddzwonil", "oddzwonił",
           "abgeholt werden", "abholung", "ist fertig", "zur abholung", "kann abgeholt",
           "gotowa do odbioru", "gotowe do odbioru", "gotowa", "gotowe", "ready for collection",
           "ready to ship", "zapakowa", "spakowa", "odbior", "odbiór", "zamowion", "zamówion",
           "we can order pickup", "adres odbioru", "kurier jutro", "zwrot na", "zwrot towaru",
           "potwierdzil", "potwierdził", "confirmed", "will pack"):
        return "ustalono_termin", _kur, True, _ozn

    return None, False, False, _ozn


def _dni_robocze_od(_dt_od, _dt_do):
    """Ile DNI ROBOCZYCH minelo miedzy dwoma datami (weekend sie nie liczy)."""
    if not _dt_od or not _dt_do or _dt_do <= _dt_od:
        return 0
    _n, _c = 0, _dt_od.date()
    while _c < _dt_do.date() and _n < 60:
        _c += timedelta(days=1)
        if _c.weekday() < 5:
            _n += 1
    return _n


def _nasze_id_zlecen(numer, dni_wstecz=30):
    """🟥 Numery postow NAJSWIEZSZEGO zlecenia dla zamowienia + jego podbic.

    Telefon moze byc zlecany kilka razy — interesuje nas TYLKO ostatnia prosba. Wczesniejsze
    zlecenia to zamkniety rozdzial: odpowiedzi pod nimi naleza do historii i NIE sa biezaca praca.
    Bez tego kazde dotkniecie sprawy wciagalo cala historie watku."""
    _tz = pytz.timezone('Europe/Warsaw')
    _nr = str(numer or "").strip()
    if not _nr:
        return {}
    _wszystkie = []
    for _i in range(dni_wstecz):
        _ds = (datetime.now(_tz) - timedelta(days=_i)).strftime("%Y-%m-%d")
        try:
            for _d in db.collection(col("ew_phone_log")).document(_ds).collection("delegacje") \
                       .where("numer_zamowienia", "==", _nr).limit(30).stream():
                _v = _d.to_dict() or {}
                _pid = str(_v.get("id_postu") or "").strip()
                if _pid:
                    _wszystkie.append({
                        "id": _pid,
                        "typ": _v.get("typ") or "zlecenie",
                        "kiedy": f'{_ds} {_v.get("godzina", "00:00")}',
                    })
        except Exception as _e:
            # 🟥 Nie wyciszamy. Brak indeksu/uprawnień = ZERO znalezionych zleceń,
            #    a wtedy żadna odpowiedź telefonistki się nie zapisze.
            try:
                st.session_state["_diag_zlec_blad"] = str(_e)[:160]
            except Exception:
                pass
    if not _wszystkie:
        return {}
    _wszystkie.sort(key=lambda r: r["kiedy"])
    # najświeższe ZLECENIE (nie podbicie) wyznacza aktualną prośbę
    _zl = [r for r in _wszystkie if r["typ"] == "zlecenie"]
    if not _zl:
        _zl = _wszystkie
    _akt = _zl[-1]
    _out = {_akt["id"]: {"typ": "zlecenie", "kiedy": _akt["kiedy"]}}
    # podbicia PO tym zleceniu należą do tej samej prośby
    for _r in _wszystkie:
        if _r["typ"] == "ponaglenie" and _r["kiedy"] >= _akt["kiedy"]:
            _out[_r["id"]] = {"typ": "ponaglenie", "kiedy": _r["kiedy"]}
    return _out


def ew_log_ponaglenia_bota(numer, grupa=None):
    """🟥 Ponaglenia od chatoszturka powstają W NOCY, poza sesją operatora — autopilot pisze
    je wprost na forum. Bez tego historia sprawy jest niepełna: widać zlecenie i odpowiedź,
    ale nie widać, ile razy sprawa była ponaglana."""
    try:
        _posty = ostatnie_posty(numer)
    except Exception:
        return 0
    if not _posty:
        return 0
    _nr = str(numer or "").strip()
    if not _nr:
        return 0
    _tz = pytz.timezone('Europe/Warsaw')
    _ile = 0
    for _p in _posty:
        # 🟥 Wpis bota jest podpisany „OPERATORZY_DE (chatoszturek)", a _rozbij_autora
        #    przenosi nazwę z nawiasu do pola Osoba. Szukanie tylko w Autorze nigdy
        #    nie trafiało — dlatego wpisy chatoszturka nie trafiały do rejestru.
        _aut = str(_p.get("Autor") or "").strip().lower()
        _os_p = str(_p.get("Osoba") or "").strip().lower()
        _txt = str(_p.get("Tekst") or "")
        # 🟥 Zapamiętane wpisy obejmują teraz WSZYSTKIE wątki sprawy (kurier, reklamacja…).
        #    Ponaglenia telefoniczne są tylko w wątkach CZATOSZTUR_DE/FR/UK/PL — inaczej
        #    ponaglenie z wątku kurierskiego czy reklamacyjnego trafiłoby do rejestru telefonów.
        _cel_p = str(_p.get("Cel") or "").upper()
        if _p.get("Wlasny"):
            continue
        if _cel_p and (not _cel_p.startswith("CZATOSZTUR_") or _cel_p == "CZATOSZTUR_REKLAMACJE"):
            continue
        if "chatoszturek" not in _aut and "chatoszturek" not in _os_p:
            continue
        # 🟥 Autopilot pisze DWA rodzaje wpisów: ponaglenia ORAZ pełne delegacje telefonu.
        #    Oba muszą trafić do rejestru, inaczej odpowiedź telefonistki podpina się
        #    do starego zlecenia sprzed dni i czas reakcji wychodzi absurdalny.
        _jest_pon = bool(re.search(r"ponawiamy pro[śs]b|ponownie prosimy|prosimy o aktualizacj",
                                   _txt, re.IGNORECASE))
        _jest_del = bool(re.search(r"delegacja telefonu", _txt, re.IGNORECASE))
        # zapisujemy każdy telefoniczny wpis bota — odsiew przy wyświetlaniu
        if not (_jest_pon or _jest_del):
            continue
        _pid = str(_p.get("Id") or "").strip()
        if not _pid:
            continue
        _czas = str(_p.get("Czas") or "")
        _dzien = _czas[:10] or datetime.now(_tz).strftime("%Y-%m-%d")
        _godz = _czas[11:16] or "00:00"
        try:
            # duplikat sprawdzamy w 14 dniach — wpis bota może być starszy niż dzisiejszy dzień
            _dubel = False
            for _i_b in range(14):
                _ds_b = (datetime.now(_tz) - timedelta(days=_i_b)).strftime("%Y-%m-%d")
                _juz = db.collection(col("ew_phone_log")).document(_ds_b).collection("delegacje") \
                         .where("numer_zamowienia", "==", _nr).limit(30).stream()
                if any(str((_d.to_dict() or {}).get("id_postu") or "") == _pid for _d in _juz):
                    _dubel = True
                    break
            if _dubel:
                continue
            # czy w tej sprawie jest już JAKIKOLWIEK wpis telefoniczny (14 dni wstecz)
            _byl_wpis = False
            for _i_h in range(14):
                _ds_h = (datetime.now(_tz) - timedelta(days=_i_h)).strftime("%Y-%m-%d")
                try:
                    _h = db.collection(col("ew_phone_log")).document(_ds_h).collection("delegacje") \
                           .where("numer_zamowienia", "==", _nr).limit(5).stream()
                    if any(True for _ in _h):
                        _byl_wpis = True
                        break
                except Exception:
                    pass
            db.collection(col("ew_phone_log")).document(_dzien).collection("delegacje").add({
                "numer_zamowienia": _nr,
                # 🟥 Jeśli w tej sprawie JUŻ JEST jakikolwiek wpis telefoniczny (nasz albo bota),
                #    kolejny wpis automatu to PODBICIE, nie nowe zlecenie. Bez tego każde nocne
                #    ponaglenie tworzyło osobny wiersz i tabela puchła.
                "typ": ("zlecenie" if (_jest_del and not _byl_wpis) else "ponaglenie"),
                "zlecil": "chatoszturek (automat)", "zlecil_dzwoniacy": False,
                "grupa": grupa or "?",
                "do_kogo": (str(_p.get("Do_kogo") or _p.get("UserToName") or "").strip()
                            or ("Telefoniści_" + str(grupa or "").upper() if grupa else "")),
                "id_postu": _pid, "link": "", "tresc": _txt[:300],
                "data_str": _dzien, "godzina": _godz, "bot": True,
                "created_at": firestore.SERVER_TIMESTAMP,
            })
            _ile += 1
        except Exception:
            pass
    return _ile


def ew_log_telefonista_calls(numer, forum_ctx, doc_id=None, grupa=None):
    """Zapisuje telefon telefonistki TYLKO wtedy, gdy jej odpowiedź wisi POD NASZYM wpisem
    zlecenia (albo pod jego podbiciem). Powiązanie idzie po numerach wpisów z forum —
    nie po godzinach i nie po samej obecności w wątku.

    Dzięki temu: wpis bez odpowiedzi zostaje przy „czeka", a historyczne odpowiedzi na cudze
    prośby nie tworzą kolejki „do oceny"."""
    try:
        _posty = ostatnie_posty(numer)
    except Exception:
        _posty = []
    if not _posty:
        return 0
    _nasze = _nasze_id_zlecen(numer)
    try:
        st.session_state["_diag_ile_zlecen"] = len(_nasze)
    except Exception:
        pass
    if not _nasze:
        return 0                      # nie mamy zlecenia → nie ma czego domykać

    # nasze wpisy obecne w wątku (po numerze) — z ich ścieżkami zagnieżdżenia
    _nasze_w_watku = {}
    for _p in _posty:
        _pid = str(_p.get("Id") or "")
        if _pid in _nasze:
            _nasze_w_watku[_pid] = _p

    _ref = db.collection(col("ew_cases")).document(doc_id) if doc_id else None
    _stare = set()
    if _ref is not None:
        try:
            _stare = set((_ref.get().to_dict() or {}).get("tel_forum_sygnatury") or [])
        except Exception:
            _stare = set()

    _tz = pytz.timezone('Europe/Warsaw')
    _today = datetime.now(_tz).strftime("%Y-%m-%d")
    _pending, _nowe_sygn, _ile = [], [], 0

    for _p in _posty:
        _aut = str(_p.get("Autor") or "").strip()
        if not _aut.lower().startswith("telefoni"):
            continue
        # 🟥 pod KTÓRE nasze zlecenie podpięta jest ta odpowiedź?
        _rodzic = None
        _do_odp = str(_p.get("Do_Odpid") or "")
        if _do_odp in _nasze:
            _rodzic = _do_odp
        else:
            _h = str(_p.get("Hierarchy") or "")
            for _pid, _np in _nasze_w_watku.items():
                _hn = str(_np.get("Hierarchy") or "")
                if _hn and _h and _h.startswith(_hn) and str(_p.get("Id")) != _pid:
                    _rodzic = _pid
                    break
        if not _rodzic:
            continue                  # odpowiedź nie dotyczy naszego zlecenia — pomijamy

        _osoba = str(_p.get("Osoba") or "").strip()
        _czas = str(_p.get("Czas") or "")
        _dzien = _czas[:10] or _today
        _godz = _czas[11:16] or datetime.now(_tz).strftime("%H:%M")
        # 🟥 Odpowiedź sprzed kilku dni roboczych to historia, nie bieżąca praca operatora.
        try:
            _d_odp = _tz.localize(datetime.strptime(f"{_dzien} {_godz}", "%Y-%m-%d %H:%M"))
            if _dni_robocze_od(_d_odp, datetime.now(_tz)) > 5:
                continue
        except Exception:
            pass
        # 🟥 DUPLIKAT: ta sama osoba, ta sama treść, ta sama sprawa = jeden telefon
        #    zaraportowany dwa razy (np. odpowiedź na delegację i na ponaglenie).
        #    Rozpoznajemy po treści, bo odstęp bywa i pół godziny.
        _tresc_norm = re.sub(r"\s+", " ", str(_p.get("Tekst") or "").lower()).strip()[:120]
        # 🟥 Dwie PRÓBY to dwa telefony — nawet z identyczną treścią („nie odbiera" rano
        #    i po południu). Rozstrzyga GODZINA wpisu: ta sama treść w tym samym kwadransie
        #    to duplikat (odpowiedź na delegację i na ponaglenie), później to druga próba.
        # 🟥 Każda odpowiedź na forum to OSOBNY wpis o własnym numerze — dwie odpowiedzi
        #    tej samej osoby w tej samej sprawie to DWA telefony. Duplikatem jest tylko
        #    ten sam wpis odczytany ponownie, dlatego klucz zawiera ID wpisu.
        _kwadrans = f"{_dzien} {_godz[:3]}{int(_godz[3:5]) // 15 if len(_godz) >= 5 else 0}"
        _sygn_tresc = f"D|{_aut}|{_osoba}|{_tresc_norm}|{_kwadrans}|{_pid}"
        if _tresc_norm and (_sygn_tresc in _stare or _sygn_tresc in _nowe_sygn):
            continue
        _sygn = f"{_p.get('Id')}"
        if _sygn in _stare:
            continue
        # 🟥 Jasny komunikat rozpoznajemy OD RAZU — kolejka ręczna zostaje dla niejasnych.
        # 🟥 Najpierw: czy to w ogóle telefon? Cytat z WA/eBay, „ok", anulowanie —
        #    to praca telefonistki, ale nie rozmowa. Nie tworzymy z tego telefonu.
        _rodzaj = _rodzaj_wpisu(_p.get("Tekst"))
        if _rodzaj in ("potwierdzenie", "inny_kanal", "anulowanie", "prosba_o_dzialanie", "pusty"):
            continue                      # to w ogóle nie jest praca telefoniczna
        _wyn_auto, _kur_auto, _pewne, _ozn_auto = _klasyfikuj_wpis(_p.get("Tekst"))
        # 🟥 „przyjmę, zadzwonię po południu" ORAZ zły numer ZAPISUJEMY — jest ślad pracy,
        #    ale poza liczbą rozmów (telefon się nie odbył). Widoczne w kontroli. — nie ma telefonu
        if not _pewne:
            _wyn_auto = None
        try:
            # 🟥 Rozmowa NALEŻY DO DNIA, W KTÓRYM SIĘ ODBYŁA (data wpisu na forum).
            #    Telefonistka, która dzwoniła w piątek, ma to rozliczone w piątek — nawet gdy
            #    operator przerobił sprawę w poniedziałek. Dzień przerobienia zostaje osobno.
            _res = db.collection(col("ew_phone_log")).document(_dzien).collection("calls").add({
                "numer_zamowienia": str(numer or "").strip(),
                "operator": _aut,
                "osoba": _osoba,
                "grupa": grupa or "?",
                "wynik": _wyn_auto or "do_oceny",
                "efektywny": bool(_wyn_auto) and _wyn_auto in TEL_SKUTECZNE,
                "kurier_ustalony": bool(_kur_auto),
                "ocena_zrodlo": ("auto" if _wyn_auto else ""),
                "oznaczenia": _ozn_auto,          # co trzeba zrobić (obok statusu)
                "zrodlo": "telefonista_zewn",
                "jezyk": jezyk_sprawy(None, grupa),
                "pz": "",
                "data_str": _dzien,            # data ROZMOWY (wpis na forum) — po niej rozliczamy
                "godzina": _godz,              # godzina rozmowy z forum
                "forum_data": _dzien,
                "forum_godzina": _godz,
                # (data wykrycia trzymana w jednym polu: wykryte_dnia)
                "post_id": str(_p.get("Id") or ""),
                "tresc": str(_p.get("Tekst") or "")[:400],   # do oceny i podglądu w panelu
                "zlecenie_post_id": _rodzic,          # 🟥 powiązanie z NASZYM wpisem
                "wykryte_dnia": _today,
                "created_at": firestore.SERVER_TIMESTAMP,
            })
            _pending.append({"dzien": _dzien, "id": _res[1].id, "numer": str(numer or "").strip()})
            _nowe_sygn.append(_sygn)
            if _tresc_norm:
                _nowe_sygn.append(_sygn_tresc)
            _ile += 1
        except Exception:
            pass

    if _nowe_sygn and _ref is not None:
        try:
            _ref.update({"tel_forum_sygnatury": firestore.ArrayUnion(_nowe_sygn)})
        except Exception:
            pass
    if _pending:
        st.session_state["_tel_forum_pending"] = (st.session_state.get("_tel_forum_pending") or []) + _pending
    return _ile


def ew_anuluj_zlecenie(numer, dni_wstecz=30):
    """Anulowanie delegacji zamyka OTWARTE zlecenia tego zamówienia — telefon jest już
    niepotrzebny, więc wiersz nie może wisieć na „czeka na aktualizację"."""
    _tz = pytz.timezone('Europe/Warsaw')
    _nr = str(numer or "").strip()
    if not _nr:
        return 0
    _ile = 0
    for _i in range(dni_wstecz):
        _ds = (datetime.now(_tz) - timedelta(days=_i)).strftime("%Y-%m-%d")
        try:
            for _d in db.collection(col("ew_phone_log")).document(_ds).collection("delegacje") \
                       .where("numer_zamowienia", "==", _nr).limit(30).stream():
                _v = _d.to_dict() or {}
                if _v.get("anulowane"):
                    continue
                _d.reference.update({"anulowane": True})
                _ile += 1
        except Exception:
            pass
    return _ile


def ew_log_deleg(op_name, numer, grupa, do_kogo, jezyk=None, pz=None,
                 id_postu=None, link=None, dzwoniacy=None, recznie=False, tresc=None):
    """Trwały log ZLECENIA telefonu (wpis delegujący na forum poszedł skutecznie).
    Ten sam kontener co telefony wykonane: ew_phone_log/{data}/delegacje.
    Rejestr w Wieżowcu łączy zlecenia z wykonaniami po numerze zamówienia."""
    tz_pl = pytz.timezone('Europe/Warsaw')
    today = datetime.now(tz_pl).strftime("%Y-%m-%d")
    # Kolejny wpis do TEJ SAMEJ grupy w TEJ SAMEJ sprawie = PONAGLENIE, nie nowe zlecenie.
    _typ = "zlecenie"
    try:
        # 🟥 Szukamy w ostatnich 14 DNIACH, nie tylko dziś — podbicie wpisu sprzed kilku dni
        #    to nadal podbicie, a nie nowe zlecenie. Wcześniej każde takie wychodziło
        #    jako osobne zlecenie i zawyżało liczby.
        _nr_t = str(numer or "").strip()
        for _i_t in range(14):
            _ds_t = (datetime.now(tz_pl) - timedelta(days=_i_t)).strftime("%Y-%m-%d")
            _hist = db.collection(col("ew_phone_log")).document(_ds_t).collection("delegacje") \
                      .where("numer_zamowienia", "==", _nr_t).limit(20).stream()
            # 🟥 Liczy się TYLKO wcześniejszy wpis OPERATORA. Nocne podbicie automatu nie może
            #    sprawiać, że poranne zlecenie operatora zostanie uznane za podbicie —
            #    a wtedy znikało z tabeli, bo podbicia nie tworzą wierszy.
            if any(((d.to_dict() or {}).get("do_kogo") == (do_kogo or "")
                    and not (d.to_dict() or {}).get("bot")) for d in _hist):
                _typ = "ponaglenie"
                break
    except Exception:
        pass
    doc = {
        "typ": _typ,                             # zlecenie | ponaglenie
        "recznie": bool(recznie),                # wpis wklejony ręcznie po błędzie API forum
        "numer_zamowienia": str(numer or "").strip(),
        "zlecil": op_name,                       # imiennie — wiemy, kto był zalogowany
        "zlecil_dzwoniacy": bool(dzwoniacy),     # czy zlecający ma prawo dzwonić
        "grupa": grupa or "?",                   # grupa operatorska sprawy
        "do_kogo": do_kogo or "",                # Telefoniści_XX
        "jezyk": (jezyk or "").upper(),
        "pz": pz or "",
        "id_postu": str(id_postu or ""),
        "tresc": str(tresc or "")[:2000],  # 🟥 PEŁNA treść wpisu 1:1 — filtr + podgląd
        "link": link or "",
        "data_str": today,
        "godzina": datetime.now(tz_pl).strftime("%H:%M"),
        "created_at": firestore.SERVER_TIMESTAMP,
    }
    try:
        db.collection(col("ew_phone_log")).document(today).collection("delegacje").add(doc)
    except Exception:
        pass          # log nigdy nie wywraca sesji


# Checklisty telefoniczne per PZ — LUSTRO §8.5 promptu (te same pytania, które AI wstawia
# na forum dla telefonisty, widzi operator dzwoniący w aplikacji). ★ = punkt posuwający.
PHONE_CHECKLISTS = {
    "PZ1": [
        "Czy otrzymał skrzynię z nową częścią? (rozpoznawczy)",
        "★ Kiedy odbiór starej części — KONKRETNA data lub kotwica?",
        "Czy adres odbioru = adres dostawy nowej?",
        "ℹ️ Jest odpowiedni sposób pakowania",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
        "★ KOLEKTOR/UPS: kurier po odbiór czy etykieta do punktu?",
    ],
    "PZ2": [
        "Czy zapoznał się z instrukcjami pakowania? (rozpoznawczy)",
        "★ KONKRETNY termin odbioru kuriera",
        "★ Jeśli nie poda daty — kotwica (kiedy poda)",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
        "★ KOLEKTOR/UPS: odbiór czy punkt (jeśli nieustalone)",
    ],
    "PZ3A": [
        "Postęp pakowania — zdąży na termin?",
        "★ (FedEx) kiedy prześle zdjęcie spakowanej skrzyni",
        "★ Potwierdź ustaloną datę odbioru",
        "★ Jeśli nie zdąży — nowa data odbioru",
        "ℹ️ Wyśle podsumowanie. NIE wracaj do pakowania (było w PZ2)",
    ],
    "PZ3B": [
        "★ KONKRETNA data odbioru kuriera",
        "Jeśli dalej nie może — nowa kotwica",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
    ],
    "PZ4": [
        "(UPS) gotowe do zlecenia — telefon tylko gdy brakuje potwierdzenia terminu",
        "★ (FedEx) kiedy prześle zdjęcie",
        "ℹ️ Bez zdjęcia nie zlecimy kuriera",
        "★ (FedEx) KONKRETNA data dosłania zdjęcia",
        "(FedEx, zdjęcie złe) co nie tak (brak dekla / zła skrzynia / złe zabezpieczenie) i co poprawić",
        "★ (FedEx, zdjęcie złe) kiedy prześle NOWE zdjęcie",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
    ],
    "PZ5": [
        "ℹ️ Pakowanie zweryfikowane — gotowe do zlecenia kuriera",
        "★ Potwierdzenie daty odbioru (zlecamy kuriera)",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
    ],
    "PZ6": ["Brak telefonu — operator zleca kuriera (§11.4.3)"],
    "PZ7": ["Brak telefonu — etap wewnętrzny"],
    "PZ8": ["Brak telefonu w standardzie — wysyłka mail/WA"],
    "PZ9": [
        "Szczegóły problemu (np. odmówił kuriera)",
        "★ KONKRETNA data nowej próby odbioru",
        "(UPS) która próba z 3",
        "ℹ️ Wyśle podsumowanie (mail/WA)",
    ],
    "PZ10": ["Brak telefonu — kurier odebrał"],
    "PZ11": [
        "Tylko gdy magazyn zgłosi problem:",
        "ℹ️ Problem z otrzymanym towarem",
        "★ Czy wysłał WŁAŚCIWĄ część?",
    ],
    "PZ12": ["Brak telefonu — rozliczone"],
}

def _phone_checklist_for(pz):
    key = (pz or "").upper().strip().replace(" ", "")
    if key in PHONE_CHECKLISTS:
        return PHONE_CHECKLISTS[key]
    # PZ bez wariantu (np. PZ3) → użyj wariantu A (PZ3A) zamiast spadać na PZ1 (zła treść).
    if key + "A" in PHONE_CHECKLISTS:
        return PHONE_CHECKLISTS[key + "A"]
    return PHONE_CHECKLISTS["PZ1"]  # PZ0/brak/nieznane → jak pierwszy kontakt


def detect_tag_in_response(text):
    # Tag bywa WIELKIMI lub małymi literami zależnie od modelu (np. Gemini 2.5 Pro daje c#:/pz=/
    # drabes=). Rozpoznawanie MUSI być case-insensitive, inaczej poprawny tag = „Brak TAGu".
    m = re.search(r'(C#:\d{2}\.\d{2}(?:\.\d{2,4})?;PZ=\S+?;DRABE[S]?=\S+)', text, re.IGNORECASE)
    if m:
        tag = m.group(1)
        return tag, parse_pz(tag)
    m = re.search(r'(C#:\d{2}\.\d{2}(?:\.\d{2,4})?;PZ=\S+)', text, re.IGNORECASE)
    if m:
        tag = m.group(1)
        return tag, parse_pz(tag)
    m = re.search(r'(C#:\d{2}\.\d{2}(?:\.\d{2,4})?_\S+_\d{2}\.\d{2})', text, re.IGNORECASE)
    if m:
        return m.group(1), parse_pz(text)
    return None, None

def ew_find_case_by_nrzam(nrzam, op_name):
    results = db.collection(col("ew_cases")).where("numer_zamowienia", "==", nrzam).limit(5).get()
    if not results:
        return None, "not_found"
    
    best = None
    best_status = None
    for doc in results:
        data = doc.to_dict()
        data["_doc_id"] = doc.id
        status = data.get("status", "wolny")
        
        if status == "wolny" and ew_przejmij_wolna(doc.id, {
                "status": "przydzielony",
                "assigned_to": op_name,
                "assigned_at": firestore.SERVER_TIMESTAMP,
                "ostatnia_aktywnosc": firestore.SERVER_TIMESTAMP,
                "sesja_karty": _ew_moja_sesja(),
            }):
            return data, "reserved"
        elif status in ("przydzielony", "w_toku") and data.get("assigned_to") == op_name:
            return data, "already_mine"
        elif status in ("przydzielony", "w_toku"):
            best = data
            best_status = "taken_by_other"
        elif status == "zakonczony":
            if not best:
                best = data
                best_status = "completed"
    
    return best, best_status


# ==========================================
# INICJALIZACJA STANÓW EW
# ==========================================
if "ew_current_case" not in st.session_state:
    restored = ew_restore_active_case(operator_grupa, op_name)
    if restored:
        st.session_state.ew_current_case = restored
    else:
        st.session_state.ew_current_case = None
if "ew_wsad_ready" not in st.session_state:
    st.session_state.ew_wsad_ready = ""          
if "ew_skipped_ids" not in st.session_state:
    st.session_state.ew_skipped_ids = set()      
if "chat_nrzam" not in st.session_state:
    st.session_state.chat_nrzam = None

# 🟥 ślad aktywności w pobranej sprawie — bez ruchu przez 60 min sprawa wraca do puli (tego samego dnia)
ew_heartbeat_sprawy(op_name)


# ==========================================
# 🚀 SIDEBAR
# ==========================================
global_cfg = db.collection(col("admin_config")).document("global_settings").get().to_dict() or {}
show_diamonds = global_cfg.get("show_diamonds", True)
caching_enabled = global_cfg.get("context_caching_enabled", False)


def get_or_create_cached_model(model_id, system_prompt):
    import hashlib
    from datetime import timedelta as td
    
    # v13: klucz z CALEGO promptu (z parametrami startowymi na koncu), nie z pierwszych 500 znakow.
    # Inaczej zmiana parametru w tej samej sesji (zamawianie_kurierow, operator_dzwoniacy, data)
    # reuzywa starego cache i NIE wchodzi w zycie. md5 calosci jest tanie (~sub-ms).
    cache_key = hashlib.md5(f"{model_id}:{system_prompt}".encode()).hexdigest()[:12]
    session_key = f"vertex_cache_{cache_key}"
    
    cached_name = st.session_state.get(session_key)
    if cached_name:
        try:
            cached_content = vertex_caching.CachedContent(cached_content_name=cached_name)
            model = GenerativeModel.from_cached_content(cached_content=cached_content)
            return model
        except Exception:
            st.session_state.pop(session_key, None)
    
    try:
        cached_content = vertex_caching.CachedContent.create(
            model_name=model_id,
            system_instruction=system_prompt,
            contents=[],  
            ttl=td(minutes=60),
            display_name=f"ew-{cache_key}",
        )
        st.session_state[session_key] = cached_content.name
        model = GenerativeModel.from_cached_content(cached_content=cached_content)
        return model
    except Exception as e:
        st.toast(f"⚠️ Cache niedostępny: {str(e)[:100]}. Tryb normalny.")
        return None

with st.sidebar:
    st.title(f"👤 {op_name}")
    
    if st.button("🧹 Reset (czysty start)"):
        st.session_state.ew_current_case = None
        st.session_state.ew_wsad_ready = ""
        st.session_state.messages = []
        st.session_state.chat_started = False
        st.session_state.current_start_pz = None
        st.session_state._autopilot_loaded = False
        st.session_state.forum_debug_log = []
        st.session_state.chat_nrzam = None
        st.rerun()

    st.markdown(f"**🔑 Projekt:** `{current_gcp_project}`")
    st.markdown(f"**📄 Prompt:** `{PROMPT_NAME}`")
    st.markdown(f"**🚚 Tryb kurierów:** `{KURIER_MODE}`")
    st.markdown("---")

    if show_diamonds:
        tz_pl = pytz.timezone('Europe/Warsaw')
        today_s = datetime.now(tz_pl).strftime("%Y-%m-%d")
        today_data = db.collection(col("stats")).document(today_s).collection("operators").document(op_name).get().to_dict() or {}
        today_diamonds = sum(v for k, v in today_data.get("pz_transitions", {}).items() if k.endswith("_to_PZ6"))
        global_data = db.collection(col("global_stats")).document("totals").collection("operators").document(op_name).get().to_dict() or {}
        all_time_diamonds = global_data.get("total_diamonds", 0)
        st.markdown(f"### 💎 Zamówieni kurierzy\n**Dziś:** {today_diamonds} | **Łącznie:** {all_time_diamonds}")
        st.markdown("---")

    st.markdown("---")
    TRYBY_DICT = {"Standard": "od_szturchacza", "WA": "WA", "MAIL": "MAIL", "FORUM": "FORUM"}
    st.selectbox("Tryb Startowy:", list(TRYBY_DICT.keys()), key="tryb_label")
    wybrany_tryb_kod = TRYBY_DICT[st.session_state.tryb_label]
    
    st.markdown("---")
    czyste_okno = st.checkbox("🧪 Czyste okno (wklej wsad ręcznie)", value=False, key="czyste_okno")
    if czyste_okno:
        if st.button("🗑️ Wyczyść debug log + chat"):
            st.session_state.forum_debug_log = []
            st.session_state.messages = []
            st.session_state.chat_started = False
            st.session_state.ew_current_case = None
            st.session_state.ew_wsad_ready = ""
            st.session_state.current_start_pz = None
            st.session_state._autopilot_loaded = False
            st.session_state.chat_nrzam = None
            st.rerun()
        st.caption("Wieżowiec wyłączony. Wklej wsad w głównym panelu.")
    
    if not czyste_okno:
        st.subheader(f"🏢 Wieżowiec ({operator_grupa})")
        # 🟥 (11.2026) porzucone sprawy (pobrane, bez ruchu ≥ 60 min) wracają do kolejki SAME — przy zwykłej
        #    pracy, najwyżej raz na 2 minuty, bez czekania na „Pobierz case”
        try:
            if time.time() - st.session_state.get("_ew_porz_t", 0) >= 120:
                st.session_state["_ew_porz_t"] = time.time()
                ew_zwolnij_porzucone(operator_grupa, op_name)
        except Exception:
            pass
        avail = ew_count_available(operator_grupa)
        _wor_ile = ew_woreczek_policz(operator_grupa)
        try:
            _wor_teraz, _wor_czeka = ew_woreczek_stan(operator_grupa, op_name)
        except Exception:
            _wor_teraz, _wor_czeka = [], []
        # 🟥 (25.11.2026) jedna liczba „do przerobienia” = zwykłe + woreczek (woreczek to te same sprawy z planu)
        st.markdown(f"📋 Do przerobienia: **{avail + (_wor_ile or 0)}**")
        # 🟥 (17.12.2026) prawdziwy licznik woreczka: ile TERAZ do wzięcia, ile czeka — i dlaczego
        st.caption(f"zwykłe {avail} · 📞 woreczek {_wor_ile or 0}: "
                   f"**do wzięcia teraz {len(_wor_teraz)}** · czeka {len(_wor_czeka)}")
        if _wor_teraz or _wor_czeka:
            with st.expander(f"📞 Woreczek — lista ({len(_wor_teraz) + len(_wor_czeka)})", expanded=False):
                if _wor_teraz:
                    st.markdown("**Do wzięcia teraz:**  \n" + "  \n".join(f"• {n} — {p}" for n, p in _wor_teraz))
                if _wor_czeka:
                    st.markdown("**Czeka:**  \n" + "  \n".join(f"• {n} — {p}" for n, p in _wor_czeka))
                st.caption("Woreczek wydaje sprawy dopiero, gdy skończą się zwykłe. Lista odświeża się co minutę.")
        if PONAGLENIA_ENABLED:
            try:
                _pon_wyl = wylaczone_ponaglenia(db, _COL_PREFIX, "dzien")
            except Exception:
                _pon_wyl = []
            if _pon_wyl:
                st.caption("🔕 Ponaglenia wyłączone: " + ", ".join(_pon_wyl))

        ew_today = db.collection(col("ew_operator_stats")).document(
            datetime.now(pytz.timezone('Europe/Warsaw')).strftime("%Y-%m-%d")
        ).collection("operators").document(op_name).get().to_dict() or {}
        st.caption(f"🏢 Zakończone dziś: **{ew_today.get('cases_completed', 0)}**")

        autopilot_on = cfg.get("autopilot_enabled", False)
        if wybrany_tryb_kod in ("WA", "MAIL", "FORUM"):
            st.caption(f"🤖 Autopilot: **OFF** (tryb {wybrany_tryb_kod})")
        elif autopilot_on:
            st.caption("🤖 Autopilot: **ON** — nocne przeliczenia będą ładowane")
        else:
            st.caption("🤖 Autopilot: **OFF** — każdy case od zera")

        current_case = st.session_state.ew_current_case
        show_current_case = current_case and (
            wybrany_tryb_kod == "od_szturchacza"  
            or current_case.get("_reverse_mode", False)  
        )
        
        if current_case and wybrany_tryb_kod in ("WA", "MAIL", "FORUM") and not current_case.get("_reverse_mode", False):
            st.caption(f"ℹ️ Case {current_case.get('numer_zamowienia', '?')} czeka (tryb Standard). Przełącz na Standard by kontynuować.")
        
        if show_current_case:
            case = st.session_state.ew_current_case
            is_reverse = case.get("_reverse_mode", False)
            is_swiezak = case.get("_is_swiezak") or case.get("processed_via") == "swiezak_pending"
            reverse_label = f" 📨 {case.get('_reverse_type', '')}" if is_reverse else ""
            autopilot_label = " 🤖" if case.get("autopilot_status") == "calculated" else ""
            swiezak_label = " ✨ ŚWIEŻAK" if is_swiezak else ""
            st.info(f"📌 Case: **{case.get('numer_zamowienia', '?')}**{reverse_label}{autopilot_label}{swiezak_label}\n"
                    f"{case.get('priority_icon', '')} [{case.get('score', 0)}]")
            if is_swiezak:
                _sw_prompt = cfg.get("prompt_name", "?")
                st.success(f"✨ **Świeżak** — będzie liczony promptem: **{_sw_prompt}**")
            if case.get("autopilot_status") == "przerwany":
                st.warning("🤖 Nocne przeliczenie tej sprawy zostało PRZERWANE, a wpis na forum już poszedł — "
                           "sprawa liczy się na żywo; sprawdź forum, żeby nie pisać drugi raz tego samego.")
            if case.get("autopilot_status") == "calculated" and not is_swiezak:
                if is_reverse:
                    st.caption(f"🤖 Przeliczone nocą, ale tryb **{case.get('_reverse_type', '')}** → start od zera (nowa instancja kanałowa)")
                elif cfg.get("autopilot_enabled", False):
                    st.caption("🤖 Pierwszy ruch przeliczony — kliknij ▶️ by załadować gotową analizę")
                else:
                    st.caption("🤖 Przeliczone nocą (autopilot OFF — będzie liczone od zera)")

            if not st.session_state.get("chat_started"):
                if is_reverse:
                    st.caption("📨 Edytuj wsad i kliknij **🚀 Rozpocznij analizę** w głównym panelu →")
                else:
                    _col_start, _col_swiezak = st.columns(2)
                    _start_clicked = False
                    _swiezak_clicked = False
                    # 🔄 „Przelicz ten case od nowa" — TA SAMA sprawa idzie ścieżką świeżaka
                    #    (bez nocnej analizy, przeliczenie na żywo).
                    _pon = st.session_state.pop("_przelicz_od_nowa", None)
                    if _pon and _pon == (case.get("_doc_id") or case.get("numer_zamowienia")):
                        _swiezak_clicked = True
                    with _col_start:
                        if st.button("▶️ Rozpocznij ten case", type="primary", key="start_assigned_case"):
                            _start_clicked = True
                    with _col_swiezak:
                        if st.button("✨ Pobierz świeżaka", type="secondary", key="swiezak_on_assigned",
                                    help="Przelicz ten case od nowa świeżym promptem (zamiast nocnej analizy)"):
                            _swiezak_clicked = True
                    
                    if _swiezak_clicked:
                        case["_is_swiezak"] = True
                        case["processed_via"] = "swiezak_pending"
                        if case.get("_doc_id"):
                            db.collection(col("ew_cases")).document(case["_doc_id"]).update({
                                "processed_via": "swiezak_pending",
                                "autopilot_messages": firestore.DELETE_FIELD,
                            })
                        case.pop("autopilot_messages", None)
                        st.session_state.ew_current_case = case
                        st.toast("✨ Case będzie przeliczony świeżym promptem", icon="✨")
                        _start_clicked = True
                    
                    if _start_clicked:
                        wsad = case.get("pelna_linia_szturchacza", "")
                        if wsad:
                            nrzam = str(case.get("numer_zamowienia", ""))
                            # Reset forum debug log
                            st.session_state.forum_debug_log = []
                            st.session_state.chat_nrzam = nrzam
                            
                            _is_swiezak_case = case.get("_is_swiezak") or case.get("processed_via") == "swiezak_pending"
                            
                            wsad = wsad.rstrip() + ew_blok_info(ew_naglowek_ponaglen(), naglowek_kuriera(wsad), ew_naglowek_tel(), ew_naglowek_stalego(wsad), ew_naglowek_jezykow(), ew_naglowek_czekamy_na_telefon(nrzam)) + ew_kontekst_pary(nrzam) + ew_kontekst_stalego(wsad)
                            if FORUM_ENABLED and nrzam:
                                forum_ctx = auto_load_forum_context(db, col, nrzam)
                                if forum_ctx:
                                    wsad = wsad + "\n\n" + forum_ctx
                                    st.toast(f"📖 Forum: załadowano kontekst dla {nrzam}")
                                    ew_log_ponaglenia_bota(str(st.session_state.get('chat_nrzam') or '').strip(),
                                           operator_grupa)
                                    _n_tel = ew_log_telefonista_calls(
                                        nrzam, forum_ctx,
                                        doc_id=(case or {}).get("_doc_id"),
                                        grupa=operator_grupa)
                                    _aut_all = _diag_autorzy_forum(forum_ctx)
                                    if _aut_all:
                                        _tel_aut = [a for a in _aut_all if a.split("(")[0].strip().lower().startswith("telefoni")]
                                        st.caption(f"📖 Forum — autorzy: {', '.join(_aut_all[-6:])} · "
                                                   f"telefoniści: {len(_tel_aut)} · zapisano telefonów: {_n_tel}")
                                    if _n_tel:
                                        st.toast(f"☎️ Zaliczono telefon(y) telefonisty: {_n_tel}")

                            
                            if case.get("_doc_id"):
                                db.collection(col("ew_cases")).document(case["_doc_id"]).update({
                                    "status": "w_toku",
                                    "started_at": firestore.SERVER_TIMESTAMP,
                                })

                            autopilot_msgs = case.get("autopilot_messages") if not _is_swiezak_case else None
                            operator_autopilot_on = cfg.get("autopilot_enabled", False)
                            if (operator_autopilot_on
                                    and not is_reverse
                                    and not _is_swiezak_case
                                    and case.get("autopilot_status") == "calculated"
                                    and autopilot_msgs and len(autopilot_msgs) >= 2):
                                st.session_state.current_start_pz = parse_pz(wsad) or "PZ_START"
                                st.session_state.messages = autopilot_msgs
                                st.session_state.chat_started = True
                                st.session_state.ew_wsad_ready = ""
                                st.session_state._autopilot_loaded = True
                            else:
                                st.session_state.current_start_pz = parse_pz(wsad) or "PZ_START"
                                st.session_state.messages = [{"role": "user", "content": wsad}]
                                st.session_state.chat_started = True
                                st.session_state.ew_wsad_ready = ""
                                st.session_state._autopilot_loaded = False

                            if is_reverse:
                                st.session_state.ew_forced_tryb = case.get("_reverse_type", "WA")
                            else:
                                # standard — usuń ewentualny marker odwrotny z poprzedniej sesji
                                for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
                                    st.session_state.pop(_k, None)
                            st.rerun()
                        else:
                            st.error("Case nie ma wsadu!")

            # 🔄 Sprawa już otwarta (np. ucięta nocna analiza) → przelicz TĘ SAMĄ sprawę od nowa na żywo.
            if (st.session_state.get("chat_started") and not is_reverse
                    and case.get("pelna_linia_szturchacza")):
                if st.button("🔄 Przelicz ten case od nowa", key="przelicz_od_nowa",
                             help="Kasuje bieżącą analizę i przelicza TĘ SAMĄ sprawę od zera, na żywo "
                                  "(np. gdy nocna analiza jest ucięta / bez taga)."):
                    st.session_state.messages = []
                    st.session_state.chat_started = False
                    st.session_state._autopilot_loaded = False
                    st.session_state.current_start_pz = None
                    st.session_state.ew_wsad_ready = ""
                    st.session_state["_przelicz_od_nowa"] = (case.get("_doc_id") or case.get("numer_zamowienia"))
                    st.rerun()

            st.markdown("---")
            skip_reason = st.text_area("💬 Powód pominięcia:", key="ew_skip_reason", max_chars=500, height=80, placeholder="np. brak danych, czekam na forum, klient nie odbiera...")
            if st.button("⏭️ Pomiń case"):
                if not skip_reason or not skip_reason.strip():
                    st.error("⚠️ Wpisz powód pominięcia — nie można pominąć bez komentarza!")
                else:
                    if case.get("_doc_id") and not case.get("_reverse_no_pool"):
                        _upd_skip = {
                            "status": "pominiety",
                            "assigned_to": None,
                            "assigned_at": None,
                            "skip_reason": skip_reason.strip(),
                            "skipped_by": op_name,
                            "skipped_at": firestore.SERVER_TIMESTAMP,
                        }
                        if case.get("_phone_mode"):
                            # 🟥 (25.11.2026) pominięta sprawa z woreczka WYCHODZI z woreczka (nie wraca w kółko)
                            _upd_skip.update({"telefon_do_wykonania": False, "telefon_status": "pominiety",
                                              "woreczek_wziety_przez": firestore.DELETE_FIELD,
                                              "woreczek_wziety_at": firestore.DELETE_FIELD, "woreczek_wziety_karta": firestore.DELETE_FIELD})
                        db.collection(col("ew_cases")).document(case["_doc_id"]).update(_upd_skip)
                        st.session_state.setdefault("ew_skipped_ids", set()).add(case["_doc_id"])
                        ew_log_skipped(op_name, grupa=case.get("grupa"))
                    st.session_state.ew_current_case = None
                    st.session_state.ew_wsad_ready = ""
                    st.session_state.messages = []
                    st.session_state.chat_started = False
                    st.session_state._autopilot_loaded = False
                    st.session_state.current_start_pz = None
                    st.session_state.chat_nrzam = None
                    st.rerun()

            st.markdown("---")
            # === ZAKOŃCZENIE ===
            # Reverse (WA/MAIL/FORUM): przycisk jest w GŁÓWNYM panelu (oparty na trwałym
            # markerze ew_reverse_active) — działa nawet gdy ew_current_case zniknie / case spoza puli.
            # Tu (sidebar) zostaje TYLKO standard, z auto-pobraniem następnego.
            _is_rev = case.get("_reverse_mode", False)
            _rev_type = case.get("_reverse_type", "")  # "WA" | "MAIL" | "FORUM"
            if _is_rev:
                st.info(f"📨 Tryb odwrotny ({_rev_type}). Po decyzji AI z TAG-KOPERTĄ kliknij "
                        f"**✅ Zakończ wsad odwrotny** pod rozmową w głównym panelu →")
            elif st.button("✅ Zakończ → Następny"):
                tag, pz = None, None
                msgs = st.session_state.get("messages", [])
                for m in reversed(msgs):
                    if m.get("role") == "model":
                        tag, pz = detect_tag_in_response(m.get("content", ""))
                        if tag:
                            break

                if tag:
                    if case.get("_doc_id"):
                        ew_complete_case(case["_doc_id"], result_tag=tag, result_pz=pz)
                        if not case.get("_reverse_no_pool"):
                            # 🟥 (30.11.2026) każda zakończona sprawa schodzi z woreczka (wyjątek: telefon < 2h)
                            ew_zdejmij_z_woreczka(case["_doc_id"], case.get("numer_zamowienia"))
                    start_pz = st.session_state.get("current_start_pz", None)
                    end_pz = pz
                    proj_idx = st.session_state.get("current_project_idx", 0)
                    log_stats(op_name, start_pz, end_pz, proj_idx)
                    ew_log_completion(op_name, channel="standard", grupa=case.get("grupa"),
                                      data_obrobki=case.get("data_obrobki") or _get_case_data_obrobki(case.get("_doc_id")))
                    st.session_state.messages = []
                    st.session_state.chat_started = False
                    st.session_state.current_start_pz = None
                    st.session_state._autopilot_loaded = False
                    st.session_state.chat_nrzam = None
                    st.session_state.ew_wsad_ready = ""
                    new_case = ew_get_next_case(operator_grupa, op_name)
                    st.session_state.ew_current_case = new_case
                    if new_case:
                        ew_log_taken(op_name)
                        st.rerun()
                    else:
                        st.success("✅ Case zakończony! Brak kolejnych casów w puli.")
                        st.rerun()
                else:
                    st.error("❌ Brak TAGu w odpowiedzi AI — nie można zakończyć. Kontynuuj rozmowę z AI.")

        if not show_current_case:
            if wybrany_tryb_kod in ("WA", "MAIL", "FORUM"):
                st.markdown(f"📨 **Wsad odwrotny: {wybrany_tryb_kod}**")
                nrzam_input = st.text_input("Podaj NrZam:", key="ew_reverse_nrzam", placeholder="np. 369771")
                
                if st.button(f"🔍 Szukaj case'a ({wybrany_tryb_kod})", type="primary"):
                    if nrzam_input.strip():
                        case_data, status = ew_find_case_by_nrzam(nrzam_input.strip(), op_name)
                        
                        if status == "reserved":
                            case_data["_reverse_mode"] = True
                            case_data["_reverse_type"] = wybrany_tryb_kod
                            st.session_state.ew_current_case = case_data
                            st.success(f"✅ Znaleziono case **{nrzam_input}** — zarezerwowany!")
                            st.rerun()
                        elif status == "already_mine":
                            case_data["_reverse_mode"] = True
                            case_data["_reverse_type"] = wybrany_tryb_kod
                            st.session_state.ew_current_case = case_data
                            st.info(f"📌 Case **{nrzam_input}** już jest Twój.")
                            st.rerun()
                        elif status == "taken_by_other":
                            case_data["_reverse_mode"] = True
                            case_data["_reverse_type"] = wybrany_tryb_kod
                            case_data["_reverse_no_pool"] = True  # nie ruszamy cudzego przydziału
                            st.session_state.ew_current_case = case_data
                            st.warning(f"⚠️ Case **{nrzam_input}** jest przydzielony do: **{case_data.get('assigned_to', '?')}**. "
                                       f"Możesz rozliczyć ruch odwrotny — wklej/edytuj wsad w prawym panelu (przydział kolegi nietknięty).")
                            st.rerun()
                        elif status == "completed":
                            case_data["_reverse_mode"] = True
                            case_data["_reverse_type"] = wybrany_tryb_kod
                            case_data["_reverse_no_pool"] = True  # już zakończony — nie liczymy grupy ponownie
                            st.session_state.ew_current_case = case_data
                            st.info(f"ℹ️ Case **{nrzam_input}** jest zakończony. Ruch odwrotny zostanie rozliczony Tobie "
                                    f"(kanał {wybrany_tryb_kod}) — wklej/edytuj wsad w prawym panelu.")
                            st.rerun()
                        else:
                            # Nie znaleziono w puli (np. pula wyczyszczona) — sesja ręczna, bez dokumentu.
                            _manual_case = {
                                "numer_zamowienia": nrzam_input.strip(),
                                "pelna_linia_szturchacza": "",
                                "priority_icon": "📨",
                                "priority_label": "wsad odwrotny (ręczny)",
                                "score": 0,
                                "_reverse_mode": True,
                                "_reverse_type": wybrany_tryb_kod,
                                "_reverse_no_pool": True,
                            }
                            st.session_state.ew_current_case = _manual_case
                            st.warning(f"🔍 Nie znaleziono **{nrzam_input}** w puli — sesja ręczna. "
                                       f"Wklej wsad w prawym panelu; po zakończeniu ruch odwrotny ({wybrany_tryb_kod}) zostanie rozliczony.")
                            st.rerun()
                    else:
                        st.error("Podaj numer zamówienia!")
            
            else:
                if avail > 0:
                    _fresh_info = ew_count_fresh_available(operator_grupa)
                    _fresh_unproc = _fresh_info["unprocessed"]
                    _fresh_recalc = _fresh_info["calculated"]
                    _fresh_total = _fresh_info["total"]
                    
                    _col_norm, _col_fresh = st.columns(2)
                    with _col_norm:
                        if st.button("📥 Pobierz case", type="primary", key="get_normal_case"):
                            case = ew_get_next_case(operator_grupa, op_name)
                            if case:
                                ew_log_taken(op_name)
                                st.session_state.ew_current_case = case
                                st.rerun()
                            else:
                                _diag = ew_get_pool_diagnostics(operator_grupa, op_name)
                                _msg = (
                                    f"❌ **Brak wolnych casów do pobrania**, mimo że w grupie {operator_grupa} jest {_diag['total_wolne']} wolnych.\n\n"
                                    f"**Co się dzieje z casami:**\n"
                                    f"- 🌙 Czekają na uwolnienie nocnych ruchów: **{_diag['forum_action']}**\n"
                                    f"- ⚪ Nieprzeliczone (do dolania): **{_diag['nieprzeliczone']}**\n"
                                    f"- 🤖 Przeliczone dla Ciebie: **{_diag['calculated_dla_mnie']}**\n"
                                    f"- 🤖 Przeliczone dla operatora z tym samym TEL: **{_diag['calculated_dla_innych_TEL_ten_sam']}**\n"
                                    f"- 🤖 Przeliczone dla operatora z innym TEL: **{_diag['calculated_dla_innych_TEL_inny']}**\n"
                                    f"- ⏭️ Pominięte przez Ciebie w tej sesji: **{_diag['skipped_w_sesji']}**\n\n"
                                    f"💡 Użyj **'✨ Pobierz świeżaka'** żeby przeliczyć nieprzeliczonego od zera."
                                )
                                st.warning(_msg)
                    with _col_fresh:
                        if _fresh_unproc > 0:
                            _fresh_label = f"✨ Pobierz świeżaka ({_fresh_unproc})"
                            _fresh_help = f"Nieprzeliczonych: {_fresh_unproc}. Świeżak liczy świeżym promptem operatora."
                        elif _fresh_recalc > 0:
                            _fresh_label = f"✨ Pobierz świeżaka (przelicz)"
                            _fresh_help = f"Brak nieprzeliczonych. Świeżak weźmie przeliczonego i policzy od nowa świeżym promptem ({_fresh_recalc} dostępnych)."
                        else:
                            _fresh_label = "✨ Pobierz świeżaka"
                            _fresh_help = "Brak casów do przeliczenia świeżakiem."
                        
                        if st.button(_fresh_label, type="secondary", key="get_fresh_case", help=_fresh_help):
                            if _fresh_total == 0:
                                st.warning("Brak nieprzeliczonych i przeliczonych. Wszystkie wolne czekają na uwolnienie nocnego forum.")
                            else:
                                case = ew_get_fresh_case(operator_grupa, op_name)
                                if case:
                                    ew_log_taken(op_name)
                                    st.session_state.ew_current_case = case
                                    _src = case.get("_swiezak_source", "")
                                    if _src == "calculated_recalc":
                                        st.toast("✨ Przeliczam ponownie świeżym promptem", icon="✨")
                                    st.rerun()
                                else:
                                    st.warning("Brak casów do świeżaka.")
                else:
                    st.caption("🔍 Brak wolnych casów w Twojej grupie.")
                    # 📞 zwykła kolejka pusta → woreczek się wysypuje (A→B→C→D→E, patrz ew_woreczek_next)
                    if _wor_ile:
                        if st.button(f"📞 Pobierz z woreczka (do wzięcia teraz: {len(_wor_teraz)}, czeka: {len(_wor_czeka)})",
                                     type="primary", key="get_woreczek_case"):
                            case = ew_woreczek_next(operator_grupa, op_name)
                            if case:
                                ew_log_taken(op_name)
                                st.session_state.ew_current_case = case
                                st.session_state.messages = []
                                st.session_state.chat_started = False
                                st.session_state.current_start_pz = None
                                st.session_state.chat_nrzam = case.get("numer_zamowienia")
                                st.rerun()
                            else:
                                st.info("📞 W woreczku nie ma teraz nic do wzięcia dla Ciebie — "
                                        "powody przy każdej sprawie w „📞 Woreczek — lista” wyżej.")

        st.markdown("---")

    admin_msg = cfg.get("admin_message", "")
    if admin_msg and not cfg.get("message_read", False):
        st.error(f"📢 **WIADOMOŚĆ:**\n\n{admin_msg}")
        if st.button("✅ Odczytałem"):
            db.collection(col("operator_configs")).document(op_name).update({"message_read": True})
            st.rerun()

    st.markdown("---")
    ALL_MODELS = {
        "gemini-2.5-pro": "Gemini 2.5 Pro",
        "gemini-3-pro-preview": "Gemini 3 Pro (Preview)",
        "gemini-3.1-pro-preview": "Gemini 3.1 Pro (Preview)",
    }
    FALLBACK_CHAIN = ["gemini-2.5-pro", "gemini-3-pro-preview", "gemini-3.1-pro-preview"]
    
    allowed_models = global_cfg.get("allowed_models", ["gemini-2.5-pro", "gemini-3-pro-preview"])
    if isinstance(allowed_models, str):
        allowed_models = [allowed_models]
    allowed_models = [m for m in allowed_models if m in ALL_MODELS]
    if not allowed_models:
        allowed_models = ["gemini-2.5-pro"]
    
    model_labels = [ALL_MODELS[m] for m in allowed_models]
    st.radio("Model AI:", model_labels, key="selected_model_label")
    label_to_id = {v: k for k, v in ALL_MODELS.items()}
    active_model_id = label_to_id.get(st.session_state.selected_model_label, allowed_models[0])

    st.subheader("🧪 Funkcje Eksperymentalne")
    st.toggle("Tryb NOTAG (Tag-Koperta)", key="notag_val", value=True)
    st.toggle("Tryb ANALIZBIOR (Wsad zbiorczy)", key="analizbior_val", value=False)

    cache_icon = "⚡" if caching_enabled else ""
    st.caption(f"🧠 Model: `{active_model_id}` {cache_icon}")
    if caching_enabled:
        st.caption("⚡ Context Caching aktywny")

    st.markdown("---")

    # Slot na przycisk „Zakończ wsad odwrotny" — kontener tworzony TU (sidebar, nad „Nowa sprawa"),
    # ale wypełniany PÓŹNIEJ w skrypcie (po odpowiedzi AI), żeby widział TAG z ostatniej odpowiedzi.
    _rev_finish_container = st.container()

    if st.button("🚀 Nowa sprawa / Reset", type="primary"):
        _rc = st.session_state.get("ew_current_case")
        if _rc and _rc.get("_doc_id") and not _rc.get("_reverse_no_pool"):
            try:
                status = db.collection(col("ew_cases")).document(_rc["_doc_id"]).get().to_dict().get("status")
                if status == "przydzielony":
                    ew_release_case(_rc["_doc_id"])
            except Exception:
                pass
        st.session_state.ew_current_case = None
        st.session_state.messages = []
        st.session_state.chat_started = False
        st.session_state.current_start_pz = None
        st.session_state.ew_wsad_ready = ""
        st.session_state.chat_nrzam = None
        for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
            st.session_state.pop(_k, None)
        st.rerun()

    # BRAMKA (moduł Telefony): woreczek widzi WYŁĄCZNIE operator dzwoniący.
    # Bez niej operator bez języków (np. Magda po zdjęciu TEL) zobaczyłby CAŁY woreczek
    # grupy — filtr języka przepuszcza wszystko, gdy operator nie ma żadnego języka.
    # ══ MODUŁ TELEFONY — DWA WORECZKI ═══════════════════════════════════════════
    #  📞 Woreczek telefoniczny     = zlecone telefonistom (na forum JEST wpis) → przy pobraniu
    #                                 Szturchacz sprawdza forum: ktoś już dzwonił → przerabiasz do tagów;
    #                                 nie dzwonił → dzwoni ten, kto pobrał.
    #  📞 Woreczek telefoniczny +2  = po naszej nieudanej próbie → wróć po 2h (po 17:00 → następny
    #                                 dzień roboczy 9:00). Po upływie czasu sprawa ZOSTAJE tutaj,
    #                                 tylko podświetlona jako gotowa do powrotu.
    # Oba widzą OBIE role: dzwoniący dzwoni, niedzwoniący przerabia odpowiedź albo podbija wpis.
    _op_dzwoni_wor = get_phone_cfg(op_name)[0]
    _op_langs_wor = get_phone_cfg(op_name)[1]
    _tz_wor = pytz.timezone("Europe/Warsaw")
    _now_wor = datetime.now(_tz_wor)
    try:
        # bez limitu 80 — przy dużym woreczku jednej grupy sprawy innych grup znikały z listy
        _all_wor = list(db.collection(col("ew_cases")).where("telefon_do_wykonania", "==", True).limit(5000).stream())
    except Exception as _e_wor:
        _all_wor = []
        st.caption(f"(nie udało się odczytać woreczka: {_e_wor})")

    def _wd_dict(_d):
        return _d.to_dict() or {}

    def _wor_widoczny(_d):
        _x = _wd_dict(_d)
        if _x.get("grupa") != operator_grupa:
            return False
        # Filtr języka TYLKO dla dzwoniących — to oni wykonują telefon. Niedzwoniący widzą wszystko:
        # przerabiają odpowiedź telefonisty albo podbijają wpis, więc język nie ma znaczenia.
        if _op_dzwoni_wor and _op_langs_wor:
            _jz = (_x.get("telefon_jezyk") or "").upper().strip()
            if _jz and _jz not in _op_langs_wor:
                return False
        return True

    def _wor_termin(_d):
        _x = _wd_dict(_d)
        return _x.get("telefon_retry_at") or _x.get("telefon_wroc_o")

    def _wor_gotowa(_d):
        _t = _wor_termin(_d)
        try:
            return (_t is None) or (_t.astimezone(_tz_wor) <= _now_wor)
        except Exception:
            return True

    _wor_moje = [d for d in _all_wor if _wor_widoczny(d)]
    _wor_zlecone = [d for d in _wor_moje if (_wd_dict(d).get("telefon_status") or "") == "czeka"]
    _wor_powroty = [d for d in _wor_moje if (_wd_dict(d).get("telefon_status") or "") != "czeka"]
    _wor_powroty.sort(key=lambda d: (not _wor_gotowa(d)))     # gotowe do powrotu na górze

    def _render_wor_case(_wd):
        _w = _wd_dict(_wd)
        _wnum = _w.get("numer_zamowienia", "?")
        _wgrp = _w.get("grupa", "?")
        _wpz = (_w.get("telefon_pz") or "").upper().strip()
        _wjz = (_w.get("telefon_jezyk") or "").upper().strip()
        _wpb = _w.get("telefon_proby") or 0
        _term = _wor_termin(_wd)
        _term_txt = ""
        try:
            if _term is not None and hasattr(_term, "strftime"):
                _tl = _term.astimezone(_tz_wor)
                _term_txt = ("✅ gotowe od " if _tl <= _now_wor else "⏰ wróć o ") + _tl.strftime("%d.%m %H:%M")
        except Exception:
            _term_txt = ""
        st.markdown(f"**📞 {_wnum}** · {_wgrp}"
                    + (f" · {_wjz}" if _wjz else "")
                    + (f" · {_wpz}" if _wpz else "")
                    + (f" · prób: {_wpb}" if _wpb else "")
                    + (f" · {_term_txt}" if _term_txt else ""))
        if _ew_wor_zajeta(_w, op_name, _now_wor):
            st.caption(f"🔒 obsługuje: {_w.get('woreczek_wziety_przez')}")
        if st.button("📞 Pobierz sprawę", key=f"_wor_pull_{_wd.id}", type="primary"):
            if not ew_woreczek_zablokuj(_wd.id, op_name):
                st.warning("Tę sprawę właśnie obsługuje ktoś inny.")
            else:
                st.session_state.ew_current_case = {
                    "_doc_id": _wd.id,
                    "numer_zamowienia": _wnum,
                    "grupa": _wgrp,
                    "_reverse_mode": True,
                    "_reverse_type": "FORUM",
                    "_reverse_no_pool": False,
                    "_phone_mode": True,
                    "telefon_pz": _wpz,
                    "telefon_jezyk": _w.get("telefon_jezyk", ""),
                    "pelna_linia_szturchacza": _w.get("telefon_wsad", ""),
                    "priority_icon": "📞",
                    "priority_label": "telefon (woreczek)",
                    "score": 0,
                }
                st.session_state.messages = []
                st.session_state.chat_started = False
                st.session_state.current_start_pz = None
                st.session_state.chat_nrzam = _wnum
                for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
                    st.session_state.pop(_k, None)
                st.rerun()
        _wpow = st.text_input("Powód usunięcia:", key=f"_wor_pow_{_wd.id}", placeholder="wpisz powód…")
        if st.button("🗑️ Usuń z woreczka", key=f"_wor_drop_{_wd.id}"):
            try:
                _pow_txt = (_wpow or "").strip() or "(brak)"
                db.collection(col("ew_cases")).document(_wd.id).update({
                    "telefon_do_wykonania": False,
                    "telefon_status": "usuniety",
                    "telefon_usuniety_przez": op_name,
                    "telefon_usuniety_at": firestore.SERVER_TIMESTAMP,
                    "telefon_usuniety_powod": _pow_txt,
                })
                try:
                    _tdw = datetime.now(_tz_wor).strftime("%Y-%m-%d")
                    db.collection(col("ew_woreczek_log")).document(_tdw).collection("usuniete").add({
                        "numer_zamowienia": _wnum, "przez": op_name, "powod": _pow_txt,
                        "grupa": _wgrp, "godzina": datetime.now(_tz_wor).strftime("%H:%M"),
                        "created_at": firestore.SERVER_TIMESTAMP,
                    })
                except Exception:
                    pass
                st.success(f"Usunięto {_wnum} z woreczka ({_pow_txt}).")
                st.rerun()
            except Exception as _e:
                st.error(f"Błąd: {_e}")
        st.markdown("---")

    with st.expander(f"📞 Woreczek telefoniczny ({len(_wor_zlecone)})", expanded=False):
        st.caption(f"Grupa {operator_grupa}. Telefony ZLECONE telefonistom — na forum jest wpis. "
                   + ("Masz czas → pobierz i zadzwoń; Szturchacz najpierw sprawdzi, czy ktoś już nie dzwonił."
                      if _op_dzwoni_wor else
                      "Nie dzwonisz — pobranie służy przerobieniu odpowiedzi telefonisty albo podbiciu wpisu."))
        if not _wor_zlecone:
            st.info("Brak zleconych telefonów.")
        else:
            for _wd in _wor_zlecone:
                _render_wor_case(_wd)

    _gotowe_pow = [d for d in _wor_powroty if _wor_gotowa(d)]
    with st.expander(f"📞 Woreczek telefoniczny +2 ({len(_wor_powroty)})"
                     + (f" — gotowe: {len(_gotowe_pow)}" if _gotowe_pow else ""), expanded=False):
        st.caption("Nieudane próby telefonu — wracamy po 2h (gdy wypadałoby po 17:00 → następny dzień roboczy 9:00). "
                   "Po upływie czasu: sprawdź forum — ktoś już dzwonił → przerabiasz do końca tagów; "
                   + ("nikt nie dzwonił → dzwonisz Ty." if _op_dzwoni_wor
                      else "nikt nie dzwonił → podbijasz wpis, że czekamy na wynik telefonu."))
        if not _wor_powroty:
            st.info("Brak spraw do powrotu.")
        else:
            for _wd in _wor_powroty:
                _render_wor_case(_wd)

    if st.button("🚪 Wyloguj"):
        if st.session_state.get("ew_current_case"):
            case = st.session_state.ew_current_case
            try:
                status = db.collection(col("ew_cases")).document(case["_doc_id"]).get().to_dict().get("status")
                if status in ("przydzielony", "w_toku"):
                    ew_release_case(case["_doc_id"])
            except:
                pass
        st.session_state.clear()
        cookies.clear()
        cookies.save()
        st.rerun()


# ==========================================
# GŁÓWNY INTERFEJS (prawie identyczny jak prod)
# ==========================================
st.title(f"🧪 Szturchacz EW TEST (forum)")

if st.session_state.get("czyste_okno", False) and not st.session_state.get("chat_started", False):
    st.subheader("🧪 Czyste okno — wklej wsad ręcznie")
    czyste_wsad = st.text_area("Wklej wsad:", height=200, key="czyste_wsad_input", placeholder="Wklej tu pełną linię szturchacza...")
    if st.button("🚀 Analizuj", type="primary"):
        if czyste_wsad.strip():
            nrzam = None
            import re as _re
            _match = _re.search(r'(\d{5,7})', czyste_wsad.strip())
            if _match:
                nrzam = _match.group(1)
            st.session_state.chat_nrzam = nrzam
            
            st.session_state.forum_debug_log = [] 
            
            if nrzam:
                czyste_wsad = czyste_wsad.strip() + ew_blok_info(ew_naglowek_ponaglen(), naglowek_kuriera(czyste_wsad), ew_naglowek_tel(), ew_naglowek_stalego(czyste_wsad), ew_naglowek_jezykow(), ew_naglowek_czekamy_na_telefon(nrzam)) + ew_kontekst_pary(nrzam) + ew_kontekst_stalego(czyste_wsad)
            if FORUM_ENABLED and nrzam:
                forum_ctx = auto_load_forum_context(db, col, str(nrzam))
                if forum_ctx:
                    czyste_wsad = czyste_wsad.strip() + "\n\n" + forum_ctx
                    st.toast(f"📖 Forum: kontekst załadowany dla {nrzam}")
                    ew_log_ponaglenia_bota(str(st.session_state.get('chat_nrzam') or '').strip(),
                                           operator_grupa)
                    _n_tel = ew_log_telefonista_calls(
                        nrzam, forum_ctx,
                        doc_id=(st.session_state.get("ew_current_case") or {}).get("_doc_id"),
                        grupa=operator_grupa)
                    _aut_all = _diag_autorzy_forum(forum_ctx)
                    if _aut_all:
                        _tel_aut = [a for a in _aut_all if a.split("(")[0].strip().lower().startswith("telefoni")]
                        st.caption(f"📖 Forum — autorzy wpisów: {', '.join(_aut_all[-6:])} · "
                                   f"rozpoznani telefoniści: {len(_tel_aut)} · zapisano telefonów: {_n_tel}")
                    _dz = st.session_state.get("_diag_ile_zlecen")
                    _db_ = st.session_state.pop("_diag_zlec_blad", None)
                    if _dz is not None or _db_:
                        st.caption(f"🔎 Zleceń w rejestrze dla tej sprawy: {_dz if _dz is not None else '?'}"
                                   + (f" · ⚠️ BŁĄD ODCZYTU: {_db_}" if _db_ else ""))
                    if _n_tel:
                        st.toast(f"☎️ Zaliczono telefon(y) telefonisty: {_n_tel}")

            st.session_state.current_start_pz = parse_pz(czyste_wsad) or "PZ_START"
            st.session_state.messages = [{"role": "user", "content": czyste_wsad.strip()}]
            st.session_state.chat_started = True
            st.session_state.ew_wsad_ready = ""
            st.session_state._autopilot_loaded = False
            for _k in ("ew_reverse_active", "ew_reverse_no_pool", "ew_reverse_doc_id", "ew_reverse_grupa"):
                st.session_state.pop(_k, None)
            st.rerun()
        else:
            st.error("Wsad jest pusty!")

if "chat_started" not in st.session_state: st.session_state.chat_started = False

@st.cache_data(ttl=3600)
def get_remote_prompt(url):
    try:
        response = requests.get(url)
        response.raise_for_status()
        return response.text
    except Exception as e:
        st.error(f"Błąd pobierania promptu z GitHub: {e}")
        return ""


if not st.session_state.chat_started:
    case = st.session_state.ew_current_case
    wybrany_tryb_main = st.session_state.get("tryb_label", "Standard")
    tryb_kod_main = {"Standard": "od_szturchacza", "WA": "WA", "MAIL": "MAIL", "FORUM": "FORUM"}.get(wybrany_tryb_main, "od_szturchacza")
    show_case_main = case and (
        tryb_kod_main == "od_szturchacza"
        or case.get("_reverse_mode", False)
    )
    
    if show_case_main and case.get("_reverse_mode", False):
        reverse_type = case.get("_reverse_type", "FORUM")
        st.subheader(f"📨 {reverse_type} — {case.get('numer_zamowienia', '?')}")
        st.caption(f"{case.get('priority_icon', '')} [{case.get('score', 0)}] {case.get('priority_label', '')}")
        st.warning(f"💡 Tryb {reverse_type}: Wklej Tabelkę + Kopertę + Rolkę.")
        st.code(f"ROLKA_START_{reverse_type}")
        # Moduł Telefony: dla sprawy telefonicznej (_phone_mode) NIE pokazujemy statycznej checklisty
        # przed analizą. Checklista wychodzi z ANALIZY (odpowiedź AI, §4.7/§8.5) jako kolejny krok —
        # i tylko gdy telefonista NIE odpowiedział na forum. Telefonista odpowiedział → AI prowadzi do tagu.
        if case.get("_phone_mode"):
            st.caption("📞 Sprawa telefoniczna — kliknij Rozpocznij analizę. Jeśli telefonista nie odpowiedział, "
                       "AI poda checklistę telefonu jako kolejny krok.")
        
        default_wsad = case.get("pelna_linia_szturchacza", "")
        wsad_input = st.text_area(
            "Wklej/edytuj dane tutaj:",
            value=default_wsad,
            height=350,
            key="ew_reverse_wsad_edit",
        )
        
        if st.button("🚀 Rozpocznij analizę", type="primary"):
            if wsad_input and wsad_input.strip():
                st.session_state.forum_debug_log = [] 
                
                nrzam = case.get("numer_zamowienia", "")
                if not nrzam:
                    import re as _re
                    _nrzam_match = _re.match(r'(\d{5,7})', wsad_input.strip())
                    if _nrzam_match:
                        nrzam = _nrzam_match.group(1)
                
                st.session_state.chat_nrzam = str(nrzam) if nrzam else None
                
                if nrzam:
                    wsad_input = (wsad_input.rstrip()
                                  + ew_blok_info(ew_naglowek_ponaglen(), naglowek_kuriera(wsad_input), ew_naglowek_tel(), ew_naglowek_stalego(wsad_input), ew_naglowek_jezykow(), ew_naglowek_stalego(wsad_input), ew_naglowek_jezykow(),
                                                 ("" if case.get("_phone_mode") else ew_naglowek_czekamy_na_telefon(nrzam)))
                                  + ew_kontekst_pary(nrzam) + ew_kontekst_stalego(wsad_input))
                if FORUM_ENABLED and nrzam:
                    forum_ctx = auto_load_forum_context(db, col, str(nrzam))
                    if forum_ctx:
                        wsad_input = wsad_input + "\n\n" + forum_ctx
                        st.toast(f"📖 Forum: załadowano kontekst dla {nrzam}")
                        ew_log_ponaglenia_bota(str(st.session_state.get('chat_nrzam') or '').strip(),
                                           operator_grupa)
                        _n_tel = ew_log_telefonista_calls(
                            str(nrzam), forum_ctx,
                            doc_id=(case or {}).get("_doc_id"),
                            grupa=operator_grupa)
                        _aut_all = _diag_autorzy_forum(forum_ctx)
                        if _aut_all:
                            _tel_aut = [a for a in _aut_all if a.split("(")[0].strip().lower().startswith("telefoni")]
                            st.caption(f"📖 Forum — autorzy: {', '.join(_aut_all[-6:])} · "
                                       f"telefoniści: {len(_tel_aut)} · zapisano telefonów: {_n_tel}")
                        _dz = st.session_state.get("_diag_ile_zlecen")
                        _db_ = st.session_state.pop("_diag_zlec_blad", None)
                        if _dz is not None or _db_:
                            st.caption(f"🔎 Zleceń w rejestrze dla tej sprawy: {_dz if _dz is not None else '?'}"
                                       + (f" · ⚠️ BŁĄD ODCZYTU: {_db_}" if _db_ else ""))
                        if _n_tel:
                            st.toast(f"☎️ Zaliczono telefon(y) telefonisty: {_n_tel}")


                # Moduł Telefony: case z woreczka → JAWNA dyrektywa „wykonanie telefonu" na początku wsadu.
                # Bez niej AI widzi brak snapshotu i idzie w SESJA BOOTSTRAP / WA pierwszy kontakt zamiast dzwonić.
                if case.get("_phone_mode"):
                    _tpz = (case.get("telefon_pz") or "").upper().strip() or "PZ?"
                    if case.get("_woreczek_podbicie"):
                        # 🟥 (25.11.2026) niedzwoniąca / inny język, 2h minęły → podbicie i sprawa wychodzi z woreczka
                        _tel_dir = (
                            "[TELEFON_WORECZEK — PODBICIE]\n"
                            f"Operator pobrał z woreczka sprawę (numer {nrzam or '?'}, PZ={_tpz}), przy której minęły 2h "
                            "bez telefonu. Operator NIE dzwoni w tym języku — telefon wykonuje telefonista przez forum.\n"
                            "- FORUM_CONTEXT zawiera odpowiedź telefonisty → wykorzystaj wynik i prowadź sprawę do TAGu.\n"
                            "- Brak odpowiedzi telefonisty → NIE dzwonisz i NIE emitujesz TEL_DZWON. PODBIJ istniejący wpis "
                            "telefoniczny (§8.4.f, SEKWENCJA BUMP §0.1.1.2) do TEJ SAMEJ grupy Telefoniści_*; brak wpisu → "
                            "nowe zlecenie do Telefoniści_<język> (§8.4.f). Potem postaw TAG z NEXT wg zasad — sprawa "
                            "WYCHODZI z woreczka; odpowiedź telefonisty wróci jako wsad odwrotny FORUM.\n"
                            "- NIE uruchamiaj SESJA BOOTSTRAP i NIE rób pierwszego kontaktu przez WA.\n\n"
                        )
                    elif case.get("_woreczek_wczesnie"):
                        # 🟥 (24.11.2026) krok E woreczka: zwykła kolejka pusta, telefonistka jeszcze nie odpowiedziała
                        _tel_dir = (
                            "[TELEFON_WORECZEK — WCZEŚNIE]\n"
                            f"Zwykła kolejka jest pusta, więc operator pobrał z woreczka sprawę, której zlecenie telefonu "
                            f"jest ŚWIEŻE (numer {nrzam or '?'}, PZ={_tpz}) — telefonista jeszcze nie odpowiedział.\n"
                            "- FORUM_CONTEXT zawiera już odpowiedź telefonisty → wykorzystaj wynik i prowadź sprawę do TAGu.\n"
                            "- Brak odpowiedzi telefonisty → NIE dzwonisz, NIE emitujesz TEL_DZWON i NIE PODBIJASZ wpisu "
                            "(za wcześnie — nie minął umowny czas 2h). Sprawdź tylko kanały klienta (mail, WA, forum, panel): "
                            "jest nowa informacja → prowadź sprawę normalnie do TAGu; nic nowego → w INSTRUKCJI DLA "
                            "OPERATORA napisz tylko „📞 Czekamy na wynik telefonu (nie minął umowny czas 2h)”, TAG bez "
                            "zmian stanu (te same USTALENIA i NEXT), bez kontaktu z klientem. Sprawa zostaje w woreczku.\n"
                            "- NIE uruchamiaj SESJA BOOTSTRAP i NIE rób pierwszego kontaktu przez WA.\n\n"
                        )
                    elif get_phone_cfg(op_name)[0]:
                        _tel_dir = (
                            "[TELEFON_WORECZEK]\n"
                            f"Operator dzwoniący pobrał ten case z WORECZKA TELEFONICZNEGO do WYKONANIA TELEFONU "
                            f"(numer {nrzam or '?'}, PZ={_tpz}).\n"
                            "CEL: zadzwonić do klienta wg checklisty §8.5 i ustalić to, czego brakuje na tym etapie.\n"
                            "- FORUM_CONTEXT zawiera odpowiedź telefonisty → wykorzystaj wynik i prowadź do TAGu (nie dzwoń ponownie).\n"
                            f"- Brak odpowiedzi telefonisty (lub brak wpisu) → operator dzwoni SAM: emituj TEL_DZWON={_tpz} + checklistę §8.5.\n"
                            "- NIE uruchamiaj SESJA BOOTSTRAP i NIE rób pierwszego kontaktu przez WA — to WYKONANIE delegowanego telefonu.\n\n"
                        )
                    else:
                        _tel_dir = (
                            "[TELEFON_WORECZEK — DO PRZEROBIENIA]\n"
                            f"Operator NIEdzwoniący pobrał case z woreczka DO PRZEROBIENIA (numer {nrzam or '?'}, PZ={_tpz}). "
                            "Telefon wykonuje telefonista przez forum — Ty NIE dzwonisz.\n"
                            "CEL: domknąć sprawę na podstawie odpowiedzi telefonisty z forum.\n"
                            "- FORUM_CONTEXT zawiera odpowiedź telefonisty → wykorzystaj wynik i prowadź sprawę do TAGu.\n"
                            "- Brak odpowiedzi telefonisty → NIE dzwonisz i NIE emitujesz TEL_DZWON. Zamiast tego PODBIJ wpis "
                            "telefoniczny wg SEKWENCJI BUMP (§0.1.1.2) dla aktywnego FORUM_TEL — kolejny krok sekwencji, "
                            "do TEJ SAMEJ grupy Telefoniści_* (brak wpisu → nowe zlecenie, §8.4.f). Potem TAG z NEXT wg "
                            "zasad — sprawa WYCHODZI z woreczka; odpowiedź telefonisty wróci jako wsad odwrotny FORUM.\n"
                            "- NIE uruchamiaj SESJA BOOTSTRAP i NIE rób pierwszego kontaktu przez WA.\n\n"
                        )
                    wsad_input = _tel_dir + wsad_input

                if case.get("_doc_id") and not case.get("_reverse_no_pool"):
                    db.collection(col("ew_cases")).document(case["_doc_id"]).update({
                        "status": "w_toku",
                        "started_at": firestore.SERVER_TIMESTAMP,
                    })
                st.session_state.current_start_pz = parse_pz(wsad_input) or "PZ_START"
                st.session_state.messages = [{"role": "user", "content": wsad_input}]
                st.session_state.chat_started = True
                st.session_state.ew_wsad_ready = ""
                st.session_state.ew_forced_tryb = reverse_type
                st.session_state._autopilot_loaded = False
                # TRWAŁY marker sesji odwrotnej — przycisk "Zakończ wsad odwrotny" w głównym
                # panelu opiera się na nim, więc działa nawet gdy ew_current_case == None
                # (case spoza puli / ręczny) i niezależnie od stanu sidebara.
                st.session_state.ew_reverse_active = reverse_type
                st.session_state.ew_reverse_no_pool = bool(case.get("_reverse_no_pool"))
                st.session_state.ew_reverse_doc_id = case.get("_doc_id")
                st.session_state.ew_reverse_grupa = case.get("grupa")
                st.rerun()
            else:
                st.error("Wsad jest pusty!")
    
    elif show_case_main:
        st.info(f"🏢 Case z Wieżowca: **{case.get('numer_zamowienia', '?')}** — "
                f"{case.get('priority_icon', '')} [{case.get('score', 0)}] {case.get('priority_label', '')}\n\n"
                f"Kliknij **▶️ Rozpocznij ten case** w panelu bocznym.")
    elif case and tryb_kod_main in ("WA", "MAIL", "FORUM"):
        st.info(f"📨 Tryb **{tryb_kod_main}** — wklej wsad poniżej lub wyszukaj case w panelu bocznym.\n\n"
                f"_(Case {case.get('numer_zamowienia', '?')} czeka w trybie Standard)_")
    else:
        st.info("👈 Pobierz case z Wieżowca (panel boczny).")

else:
    SYSTEM_PROMPT = get_remote_prompt(PROMPT_URL)

    if not SYSTEM_PROMPT:
        st.error("Nie udało się załadować promptu. Sprawdź URL w konfiguracji admina.")
        st.stop()

    tz_pl = pytz.timezone('Europe/Warsaw')
    now = datetime.now(tz_pl)

    p_notag = "TAK" if st.session_state.notag_val else "NIE"
    p_analizbior = "TAK" if st.session_state.analizbior_val else "NIE"

    aktualny_tryb = st.session_state.pop("ew_forced_tryb", None) or wybrany_tryb_kod

    # operator_dzwoniacy (moduł Telefony) = czy operator MA PRAWO dzwonić (ustawienie w Wieżowcu → Ustawienia operatorów).
    # NIE → prompt ZAWSZE deleguje. TAK → dzwoni sam (checklista §8.5). Twardą bramkę zgodności JĘZYKA
    # klienta nakłada PROMPT (§8.1) na podstawie realnego języka z wsadu — pewniejsze niż zgadywanie
    # z pól sesji (kraj/jezyk bywają puste lub niekanoniczne, co groziłoby błędnym wymuszeniem delegacji).
    _pc_op = get_phone_cfg(op_name)  # (dzwoni, jezyki[ENG], woreczek)
    operator_dzwoniacy = "TAK" if _pc_op[0] else "NIE"
    _jezyki_str = ",".join(_pc_op[1]) if _pc_op[1] else ""

    _gr_kal = ((st.session_state.get("ew_current_case") or {}).get("grupa")
               or {"Operatorzy_DE": "DE", "Operatorzy_FR": "FR", "OPERATORZY_UK": "UK", "OPERATORZY_PL": "PL",
                   "Operatorzy_UK/PL": "UK"}.get(cfg.get("role", ""), None))
    _kal_sz = ew_kalendarz_roboczy(now.date() if hasattr(now, "date") else datetime.now().date(), grupa=_gr_kal)
    parametry_startowe = f"""
# PARAMETRY STARTOWE
domyslny_operator={op_name}
domyslna_data={now.strftime('%d.%m.%y')}
dzien_tygodnia={_kal_sz[0]}
dni_robocze={_kal_sz[1]}
Grupa_Operatorska={cfg.get('role', 'Operatorzy_DE')}
domyslny_tryb={aktualny_tryb}
notag={p_notag}
analizbior={p_analizbior}
operator_dzwoniacy={operator_dzwoniacy}
zamawianie_kurierow={KURIER_MODE}
jezyki_dzwoniacy={_jezyki_str}
"""
    FULL_PROMPT = SYSTEM_PROMPT + parametry_startowe

    def get_vertex_history():
        vh = []
        for m in st.session_state.messages[:-1]:
            role = "user" if m["role"] == "user" else "model"
            vh.append(Content(role=role, parts=[Part.from_text(m["content"])]))
        return vh

    for msg in st.session_state.messages:
        with st.chat_message(msg["role"]): st.markdown(msg["content"])

    # 🟥 kontrola dni roboczych: data w TAGu na sobotę/niedzielę lub dzień wolny → ostrzeżenie z gotową poprawką
    for _mm in reversed(st.session_state.messages):
        if _mm.get("role") == "model":
            for _pole, _wart, _dzien, _pop in ew_daty_tagu_w_weekend(_mm.get("content", ""), grupa=_gr_kal):
                st.warning(f"⚠️ {_pole}={_wart} wypada w **{_dzien}** — tego dnia nie pracujemy. "
                           f"Wpisz w tagu **{_pole}={_pop}** (najbliższy dzień roboczy).")
            try:
                _nzd = ew_next_za_daleko(_mm.get("content", ""), grupa=_gr_kal)
            except Exception:
                _nzd = None
            # (14.12.2026) ostrzeżenie „kurier ≠ wsad” USUNIĘTE — wsad to info na pierwszy ruch, nie nakaz poprawiania
            if _nzd:
                st.error(f"⚠️ NEXT za daleko — NEXT={_nzd[0]}, a czekamy na odpowiedź z forum i w tagu nie ma "
                         f"kotwicy ani daty kuriera. Najpóźniej **NEXT={_nzd[1]}** (następny dzień roboczy).")
            break

    if st.session_state.messages and st.session_state.messages[-1]["role"] == "user":
        with st.chat_message("model"):
            with st.spinner("Analiza przez Vertex AI..."):
                models_to_try = [active_model_id]
                for fb in FALLBACK_CHAIN:
                    if fb != active_model_id and fb not in models_to_try:
                        models_to_try.append(fb)
                
                success = False
                used_model = None
                
                for model_id in models_to_try:
                    is_fallback = (model_id != active_model_id)
                    if is_fallback:
                        st.toast(f"🔄 Przełączam na {ALL_MODELS.get(model_id, model_id)}...")
                    
                    for attempt in range(5):
                        try:
                            cached_model = None
                            if caching_enabled:
                                cached_model = get_or_create_cached_model(model_id, FULL_PROMPT)
                            
                            if cached_model:
                                model = cached_model
                            else:
                                model = GenerativeModel(model_id, system_instruction=FULL_PROMPT)
                            
                            history = get_vertex_history()
                            chat = model.start_chat(history=history)
                            response = chat.send_message(
                                st.session_state.messages[-1]["content"],
                                generation_config={"temperature": 0.0}
                            )

                            ai_text = response.text
                            # 🟥 marker zapisany jako JSON → właściwy format, zanim cokolwiek go sprawdzi
                            try:
                                ai_text = normalizuj_markery(ai_text)
                            except Exception:
                                pass

                            # Czy AI FAKTYCZNIE zleciło telefon na forum (delegacja do Telefonistów)?
                            # Łapiemy z SUROWEJ odpowiedzi, zanim FORUM_WRITE zostanie usunięty/wykonany.
                            # Woreczek (ścieżka NIEDZWONIĄCEGO) dostaje sprawę TYLKO gdy poszedł realny wpis
                            # delegujący do Telefonistów. Detekcja po routingu user_do/cel=Telefoni* (DE/FR/PL/IT/ES/ENG,
                            # z ogonkiem lub bez) — odporna na warianty wpisu, nie na samo słowo „telefon".
                            _had_tel_delegation = ("[FORUM_WRITE|" in ai_text and bool(
                                re.search(r'user_do\s*=\s*Telefoni', ai_text, re.IGNORECASE)))
                            # Język delegacji (z user_do=Telefoniści_XX). Operatorzy DZWONIĄCY są tylko dla
                            # DE/EN/PL/FR (+ENG=EN). ES/IT mają TYLKO telefonistów → NIE wkładamy ich do woreczka
                            # (nie ma kto oddzwonić za 2h); sprawę zamyka prompt §8.1.1. Nieznany język → woreczek.
                            _tdl_m = re.search(r'Telefoni[^_|\]]*_(DE|FR|PL|IT|ES|ENG)(?:_(?:SKR|KOL))?\b', ai_text, re.IGNORECASE)
                            _tel_deleg_lang = _tdl_m.group(1).upper() if _tdl_m else ""
                            _tel_lang_ma_operatora = not jezyk_bez_operatora(_tel_deleg_lang)

                            # Marker wyniku telefonu (ścieżka DZWONIĄCEGO). AI sam ocenia jakość (★ §8.5) i emituje
                            # TEL_WYNIK=konkret|kontakt_bez_konkretu|brak_kontaktu|przelozenie — jedyny sygnał dla logu.
                            # ══ WYNIK TELEFONU — trzy warstwy, od najpewniejszej ══
                            _tel_wynik = None

                            # (1) 🟥 KOMENDA OPERATORA — jednoznaczna, nie wymaga modelu.
                            #     Szukamy w OSTATNIEJ wiadomości operatora, nie w odpowiedzi AI.
                            try:
                                _ost_user = ""
                                for _m in reversed(st.session_state.get("messages") or []):
                                    if _m.get("role") == "user":
                                        _ost_user = str(_m.get("content") or "")
                                        break
                                if re.search(r'TEL_nieodeb\b', _ost_user, re.IGNORECASE):
                                    _tel_wynik = "brak_kontaktu"
                                elif re.search(r'TEL_poczta\b', _ost_user, re.IGNORECASE):
                                    _tel_wynik = "kontakt_bez_konkretu"
                                elif re.search(r'TEL_bez_ustalen\b', _ost_user, re.IGNORECASE):
                                    _tel_wynik = "kontakt_bez_konkretu"
                            except Exception:
                                pass

                            # (2) Z TAGU (linia C#...). Model skleja wartości KROPKAMI:
                            #     „TEL_WYNIK=brak_kontaktu.ODDZWON2H_set@04.08" — kropka MUSI
                            #     być dozwolonym separatorem, inaczej dopasowanie nie zachodzi.
                            if not _tel_wynik:
                                _tag_m = re.search(r'(C#\s*:[^\n]+)', ai_text)
                                _tag_txt = _tag_m.group(1) if _tag_m else ""
                                _tw_match = re.search(
                                    r'TEL_WYNIK\s*=\s*(konkret|kontakt_bez_konkretu|brak_kontaktu|przelozenie)'
                                    r'(?=[;.,|\s]|$)', _tag_txt, re.IGNORECASE)
                                if _tw_match:
                                    _tel_wynik = _tw_match.group(1).lower()

                            # (3) Awaryjnie z treści odpowiedzi — ale NIGDY z SELF-CHECK,
                            #     gdzie model cytuje regułę jako listę alternatyw z kreskami.
                            if not _tel_wynik:
                                for _m2 in re.finditer(
                                        r'TEL_WYNIK\s*=\s*(konkret|kontakt_bez_konkretu|brak_kontaktu|przelozenie)'
                                        r'(?=[;.,|\s]|$)', ai_text, re.IGNORECASE):
                                    _po_m = ai_text[_m2.end():_m2.end() + 2]
                                    if _po_m.startswith("|"):
                                        continue          # to lista alternatyw z SELF-CHECK
                                    _tel_wynik = _m2.group(1).lower()

                            # 🟥 WYNIK Z PRZYCISKU MA PIERWSZEŃSTWO — operator kliknął świadomie.
                            _wyn_btn = st.session_state.pop("_tel_wynik_btn", None)
                            if _wyn_btn:
                                _tel_wynik = _wyn_btn

                            # 🟥 TEN SAM KLASYFIKATOR CO PRZY TELEFONISTKACH.
                            #    Ustalenia z rozmowy operatora oceniamy po TREŚCI, nie po znaczniku:
                            #    „wrócić z kontaktem 07.08" to TERMIN NA TERMIN, nie ustalony odbiór.
                            if _tel_wynik:
                                # 🟥 TYLKO to, co wpisał OPERATOR w komendzie. Pole USTALENIA
                                #    w tagu zawiera całą analizę modelu (etapy, kurierzy, daty),
                                #    przez co „nie chce oddać skrzyni" ginęło i wychodził
                                #    ustalony termin. Czysta wypowiedź jest w komendzie.
                                _tresc_rozmowy = ""
                                try:
                                    for _m_u in reversed(st.session_state.get("messages") or []):
                                        if _m_u.get("role") != "user":
                                            continue
                                        _c_u = str(_m_u.get("content") or "")
                                        _mm = re.search(
                                            r'TEL_(?:odeb|bez_ustalen)\s*:\s*\[?\s*([^\]\n]+?)\s*\]?\s*$',
                                            _c_u, re.IGNORECASE | re.MULTILINE)
                                        if _mm:
                                            _tresc_rozmowy = _mm.group(1).strip()
                                            break
                                except Exception:
                                    pass
                                _w_tresc, _kur_tresc, _pewne_tresc, _ = _klasyfikuj_wpis(_tresc_rozmowy)
                                if _wyn_btn:
                                    pass                      # przycisk rozstrzygnął — nie ruszamy
                                elif _pewne_tresc and _w_tresc and _w_tresc != "brak_telefonu":
                                    _tel_wynik = _norm_wynik(_w_tresc)
                                elif re.search(r"nie odebra[łl]|nie odbiera|poczta g[łl]osowa|"
                                               r"brak kontaktu|nie uda[łl]o si[ęe] po[łl][ąa]czy",
                                               ai_text, re.IGNORECASE):
                                    _tel_wynik = "brak_kontaktu"

                            # 🟥 KTO WYKONAŁ TELEFON — rozstrzyga ŹRÓDŁO informacji, nie rola osoby w sprawie.
                            # Telefon operatora liczy się TYLKO gdy rozmowa odbyła się w TEJ sesji:
                            # AI kazało dzwonić (TEL_DZWON) albo użyto przycisku/komendy wyniku.
                            # 🟥 TEL_DZWON od modelu to POLECENIE („zadzwoń"), a NIE potwierdzenie,
                            #    że rozmowa się odbyła. Telefon liczymy operatorowi wyłącznie wtedy,
                            #    gdy sam zgłosił wynik: przyciskiem albo komendą SESJA WYNIK … TEL_*.
                            #    Inaczej przerobienie sprawy z odpowiedzią telefonistki naliczało
                            #    telefon operatorowi, który wcale nie dzwonił.
                            if st.session_state.get("_tel_result"):
                                st.session_state["_tel_dzwonil"] = st.session_state.get("chat_nrzam") or "?"
                            try:
                                _ost_u = ""
                                for _mm in reversed(st.session_state.get("messages") or []):
                                    if _mm.get("role") == "user":
                                        _ost_u = str(_mm.get("content") or "")
                                        break
                                if re.search(r'SESJA WYNIK[^\n]*TEL_(odeb|nieodeb|poczta|bez_ustalen)\b',
                                             _ost_u, re.IGNORECASE):
                                    st.session_state["_tel_dzwonil"] = st.session_state.get("chat_nrzam") or "?"
                            except Exception:
                                pass

                            # --- E2: FORUM INTEGRATION ---
                            if FORUM_ENABLED and ("[FORUM_WRITE|" in ai_text or "[FORUM_READ|" in ai_text):
                                _nrzam_e2 = st.session_state.get("chat_nrzam")
                                
                                if not _nrzam_e2 and st.session_state.messages:
                                    import re as _re
                                    _nrzam_match = _re.search(r'(\d{5,7})', st.session_state.messages[0]["content"])
                                    if _nrzam_match:
                                        _nrzam_e2 = _nrzam_match.group(1)
                                        st.session_state.chat_nrzam = _nrzam_e2

                                _fm_e2 = load_forum_memory(db, col, _nrzam_e2) if _nrzam_e2 else {}
                                
                                # === DIAMOND DETECTION (cel=AUTOS_KURIERZY + PZ=PZ6 + bump=0) ===
                                # Parsujemy bump i PZ z tagu C# w odpowiedzi AI — bump i PZ NIE są w markerze FORUM_WRITE.
                                # Moduł forum dostaje gotową decyzję is_diamond_candidate=True/False.
                                _pz_match = re.search(r'PZ\s*=\s*(PZ\d+)', ai_text)
                                _bump_match = re.search(r'bump\s*=\s*(\d+)', ai_text)
                                _detected_pz = _pz_match.group(1) if _pz_match else None
                                _detected_bump = int(_bump_match.group(1)) if _bump_match else None
                                _is_diamond_op = (_detected_pz == "PZ6" and _detected_bump == 0)
                                
                                # Wyciągnij kurier i kategorię z USTALEŃ jeśli są (best-effort)
                                _kurier_match = re.search(r'KURIER_PRZEWOZNIK\s*=\s*([A-Z_]+)', ai_text)
                                _towar_match = re.search(r'TOWAR_TYP\s*=\s*([A-Z_]+)', ai_text)
                                
                                _klucz_staly_e2 = ew_klucz_stalego_sprawy()
                                _diamond_meta_op = {
                                    "klucz_staly": _klucz_staly_e2 or "",
                                    "staly_zab": bool(_klucz_staly_e2),
                                    "staly_tel": bool(_klucz_staly_e2) and ew_staly_tel(
                                        (st.session_state.get("ew_current_case") or {}).get("pelna_linia_szturchacza")),
                                    "numer_zamowienia": _nrzam_e2,
                                    "operator": op_name,
                                    "kurier": _kurier_match.group(1) if _kurier_match else None,
                                    "kategoria_towaru": _towar_match.group(1) if _towar_match else None,
                                    "grupa": operator_grupa,
                                    "pz": _detected_pz,
                                    "bump": _detected_bump,
                                }
                                
                                # PRYWATNOŚĆ (brief §6.3): sesja operatora → user_od=grupa operatora (FromUser, typ 2),
                                # ai_user=login operatora → ląduje w UserRzeczywisty (forum_module). AiUser = stałe "chatoszturek".
                                # Czy wpis DELEGUJĄCY telefon FAKTYCZNIE się zapisał na forum.
                                # Bez tego sprawa lądowała w woreczku jako „czeka na telefonistę”,
                                # choć wpis się wywalił (401 / zły cel) i telefonista nic nie dostał.
                                _tel_write_ok = False
                                # 🟥 execute_forum_actions USUWA markery z odpowiedzi — odbiorcę wpisu
                                # musimy odczytać z ORYGINAŁU, zanim zostanie nadpisany.
                                _ai_orig = ai_text
                                # Grupa SPRAWY (kraj klienta) — do zastępstw krajowych sprzedawców.
                                # Sprawa bez grupy (czyste okno, ręczny wsad) → "" = kraj nieznany.
                                _grupa_sprawy_e2 = str((st.session_state.get("ew_current_case") or {})
                                                       .get("grupa") or "").strip()
                                _fa_kwargs = dict(
                                    forum_memory=_fm_e2,
                                    user_od=cfg.get("role", "Operatorzy_DE"),
                                    ai_user=get_forum_nick(op_name),  # login operatora → UserRzeczywisty (NIE AiUser)
                                    db=db,
                                    source_type="operator",
                                    diamond_prefix=_COL_PREFIX,
                                    is_diamond_candidate=_is_diamond_op,
                                    diamond_meta=_diamond_meta_op,
                                )
                                # starszy forum_module nie zna parametru grupa_sprawy — sprawdzamy
                                # to PRZED wywołaniem (ponowienie po błędzie mogłoby zdublować wpis)
                                try:
                                    import inspect as _insp
                                    if "grupa_sprawy" in _insp.signature(execute_forum_actions).parameters:
                                        _fa_kwargs["grupa_sprawy"] = _grupa_sprawy_e2
                                    if "blokady" in _insp.signature(execute_forum_actions).parameters:
                                        _fa_kwargs["blokady"] = {"tryb": "dzien"}   # 🔔 ponaglenia + 2h telefoniści
                                except Exception:
                                    pass
                                forum_result = execute_forum_actions(ai_text, **_fa_kwargs)
                                ai_text = forum_result["response"]
                                
                                if forum_result["forum_writes"]:
                                    _any_success_e2 = False
                                    # Lista odbiorców w kolejności wpisów — z oryginalnej odpowiedzi AI.
                                    _ud_list, _tr_list = [], []
                                    try:
                                        for _mk in parse_forum_markers(_ai_orig):
                                            if _mk.get("type") == "write":
                                                _ud_list.append(str(_mk.get("user_do")
                                                                    or (_mk.get("params") or {}).get("user_do") or ""))
                                                # 🟥 TREŚĆ też z markera — forum_write zwraca tylko
                                                #    {success, new_post_id, link}, bez pola "tresc".
                                                #    Bez tego warunek zapisu zawsze był fałszywy
                                                #    i ŻADNE zlecenie nie trafiało do panelu.
                                                _tr_list.append(str(_mk.get("tresc")
                                                                    or (_mk.get("params") or {}).get("tresc") or ""))
                                    except Exception:
                                        _ud_list, _tr_list = [], []
                                    for _idx_fw, fw in enumerate(forum_result["forum_writes"]):
                                        # 🟥 ZMIENNE ITERACJI — ustawiane ZAWSZE, przed jakimkolwiek
                                        #    warunkiem. Wcześniej powstawały wewnątrz gałęzi
                                        #    „if success", więc przy nieudanym wpisie kod niżej
                                        #    trafiał na niezdefiniowaną nazwę i sesja się wywalała.
                                        _ud_fw = (_ud_list[_idx_fw] if _idx_fw < len(_ud_list) else "") \
                                                 or str(fw.get("fallback_user_do") or "")
                                        _tr_fw = (str(fw.get("tresc") or "")
                                                  or str(fw.get("tresc_skrot") or "")
                                                  or (_tr_list[_idx_fw] if _idx_fw < len(_tr_list) else ""))
                                        _to_prosba_o_tel = _to_raport = _to_anul = False
                                        _to_koniec_tel = _to_rap_tel = False
                                        if fw.get("success"):
                                            _any_success_e2 = True
                                            st.toast(f"✅ Forum: post {fw.get('FORUM_ID', '?')} wysłany")
                                            if _nrzam_e2 and (fw.get("new_post_id") or fw.get("FORUM_ID")) and fw.get("cel") and not fw.get("staly"):
                                                save_forum_memory(db, col, _nrzam_e2, fw["cel"], (fw.get("new_post_id") or fw.get("FORUM_ID")), fw.get("tresc_skrot", ""))
                                            # REJESTR TELEFONÓW: wpis do Telefoniści_* = zlecony telefon.
                                            # Odbiorcę bierzemy z MARKERA, który wygenerowało AI (apka sama go wysłała),
                                            # mapując cel -> user_do. Bez zmian w forum_module.
                                            # 🟥 KAŻDY wpis powstały po telefonie operatora dopina swój
                                            #    numer do zapisanej rozmowy — także raport do GRUPY
                                            #    OPERATORÓW. Wcześniej ten kod był w gałęzi „Telefoniści",
                                            #    więc dla raportów nigdy się nie wykonywał.
                                            # 🟥 Wpisy na forum idą PRZED zapisem telefonu, więc numer
                                            #    zapamiętujemy tu, a rozmowa bierze go przy zapisie.
                                            if (fw.get("new_post_id") or fw.get("FORUM_ID")):
                                                # 🟥 W jednej turze mogą pójść DWA wpisy: zlecenie kuriera
                                                #    i raport z telefonu. Telefon ma dostać numer RAPORTU
                                                #    (do operatorów / telefonistów), nie wpisu kurierskiego.
                                                _tresc_w = _tr_fw + " " + str(_ud_fw)
                                                _to_raport_tel = bool(re.search(
                                                    r"telefon wykonany|pr[óo]ba kontaktu telefonicznego|"
                                                    r"delegacja telefonu|wynik:\s*(ustalono|bez ustale|nie odebra)",
                                                    _tresc_w, re.IGNORECASE)) or _ud_fw.lower().startswith("telefoni")
                                                _prev_w = st.session_state.get("_ost_wpis_forum") or {}
                                                # raport ma pierwszeństwo; wpis kurierski nie nadpisuje raportu
                                                if _to_raport_tel or not _prev_w.get("raport"):
                                                    st.session_state["_ost_wpis_forum"] = {
                                                        "post_id": str((fw.get("new_post_id") or fw.get("FORUM_ID"))),
                                                        "link": fw.get("link") or "",
                                                        "do_kogo": _ud_fw,
                                                        "raport": _to_raport_tel,
                                                    }
                                            # 🟥 (17.12.2026) wpis klienta stałego = jednorazowy, bez woreczka i bez rejestru zleceń
                                            if _ud_fw.lower().startswith("telefoni") and not fw.get("staly") \
                                                    and not _klucz_staly_e2:
                                                _tel_write_ok = True      # wpis do Telefonistów poszedł
                                            # Wpis po OWOCNYM telefonie operatora („nie dzwońcie już") to RAPORT,
                                            # nie prośba o telefon → NIE liczy się jako zlecenie.
                                            # 🟥 Raportem jest wpis po telefonie, który operator REALNIE
                                            #    wykonał w tej sesji. Bez tego warunku wpis powstały przy
                                            #    przerabianiu cudzej rozmowy znikał z tabeli zleceń.
                                            _dzwonil_teraz = (st.session_state.get("_tel_dzwonil")
                                                              == (st.session_state.get("chat_nrzam") or "?"))
                                            _to_raport = (bool(_tel_wynik) and _tel_wynik != "brak_kontaktu"
                                                          and _dzwonil_teraz)
                                            # 🟥 Wpis ANULUJĄCY delegację to NIE zlecenie telefonu —
                                            #    nikt nie ma dzwonić, więc nie może wisieć „czeka".
                                            _tresc_fw = (fw.get("tresc") or "")
                                            # 🟥 Wpis INFORMACYJNY o zakończeniu telefonów to NIE zlecenie —
                                            #    nikt nie ma dzwonić, więc nie może wisieć jako „czeka".
                                            #    Traktujemy jak anulowanie: zamyka otwarte zlecenia.
                                            _to_koniec_tel = bool(re.search(
                                                r"kana[łl] telefoniczny wyczerpany|"
                                                r"przechodzimy na komunikacj[ęe] pisemn|"
                                                r"pr[óo]by kontaktu telefonicznego nie powiod|"
                                                r"pr[óo]ba \d+ nieudana|"
                                                r"ko[ńn]czymy z telefonem|nie ponawiamy telefonu",
                                                _tr_fw + " " + ai_text, re.IGNORECASE))
                                            _to_anul = bool(re.search(
                                                r"anulowanie delegacji|anuluj\w* delegacj|"
                                                r"telefon nie jest ju[żz] potrzebny|"
                                                r"prosimy nie wykonywa[ćc] telefonu|"
                                                r"pro[śs]ba o telefon.{0,30}nieaktualna",
                                                _tresc_fw + " " + ai_text, re.IGNORECASE))
                                            # 🟥 Telefon NIGDY się nie wyczerpuje — koniec rundy nie
                                            #    zamyka zlecenia. Zamyka je tylko jawne ANULOWANIE.
                                            if _to_anul and _nrzam_e2:
                                                ew_anuluj_zlecenie(_nrzam_e2)
                                            # 🟥 POZYTYWNY WARUNEK: do rejestru trafia wyłącznie wpis,
                                            #    który JEST prośbą o telefon albo jej podbiciem.
                                            #    Wszystko inne (zmiana kanału, kurier, mail, raport
                                            #    z ustaleń) idzie na forum, ale NIE do panelu —
                                            #    panel mierzy jakość telefonów, nie kronikę sprawy.
                                            _to_prosba_o_tel = bool(re.search(
                                                r"delegacja telefonu|pro[śs]imy o (pilny )?kontakt telefoniczn|"
                                                r"pro[śs]ba o telefon|ponawiamy pro[śs]b[ęe] o telefon|"
                                                r"ponaglenie[^\n]{0,30}telefon|prosimy o wykonanie telefonu|"
                                                r"prosimy o aktualizacj[ęe] statusu rozmowy|"
                                                r"pro[śs]imy o drug[ąa] pr[óo]b[ęe]",
                                                _tr_fw, re.IGNORECASE))
                                            # numer ZLECENIA, które ten telefon wywołał — do scalenia
                                            # telefonu i zlecenia w JEDEN wiersz tabeli
                                            if (fw.get("new_post_id") or fw.get("FORUM_ID")) and _to_prosba_o_tel:
                                                st.session_state["_ost_zlec_po_tel"] = str((fw.get("new_post_id") or fw.get("FORUM_ID")))
                                            # 🟥 RAPORT do operatorów też jest RUCHEM TELEFONICZNYM —
                                            #    zapisujemy go jako zdarzenie, żeby kolumna PODJĘTE
                                            #    mogła zbudować pełny ciąg (telefon → raport → …).
                                            #    Nie jest zleceniem, więc typ = "raport".
                                            _to_rap_tel = bool(re.search(
                                                r"telefon wykonany\s*[—-]|wynik telefonu",
                                                _tr_fw, re.IGNORECASE))
                                            if _to_rap_tel and _nrzam_e2 and (fw.get("new_post_id") or fw.get("FORUM_ID")):
                                                try:
                                                    _tz_r = pytz.timezone('Europe/Warsaw')
                                                    _dz_r = datetime.now(_tz_r)
                                                    db.collection(col("ew_phone_log")) \
                                                      .document(_dz_r.strftime("%Y-%m-%d")) \
                                                      .collection("delegacje").add({
                                                          "numer_zamowienia": _nrzam_e2,
                                                          "typ": "raport",
                                                          "zlecil": op_name,
                                                          "grupa": operator_grupa,
                                                          "do_kogo": _ud_fw,
                                                          "id_postu": str((fw.get("new_post_id") or fw.get("FORUM_ID"))),
                                                          "link": fw.get("link") or "",
                                                          "data_str": _dz_r.strftime("%Y-%m-%d"),
                                                          "godzina": _dz_r.strftime("%H:%M"),
                                                          "created_at": firestore.SERVER_TIMESTAMP,
                                                      })
                                                except Exception:
                                                    pass
                                            # 🟥 ZAPISUJEMY KAŻDY wpis do telefonistów — tak jak działało
                                            #    wcześniej. Filtrowanie (co jest telefonem, a co nie)
                                            #    robimy przy WYŚWIETLANIU, gdzie błąd nie kasuje historii.
                                            #    Warunek pozytywny w zapisie okazał się regresem:
                                            #    zależał od pola, którego API nie zwraca, i wycinał wszystko.
                                            if (_nrzam_e2 and _ud_fw.lower().startswith("telefoni")
                                                    and not _to_raport and not fw.get("staly") and not _klucz_staly_e2):
                                                _ccx_reg = st.session_state.get("ew_current_case") or {}
                                                ew_log_deleg(
                                                    op_name=op_name, numer=_nrzam_e2, grupa=operator_grupa,
                                                    do_kogo=_ud_fw, jezyk=_tel_deleg_lang,
                                                    pz=parse_pz(ai_text) or _ccx_reg.get("pz") or "",
                                                    id_postu=(fw.get("new_post_id") or fw.get("FORUM_ID")), link=fw.get("link"),
                                                    tresc=_tr_fw,
                                                    dzwoniacy=get_phone_cfg(op_name)[0],
                                                )
                                        else:
                                            st.toast(f"❌ Forum: {fw.get('error', '?')}")
                                            # Zapamiętaj nieudany wpis DELEGUJĄCY telefon — operator wklei
                                            # go ręcznie i poda ID komendą "SESJA WYNIK [NR] – FORUM_ID: XXXXX".
                                            _ud_f = (_ud_list[_idx_fw] if _idx_fw < len(_ud_list) else "") \
                                                    or str(fw.get("fallback_user_do") or "")
                                            if _ud_f.lower().startswith("telefoni"):
                                                _ccf = st.session_state.get("ew_current_case") or {}
                                                st.session_state["_forum_fallback_tel"] = {
                                                    "numer": _nrzam_e2, "do_kogo": _ud_f,
                                                    "jezyk": _tel_deleg_lang, "pz": parse_pz(ai_text) or _ccf.get("pz") or "",
                                                    "doc_id": _ccf.get("_doc_id"),
                                                }
                                    
                                    # --- v1.5.7c: last_action_source w ew_cases ---
                                    # Rozpoznajemy tryb wsadu z forced (wsad odwrotny) lub z bramki Standard.
                                    if _any_success_e2 and _nrzam_e2:
                                        try:
                                            _tryb_for_source = st.session_state.get("ew_forced_tryb") or aktualny_tryb
                                            _source_map_e2 = {
                                                "od_szturchacza": "standard",
                                                "Standard": "standard",
                                                "WA": "wa",
                                                "MAIL": "mail",
                                                "FORUM": "forum",
                                            }
                                            _last_action_source_e2 = _source_map_e2.get(_tryb_for_source, "standard")
                                            _case_for_update_e2 = st.session_state.get("ew_current_case") or {}
                                            _case_doc_id_e2 = _case_for_update_e2.get("_doc_id")
                                            if _case_doc_id_e2:
                                                db.collection(col("ew_cases")).document(_case_doc_id_e2).update({
                                                    "last_action_source": _last_action_source_e2,
                                                    "last_action_at": firestore.SERVER_TIMESTAMP,
                                                })
                                        except Exception:
                                            pass  # nie wywróć sesji
                                
                                if forum_result["forum_reads"]:
                                    forum_context = "\n\n".join(forum_result["forum_reads"])
                                    st.session_state.messages.append({"role": "model", "content": ai_text})
                                    st.session_state.messages.append({"role": "user", "content": forum_context})
                                    st.toast("📖 Forum: pobrano kontekst, AI analizuje...")
                                    st.rerun()
                            # --- KONIEC E2 ---
                            
                            st.markdown(ai_text)
                            st.session_state.messages.append({"role": "model", "content": ai_text})
                            used_model = model_id

                            if is_fallback:
                                st.info(f"⚡ Odpowiedź z **{ALL_MODELS.get(model_id, model_id)}** — główny model przeciążony")

                            if (';pz=' in ai_text.lower() or 'cop#' in ai_text.lower()) and 'c#' in ai_text.lower():
                                log_stats(op_name, st.session_state.current_start_pz, parse_pz(ai_text) or "PZ_END", project_index)

                            # === MODUŁ TELEFONY ===
                            # (A) Delegacja (NIEDZWONIĄCY) → case do woreczka, status=czeka.
                            #     Warunek: poszedł REALNY wpis delegujący do Telefonistów (nie sam stan w tagu)
                            #     ORAZ język ma operatora dzwoniącego (DE/EN/PL/FR). ES/IT → delegacja bez woreczka.
                            try:
                                # WORECZEK/FORUM (modul Telefony): case wpada do woreczka TYLKO gdy
                                # delegujacy operator ma woreczek_telefon=woreczek. Domyslnie 'forum' →
                                # delegacja zostaje tylko na forum (bez woreczka). NIGDY nie gatuje FORUM_WRITE.
                                # Warunek: wpis delegujący REALNIE poszedł na forum (nie sam marker w tekście AI).
                                # 🟥 (25.11.2026) podbicie / sprawdzenie z woreczka (krok D/E) → sprawa WYCHODZI
                                #    z woreczka; odpowiedź telefonisty wraca wsadem odwrotnym FORUM
                                if _had_tel_delegation and _tel_lang_ma_operatora and _tel_write_ok \
                                        and not (st.session_state.get("ew_current_case") or {}).get("_phone_mode"):
                                    _cc = st.session_state.get("ew_current_case") or {}
                                    _cc_doc = _cc.get("_doc_id")
                                    if _cc_doc and not _cc.get("_reverse_no_pool"):
                                        _msgs0 = (st.session_state.get("messages") or [{}])[0]
                                        db.collection(col("ew_cases")).document(_cc_doc).update({
                                            "telefon_do_wykonania": True,
                                            "telefon_status": "czeka",
                                            "telefon_zlecil": op_name,
                                            "telefon_pz": parse_pz(ai_text) or _cc.get("pz") or "",
                                            # REALNY język delegacji (z user_do=Telefoniści_XX), żeby filtr woreczka
                                            # po języku działał. jezyk/kraj na case nie istnieją → były puste.
                                            "telefon_jezyk": _tel_deleg_lang or _cc.get("jezyk") or _cc.get("kraj") or "",
                                            "telefon_wsad": _msgs0.get("content", "") if isinstance(_msgs0, dict) else "",
                                            # "wroc o" = godzina zlecenia + 2h -> woreczek "do przerobienia" niedzwoniacych
                                            "telefon_wroc_o": tel_return_time(),
                                            "telefon_flagged_at": firestore.SERVER_TIMESTAMP,
                                        })
                            except Exception:
                                pass  # nie wywracaj sesji

                            # (B) Wynik telefonu (DZWONIĄCY) → LOG do statystyk (konkret/diamentofon).
                            #     STAN woreczka (odroczony/zrobiony, retry+2h) ustawiają PRZYCISKI wyniku
                            #     deterministycznie — NIE ten blok. Dzięki temu „nieodebrany → Za 2h" działa
                            #     nawet gdy prompt nie wyemituje TEL_WYNIK (przyciski = źródło prawdy stanu).
                            try:
                                # (B1) Wynik telefonu TELEFONISTKI — niezależnie od telefonu operatora.
                                _w_forum = ew_apply_tel_forum_wynik(
                                    ai_text, operator_grupa,
                                    numer=(st.session_state.get("chat_nrzam")
                                           or (st.session_state.get("ew_current_case") or {}).get("numer_zamowienia")))
                                if _w_forum:
                                    st.toast(f"☎️ Zaliczono telefon telefonistki: {_w_forum}")

                                # (B2) Telefon OPERATORA — tylko gdy dzwonił w tej sesji i jest dzwoniący.
                                _ccp = st.session_state.get("ew_current_case") or {}
                                _nr_phone = st.session_state.get("chat_nrzam") or _ccp.get("numer_zamowienia")
                                _dzwonil_sam = (st.session_state.get("_tel_dzwonil") == (_nr_phone or "?"))
                                # 🟥 Telefon należy TELEFONISTCE, gdy to ona odpowiedziała na forum.
                                #    Operator pobierający z woreczka po jej odpowiedzi tylko domyka
                                #    tagi — nie wykonał rozmowy. Sprawdzamy FAKTY (odpowiedź w wątku
                                #    pod naszym zleceniem), a nie to, czy model wypisał znacznik.
                                _wynik_z_forum = bool(re.search(r'TEL_FORUM_WYNIK\s*=', ai_text))
                                # 🟥 Zgłoszenie wyniku PRZYCISKIEM/KOMENDĄ jest jednoznaczne —
                                #    operator potwierdził, że dzwonił. Wtedy nie sprawdzamy forum.
                                _zgloszony_recznie = bool(st.session_state.get("_tel_result")) or bool(
                                    locals().get("_wyn_btn"))
                                if not _wynik_z_forum and not _zgloszony_recznie:
                                    try:
                                        # blokuje TYLKO odpowiedź NOWSZA niż moment tego telefonu —
                                        # stara rozmowa telefonistki sprzed dni nie może odbierać
                                        # operatorowi dzisiejszego telefonu (przypadek 399014)
                                        _tz_bl = pytz.timezone('Europe/Warsaw')
                                        _teraz_bl = datetime.now(_tz_bl)
                                        _nasze_z = _nasze_id_zlecen(_nr_phone)
                                        for _p_f in (ostatnie_posty(_nr_phone) or []):
                                            _a_f = str(_p_f.get("Autor") or "")
                                            if not _a_f.lower().startswith("telefoni"):
                                                continue
                                            if str(_p_f.get("Do_Odpid") or "") not in _nasze_z:
                                                continue
                                            _cz_f = str(_p_f.get("Czas") or "")
                                            try:
                                                _dt_f = _tz_bl.localize(
                                                    datetime.strptime(_cz_f[:16], "%Y-%m-%d %H:%M"))
                                                # świeża = z ostatnich 3 godzin
                                                if (_teraz_bl - _dt_f).total_seconds() > 3 * 3600:
                                                    continue
                                            except Exception:
                                                pass
                                            _wynik_z_forum = True
                                            break
                                    except Exception:
                                        pass
                                _juz_zalog = st.session_state.get("_tel_zalogowane") or []
                                # 🟥 Klucz z TREŚCI rozmowy — dotąd zawierał licznik zapisanych
                                #    telefonów, więc rósł po każdym zapisie i nigdy się nie powtarzał.
                                #    Efekt: ta sama rozmowa zapisywana wielokrotnie.
                                # 🟥 Dwie próby tego samego dnia to DWA telefony (procedura przewiduje 2).
                                #    Duplikatem jest tylko powtórzenie w krótkim oknie — czyli przeładowanie
                                #    sesji. Okno 10 minut: szybciej nikt nie zdąży zadzwonić ponownie.
                                _tr_klucz = re.sub(r"\s+", " ",
                                                   (locals().get("_tresc_rozmowy") or "")).strip().lower()[:80]
                                _tz_dd = pytz.timezone('Europe/Warsaw')
                                _okno = datetime.now(_tz_dd).strftime("%Y-%m-%d %H:") + \
                                        str(int(datetime.now(_tz_dd).minute // 10))
                                _klucz_log = f"{_nr_phone}|{_tel_wynik}|{_tr_klucz}|{_okno}"
                                _ok_lang, _js_case, _jez_op = moze_dzwonic(op_name, _ccp, operator_grupa)
                                # 🟥 Ocena odpowiedzi telefonistki (TEL_FORUM_WYNIK) to INNE zdarzenie
                                #    niż telefon operatora. Jeśli operator sam zgłosił wynik
                                #    (przycisk/komenda), jego telefon zapisujemy NIEZALEŻNIE od tego,
                                #    czy w tej samej turze oceniono też rozmowę telefonistki.
                                _blokada_forum = _wynik_z_forum and not _zgloszony_recznie
                                if (_tel_wynik and _nr_phone and _dzwonil_sam and not _blokada_forum
                                        and _ok_lang
                                        and _klucz_log not in _juz_zalog):
                                    _juz_zalog.append(_klucz_log)
                                    st.session_state["_tel_zalogowane"] = _juz_zalog[-10:]
                                    st.session_state.pop("_tel_dzwonil", None)
                                    if True:
                                        _kp_m = re.search(r'KURIER_PRZEWOZNIK\s*=\s*([A-Z_]+)', ai_text)
                                        # 🟥 Kurier rozpoznany w TREŚCI wystarcza — marker przewoźnika
                                        #    to tylko uzupełnienie. Bez tego diamentofony przepadały.
                                        # 🟥 Kurier = FAKT zamówienia, nie domysł. Liczy się komenda
                                        #    KURIER: ZAMOWIONY albo jawny zapis w tagu, że zlecono.
                                        #    Sam ustalony termin NIE oznacza kuriera.
                                        _kur_ust = False
                                        try:
                                            _hist_u = " ".join(str(_m.get("content") or "")
                                                               for _m in (st.session_state.get("messages") or [])[-6:]
                                                               if _m.get("role") == "user")
                                            _kur_ust = bool(re.search(r'KURIER\s*:\s*ZAMOWIONY', _hist_u, re.IGNORECASE))
                                        except Exception:
                                            pass
                                        if not _kur_ust:
                                            _kur_ust = bool(re.search(r'ZLECONY\s*=\s*\d', ai_text))
                                        # Telefon z woreczka wykonuje ZLECENIE — zapisujemy jego numer,
                                        # żeby powiązanie było twarde, a nie zgadywane po godzinach.
                                        _zl_src_id = ""
                                        try:
                                            _zl_all = _nasze_id_zlecen(_nr_phone)
                                            _zl_only = [(_k, _v) for _k, _v in _zl_all.items()
                                                        if _v.get("typ") == "zlecenie"]
                                            if _zl_only:
                                                _zl_src_id = sorted(_zl_only, key=lambda r: r[1].get("kiedy", ""))[-1][0]
                                        except Exception:
                                            pass
                                        _ref_tel = ew_log_phone(
                                            op_name, _nr_phone, _tel_wynik, grupa=operator_grupa,
                                            kurier_ustalony=_kur_ust, zrodlo="operator_dzwoniacy",
                                            pz=parse_pz(ai_text), jezyk=_js_case,
                                            zlecenie_post_id=_zl_src_id,
                                            tresc=(locals().get("_tresc_rozmowy") or ""),
                                            post_id=(st.session_state.get("_ost_wpis_forum") or {}).get("post_id"),
                                            zlec_po_tel=st.session_state.pop("_ost_zlec_po_tel", None),
                                            link=(st.session_state.get("_ost_wpis_forum") or {}).get("link"),
                                            kurier_przewoznik=(_kp_m.group(1) if _kp_m else None),
                                        )
                            except Exception:
                                pass  # nie wywracaj sesji

                            success = True
                            break
                        except Exception as e:
                            err_str = str(e)
                            if "429" in err_str or "Quota" in err_str or "ResourceExhausted" in err_str or "503" in err_str or "unavailable" in err_str.lower():
                                wait_time = min(5 * (attempt + 1), 10)  
                                model_label = ALL_MODELS.get(model_id, model_id)
                                st.toast(f"⏳ {model_label}: próba {attempt+1}/5, czekam {wait_time}s...")
                                time.sleep(wait_time)
                            else:
                                st.error(f"Błąd Vertex AI ({model_id}): {err_str[:300]}")
                                break
                    
                    if success:
                        break
                
                if not success:
                    st.error("❌ Wszystkie modele niedostępne (2.5 Pro + 3 Pro + 3.1 Pro). Spróbuj za chwilę.")

    # === ZAKOŃCZENIE WSADU ODWROTNEGO — wypełnienie slotu w SIDEBARZE (nad „Nowa sprawa") ===
    # Kod biegnie PO wygenerowaniu odpowiedzi AI, więc widzi TAG z ostatniej odpowiedzi.
    # Renderuje się w panelu bocznym (kontener _rev_finish_container utworzony w sidebarze).
    # Przycisk pojawia się TYLKO gdy w ostatniej odpowiedzi AI jest TAG (C#:…) — bez TAGu
    # case NIE jest zakończony, więc nie wolno go domykać.
    _rev_active = st.session_state.get("ew_reverse_active")
    _cur_rev = st.session_state.get("ew_current_case") or {}
    if not _rev_active and _cur_rev.get("_reverse_mode"):
        _rev_active = _cur_rev.get("_reverse_type", "WA")
    if not _rev_active:
        _tl = st.session_state.get("tryb_label", "Standard")
        if _tl in ("WA", "MAIL", "FORUM"):
            _rev_active = _tl
    if _rev_active and st.session_state.get("chat_started") and globals().get("_rev_finish_container") is not None:
        _rt = _rev_active
        # TAG z OSTATNIEJ odpowiedzi AI (nie szukamy głębiej — liczy się aktualna decyzja).
        _last_tag, _last_pz = None, None
        for m in reversed(st.session_state.get("messages", [])):
            if m.get("role") == "model":
                _last_tag, _last_pz = detect_tag_in_response(m.get("content", ""))
                break
        with _rev_finish_container:
            if _cur_rev.get("_phone_mode"):
                # Telefon: checklista, wynik i Zakończ case są w GŁÓWNYM panelu (Moduł Telefony) — nie w sidebarze.
                st.caption("☎️ Telefon: checklista, wynik i Zakończ case są w głównym panelu (po prawej).")
            elif _last_tag:
                if st.button(f"✅ Zakończ wsad odwrotny ({_rt}) → następny", type="primary", key="rev_finish_side"):
                    _ch = {"WA": "wa", "MAIL": "mail", "FORUM": "forum"}.get(_rt, "standard")
                    _np = st.session_state.get("ew_reverse_no_pool", _cur_rev.get("_reverse_no_pool", False))
                    _doc = st.session_state.get("ew_reverse_doc_id", _cur_rev.get("_doc_id"))
                    _grp = None if _np else st.session_state.get("ew_reverse_grupa", _cur_rev.get("grupa"))
                    if _doc and not _np:
                        ew_complete_case(_doc, result_tag=_last_tag, result_pz=_last_pz)
                    # 🟥 (30.11.2026) wsad odwrotny też zdejmuje sprawę z woreczka — także gdy nie ma jej w kolejce
                    #    (szukamy po numerze); wyjątek: telefon zlecony < 2h temu
                    ew_zdejmij_z_woreczka(None if _np else _doc, st.session_state.get("chat_nrzam"))
                    log_stats(op_name, st.session_state.get("current_start_pz"), _last_pz, st.session_state.get("current_project_idx", 0))
                    ew_log_completion(op_name, channel=_ch, grupa=_grp,
                                      data_obrobki=_get_case_data_obrobki(_doc))
                    for _k in ("messages", "ew_current_case", "ew_reverse_active", "ew_reverse_no_pool",
                               "ew_reverse_doc_id", "ew_reverse_grupa", "current_start_pz", "chat_nrzam"):
                        st.session_state.pop(_k, None)
                    st.session_state.chat_started = False
                    st.session_state._autopilot_loaded = False
                    st.session_state.ew_wsad_ready = ""
                    st.success(f"✅ Wsad odwrotny ({_rt}) zakończony i policzony.")
                    st.rerun()
            else:
                st.caption(f"📨 Tryb odwrotny {_rt}: przycisk „Zakończ” pojawi się, gdy AI wyda decyzję z TAG-KOPERTĄ.")

    # ══ Moduł Telefony: PANEL TELEFONU w GŁÓWNYM (białym) panelu — po analizie ══
    # Pokazywany TYLKO gdy AI wyemitował TEL_DZWON=<PZ> (dzwoniący ma teraz dzwonić): klikalna
    # checklista §8.5 + przyciski wyniku. Po wyniku (AI wyda TAG) → przycisk „Zakończ case".
    # Telefonista odpowiedział / etap bez telefonu → brak TEL_DZWON → brak panelu, normalne domknięcie.
    _cc_phone = st.session_state.get("ew_current_case") or {}
    if st.session_state.get("chat_started") and _cc_phone.get("_phone_mode"):
        _pnr = st.session_state.get("chat_nrzam") or _cc_phone.get("numer_zamowienia") or ""
        _last_ai = ""
        for m in reversed(st.session_state.get("messages", [])):
            if m.get("role") == "model":
                _last_ai = m.get("content", "")
                break
        _dm = re.search(r'TEL_DZWON\s*=\s*(PZ\d+[AB]?)', _last_ai, re.IGNORECASE)
        _tel_dzwon_pz = _dm.group(1).upper() if _dm else None
        # 🟥 Checklista pokazuje się też, gdy sprawa CZEKA W WORECZKU na telefon,
        #    a model nie wypisał TEL_DZWON — operator i tak ma dzwonić.
        if not _tel_dzwon_pz:
            try:
                _cwor = st.session_state.get("ew_current_case") or {}
                if _cwor.get("telefon_do_wykonania") and get_phone_cfg(op_name)[0]:
                    _tel_dzwon_pz = str(_cwor.get("telefon_pz") or _ph_pz or "PZ1").upper()
            except Exception:
                pass
        _ph_tag, _ph_pz = detect_tag_in_response(_last_ai)
        # 🟥 TA SAMA ZASADA CO WYŻEJ: czytamy z TAGU (kropka jako separator),
        #    nigdy z SELF-CHECK, gdzie model cytuje regułę jako listę alternatyw.
        _ph_wynik = None
        _tagm2 = re.search(r'(C#\s*:[^\n]+)', _last_ai)
        if _tagm2:
            _twm = re.search(
                r'TEL_WYNIK\s*=\s*(konkret|kontakt_bez_konkretu|brak_kontaktu|przelozenie)'
                r'(?=[;.,|\s]|$)', _tagm2.group(1), re.IGNORECASE)
            if _twm:
                _ph_wynik = _twm.group(1).lower()
        if not _ph_wynik:
            for _m3 in re.finditer(
                    r'TEL_WYNIK\s*=\s*(konkret|kontakt_bez_konkretu|brak_kontaktu|przelozenie)'
                    r'(?=[;.,|\s]|$)', _last_ai, re.IGNORECASE):
                if _last_ai[_m3.end():_m3.end() + 2].startswith("|"):
                    continue
                _ph_wynik = _m3.group(1).lower()

        if _tel_dzwon_pz:
            # ── KROK: dzwoniący ma dzwonić → klikalna checklista + wynik ──
            st.markdown("---")
            st.markdown(f"##### ☎️ Telefon do wykonania — checklista ({_tel_dzwon_pz})")
            st.caption("Odhaczaj punkty w trakcie rozmowy. ★ = punkt posuwający (decyduje, czy telefon owocny).")
            _checked, _answers = [], []
            for _i, _item in enumerate(_phone_checklist_for(_tel_dzwon_pz)):
                _clean = _item.replace("★", "").replace("ℹ️", "").strip()
                _is_star = _item.strip().startswith("★")
                if st.checkbox(_item, key=f"_tcl_{_pnr}_{_i}"):
                    _checked.append(_clean)
                    if _is_star:
                        _a = st.text_input("ustalenie", key=f"_tca_{_pnr}_{_i}",
                                           label_visibility="collapsed", placeholder="np. data 15.03 / odbiór")
                        if _a.strip():
                            _answers.append(f"{_clean} = {_a.strip()}")
            _notes = st.text_input("Dodatkowe notatki (opcjonalnie):", key=f"_tnotes_{_pnr}")
            st.markdown("**📞 Wynik telefonu** — Nieodebrany/Poczta = wróć za 2h · Odebrał+ustalono = koniec na dziś:")
            _doc_b = _cc_phone.get("_doc_id")
            _tz_b = pytz.timezone("Europe/Warsaw")

            def _wor_odroczony(_cmd):
                # PRZYCISK = źródło prawdy stanu woreczka: nieodebrany/poczta → zostaje w woreczku,
                # retry +2h → trafia do „Za 2h". Działa NIEZALEŻNIE od tego, co wyemituje AI.
                try:
                    if _doc_b and not _cc_phone.get("_reverse_no_pool"):
                        db.collection(col("ew_cases")).document(_doc_b).update({
                            "telefon_do_wykonania": True,
                            "telefon_status": "odroczony",
                            "telefon_retry_at": tel_return_time(),
                            "telefon_proby": firestore.Increment(1),
                            "telefon_last_op": op_name,
                            "telefon_jezyk": _cc_phone.get("telefon_jezyk", ""),
                            "telefon_pz": _tel_dzwon_pz or _cc_phone.get("telefon_pz", ""),
                            "telefon_wsad": _cc_phone.get("pelna_linia_szturchacza", "") or _cc_phone.get("telefon_wsad", ""),
                            "telefon_flagged_at": firestore.SERVER_TIMESTAMP,
                        })
                except Exception:
                    pass
                st.session_state["_tel_result"] = {"doc": _doc_b, "res": "odroczony"}
                # 🟥 PRZYCISK = źródło prawdy także o WYNIKU. Model bywa niekonsekwentny,
                #    a operator kliknął jednoznacznie: nie odebrał / poczta.
                st.session_state["_tel_wynik_btn"] = ("nieodebral" if "nieodeb" in _cmd.lower()
                                                     else "nieproduktywne")
                # REJESTR: telefon podjęty przez ZALOGOWANEGO operatora → imiennie
                st.session_state.messages.append({"role": "user", "content": f"SESJA WYNIK {_pnr} – {_cmd}"})
                st.rerun()

            _pc1, _pc2, _pc3 = st.columns(3)
            with _pc1:
                if st.button("📵 Nie odebrał", key="_tel_nieodeb"):
                    _wor_odroczony("TEL_nieodeb")
            with _pc2:
                if st.button("📨 Poczta", key="_tel_poczta"):
                    _wor_odroczony("TEL_poczta")
            with _pc3:
                if st.button("✅ Odebrał — zapisz", key="_tel_odeb_send", type="primary"):
                    _src = _answers if _answers else _checked
                    _ust_txt = "; ".join([p for p in _src if p])
                    if _notes.strip():
                        _ust_txt = (_ust_txt + " | " if _ust_txt else "") + _notes.strip()
                    # Odebrał + ustalono → KONIEC na dziś: wypada z woreczka (deterministycznie, przyciskiem).
                    try:
                        if _doc_b and not _cc_phone.get("_reverse_no_pool"):
                            db.collection(col("ew_cases")).document(_doc_b).update({
                                "telefon_do_wykonania": False,
                                "telefon_status": "zrobiony",
                                "telefon_last_op": op_name,
                            })
                    except Exception:
                        pass
                    st.session_state["_tel_result"] = {"doc": _doc_b, "res": "zrobiony"}
                    st.session_state.messages.append(
                        {"role": "user", "content": f"SESJA WYNIK {_pnr} – TEL_odeb: {_ust_txt or '(rozmowa bez konkretu)'}"})
                    st.rerun()

        elif _ph_tag:
            # ── KROK: wynik zapisany przyciskiem, AI wydał TAG → przejście dalej ──
            # O tym, co dalej, decyduje FLAGA z PRZYCISKU (_tel_result), nie TEL_WYNIK z AI.
            st.markdown("---")
            _doc = _cc_phone.get("_doc_id")
            # Flaga przycisku jest keyowana po doc_id → ignoruj nieaktualną z poprzedniego case'a.
            _trf = st.session_state.get("_tel_result")
            _tel_res = _trf.get("res") if (isinstance(_trf, dict) and _trf.get("doc") == _doc) else None
            if not _tel_res:  # brak flagi dla TEGO case'a (np. telefonista odpowiedział → AI od razu TAG,
                              # albo operator wpisał SESJA WYNIK ręcznie) → zdecyduj z TEL_WYNIK z AI.
                _tel_res = "odroczony" if (_ph_wynik and _ph_wynik != "konkret") else "zrobiony"

            def _phone_next_reset():
                for _k in ("messages", "ew_current_case", "ew_reverse_active", "ew_reverse_no_pool",
                           "ew_reverse_doc_id", "ew_reverse_grupa", "current_start_pz", "chat_nrzam", "_tel_result"):
                    st.session_state.pop(_k, None)
                st.session_state.chat_started = False
                st.session_state._autopilot_loaded = False
                st.session_state.ew_wsad_ready = ""

            if _tel_res == "odroczony":
                st.info("📞 Telefon odroczony — sprawa zostaje w woreczku (Za 2h, +2h).")
                if st.button("▶️ Następny", type="primary", key="_tel_finish_odr"):
                    _phone_next_reset()
                    st.success("📞 Telefon odroczony — sprawa w woreczku (Za 2h).")
                    st.rerun()
            else:
                if st.button("✅ Zakończ case → następny", type="primary", key="_tel_finish_done"):
                    if _doc and not _cc_phone.get("_reverse_no_pool"):
                        ew_complete_case(_doc, result_tag=_ph_tag, result_pz=_ph_pz)
                        try:
                            db.collection(col("ew_cases")).document(_doc).update({"telefon_do_wykonania": False})
                        except Exception:
                            pass
                    # NIE wołamy log_stats — auto-log przy tagu już policzył sesję (anty-dubel).
                    ew_log_completion(op_name, channel="forum",
                                      grupa=(None if _cc_phone.get("_reverse_no_pool") else _cc_phone.get("grupa")),
                                      data_obrobki=_get_case_data_obrobki(_doc))
                    _phone_next_reset()
                    st.success("✅ Case telefoniczny zakończony i policzony.")
                    st.rerun()
        else:
            st.caption("☎️ Sprawa telefoniczna — przyciski (checklista/wynik lub Zakończ) pojawią się po decyzji AI.")

    if prompt := st.chat_input("Odpowiedz AI..."):
        st.session_state.messages.append({"role": "user", "content": prompt})
        # Modul Telefony: RECZNA komenda wyniku telefonu (gdy przyciskow wyniku nie bylo w UI).
        # "SESJA WYNIK [NR] – TEL_nieodeb / TEL_poczta" -> woreczek + wroc za 2h (jak przycisk).
        # "TEL_odeb" -> domkniecie (wypada z woreczka). Bez podwojnego liczenia: przycisk dopisuje
        # komende bezposrednio (nie przez chat_input), wiec tu trafia WYLACZNIE reczny wpis operatora.
        # Dziala tylko dla sprawy z puli (jest _doc_id, nie no_pool).
        try:
            _pu = prompt.upper()
            _ccx = st.session_state.get("ew_current_case") or {}
            _docx = _ccx.get("_doc_id")
            if "SESJA WYNIK" in _pu and _docx and not _ccx.get("_reverse_no_pool"):
                if "TEL_NIEODEB" in _pu or "TEL_POCZTA" in _pu:
                    _tzx = pytz.timezone("Europe/Warsaw")
                    db.collection(col("ew_cases")).document(_docx).update({
                        "telefon_do_wykonania": True,
                        "telefon_status": "odroczony",
                        "telefon_retry_at": tel_return_time(),
                        "telefon_proby": firestore.Increment(1),
                        "telefon_last_op": op_name,
                        "telefon_jezyk": _ccx.get("telefon_jezyk", ""),
                        "telefon_pz": _ccx.get("telefon_pz", ""),
                        "telefon_wsad": _ccx.get("pelna_linia_szturchacza", "") or _ccx.get("telefon_wsad", ""),
                        "telefon_flagged_at": firestore.SERVER_TIMESTAMP,
                    })
                    st.session_state["_tel_result"] = {"doc": _docx, "res": "odroczony"}
                    st.toast("📞 Telefon nieudany → wróć za 2h (woreczek).", icon="⏰")
                elif "FORUM_ID" in _pu:
                    # Operator wkleił wpis ręcznie i podał ID → zlecenie LICZY SIĘ,
                    # a sprawa wpada do woreczka z powrotem za 2h (jak przy udanym wpisie).
                    _mid = re.search(r'FORUM_ID\s*[:=]?\s*(\d{3,})', prompt, re.IGNORECASE)
                    _fb = st.session_state.get("_forum_fallback_tel") or {}
                    if _mid and _fb:
                        ew_log_deleg(
                            op_name=op_name, numer=_fb.get("numer") or _ccx.get("numer_zamowienia"),
                            grupa=operator_grupa, do_kogo=_fb.get("do_kogo"),
                            jezyk=_fb.get("jezyk"), pz=_fb.get("pz"),
                            id_postu=_mid.group(1), link="", dzwoniacy=get_phone_cfg(op_name)[0],
                            recznie=True,
                        )
                        _docf = _fb.get("doc_id") or _docx
                        if _docf and not _ccx.get("_phone_mode"):
                            try:
                                db.collection(col("ew_cases")).document(_docf).update({
                                    "telefon_do_wykonania": True,
                                    "telefon_status": "czeka",
                                    "telefon_wroc_o": tel_return_time(),
                                    "telefon_jezyk": _fb.get("jezyk") or "",
                                    "telefon_pz": _fb.get("pz") or "",
                                    "telefon_wsad": _ccx.get("pelna_linia_szturchacza", ""),
                                    "telefon_flagged_at": firestore.SERVER_TIMESTAMP,
                                })
                            except Exception:
                                pass
                        st.session_state.pop("_forum_fallback_tel", None)
                        st.toast(f"✅ Zlecenie zapisane (post {_mid.group(1)}) — sprawa w woreczku.", icon="📞")
                elif "TEL_ODEB" in _pu:
                    db.collection(col("ew_cases")).document(_docx).update({
                        "telefon_do_wykonania": False,
                        "telefon_status": "zrobiony",
                        "telefon_last_op": op_name,
                    })
                    st.session_state["_tel_result"] = {"doc": _docx, "res": "zrobiony"}
                    st.toast("📞 Telefon odebrany → sprawa domknięta.", icon="✅")
        except Exception:
            pass
        st.rerun()


# ==========================================
# POLE WSADU (gdy chat nie jest uruchomiony)
# ==========================================
if not st.session_state.chat_started:
    if not show_case_main:
        st.subheader(f"📥 Pierwszy wsad ({op_name})")
        if wybrany_tryb_kod != "od_szturchacza":
            st.warning(f"💡 Tryb {st.session_state.tryb_label}: Wklej Tabelkę + Kopertę + Rolkę.")
            st.code(f"ROLKA_START_{wybrany_tryb_kod}")

        wsad_input = st.text_area(
            "Wklej dane tutaj:",
            value="",
            height=350,
        )

        if st.button("🚀 Rozpocznij analizę", type="primary"):
            if wsad_input:
                st.session_state.forum_debug_log = []
                
                _nrzam_clean = None
                import re as _re
                _match = _re.search(r'(\d{5,7})', wsad_input.strip())
                if _match:
                    _nrzam_clean = _match.group(1)
                st.session_state.chat_nrzam = _nrzam_clean
                
                if _nrzam_clean:
                    wsad_input = wsad_input.rstrip() + ew_blok_info(ew_naglowek_ponaglen(), naglowek_kuriera(wsad_input), ew_naglowek_tel(), ew_naglowek_stalego(wsad_input), ew_naglowek_jezykow(), ew_naglowek_stalego(wsad_input), ew_naglowek_jezykow(), ew_naglowek_czekamy_na_telefon(_nrzam_clean)) + ew_kontekst_pary(_nrzam_clean) + ew_kontekst_stalego(wsad_input)
                if FORUM_ENABLED and _nrzam_clean:
                    forum_ctx = auto_load_forum_context(db, col, _nrzam_clean)
                    if forum_ctx:
                        wsad_input = wsad_input + "\n\n" + forum_ctx
                        st.toast(f"📖 Forum: kontekst załadowany dla {_nrzam_clean}")
                        ew_log_ponaglenia_bota(str(st.session_state.get('chat_nrzam') or '').strip(),
                                           operator_grupa)
                        _n_tel = ew_log_telefonista_calls(
                            _nrzam_clean, forum_ctx,
                            doc_id=(st.session_state.get("ew_current_case") or {}).get("_doc_id"),
                            grupa=operator_grupa)
                        _aut_all = _diag_autorzy_forum(forum_ctx)
                        if _aut_all:
                            _tel_aut = [a for a in _aut_all if a.split("(")[0].strip().lower().startswith("telefoni")]
                            st.caption(f"📖 Forum — autorzy wpisów: {', '.join(_aut_all[-6:])} · "
                                       f"rozpoznani telefoniści: {len(_tel_aut)} · zapisano telefonów: {_n_tel}")
                        _dz = st.session_state.get("_diag_ile_zlecen")
                        _db_ = st.session_state.pop("_diag_zlec_blad", None)
                        if _dz is not None or _db_:
                            st.caption(f"🔎 Zleceń w rejestrze dla tej sprawy: {_dz if _dz is not None else '?'}"
                                       + (f" · ⚠️ BŁĄD ODCZYTU: {_db_}" if _db_ else ""))
                        if _n_tel:
                            st.toast(f"☎️ Zaliczono telefon(y) telefonisty: {_n_tel}")
                
                st.session_state.current_start_pz = parse_pz(wsad_input) or "PZ_START"
                st.session_state.messages = [{"role": "user", "content": wsad_input}]
                st.session_state.chat_started = True
                st.session_state.ew_wsad_ready = ""
                st.rerun()
            else:
                st.error("Wsad jest pusty!")

# --- FORUM DEBUG PANEL ---
if st.session_state.get("forum_debug_log"):
    with st.expander("🔍 Forum Debug Log", expanded=False):
        for line in st.session_state.forum_debug_log:
            st.code(line, language=None)
        if st.button("🗑️ Wyczyść debug log"):
            st.session_state.forum_debug_log = []
            st.rerun()
