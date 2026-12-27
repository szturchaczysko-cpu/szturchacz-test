"""
MODUŁ FORUM PMG — integracja Szturchacza z forum F15
Pisanie i czytanie postów przez API.

Używany przez:
- app_vertex_ew.py (Koordynator) — w trakcie sesji operatora
- app.py (Wieżowiec) — w autopilocie nocnym

Endpointy:
- POST /api/wpisy/CreatePost — tworzenie/edycja postów
- POST /api/wpisy/GetPostTree — czytanie podwątków

Nick bota: chatoszturek

=== MIGRACJA POD NOWĄ PRYWATNOŚĆ FORUM f15 (brief §5/§6.3) ===
- CreatePost: AiUser = ZAWSZE "chatoszturek" (konto AI), NIGDY nick operatora.
  Faktyczny autor (operator albo "chatoszturek" w autopilocie) → SubThread.UserRzeczywisty.
- GetPostTree: stare "login" USUNIĘTE → "LoginRequestedBy" (+ opcjonalnie LoginActingAs/MemberTypeActingAs).
  Parsowanie odpowiedzi: UserAddName/UserAddType + UserOdInGroup (autor wpisów grupowych).
- Token: stały bearer z st.secrets (NIE hardcode) — bez zmian.
- NIE wdrażać na produkcję przed wgraniem prywatności na forum (brief §9).
"""

import re
import json
import requests
import traceback
import streamlit as st
from datetime import datetime, timezone, timedelta
try:
    from zoneinfo import ZoneInfo
    _TZ_PL = ZoneInfo("Europe/Warsaw")
except Exception:
    _TZ_PL = None


# Ostatnio odczytane wpisy wątku, per numer zamówienia — pozwalają powiązać ODPOWIEDŹ
# z konkretnym NASZYM wpisem (Do_Odpid / Hierarchy), zamiast zgadywać po godzinach.
_OSTATNIE_POSTY = {}
_KLUCZ_SESJI = "_forum_ostatnie_posty"

def _zapamietaj_posty(nrzam, posty, dolacz=False):
    """🟥 Trzymamy strukturę w DWÓCH miejscach: pamięć procesu (szybka) i sesja Streamlit
    (przeżywa przeładowanie). Bez tego drugiego treść i imię ginęły między odczytem wątku
    a zapisem rozmowy — a wtedy klasyfikator dostawał pusty tekst.

    dolacz=True: wpisy DOKŁADAMY do już zapamiętanych (bez powtórek, po numerze wpisu).
    Sprawa ma zwykle wpisy w kilku wątkach (kurier, telefon, reklamacja) — wcześniej każdy
    kolejny wątek NADPISYWAŁ poprzedni i zostawał tylko ostatni odczytany."""
    _nr = str(nrzam or "").strip()
    if not _nr:
        return
    if dolacz:
        _stare = list(ostatnie_posty(_nr) or [])
        _po_id = {str(_p.get("Id")): _i for _i, _p in enumerate(_stare)}
        for _p in (posty or []):
            _k = str(_p.get("Id"))
            if _k in _po_id:
                # znacznik własnego wpisu nie może nadpisać prawdziwego wpisu z forum
                if _p.get("Wlasny") and not _stare[_po_id[_k]].get("Wlasny"):
                    continue
                _stare[_po_id[_k]] = _p          # świeższa wersja tego samego wpisu
            else:
                _po_id[_k] = len(_stare)
                _stare.append(_p)
        posty = _stare
    _OSTATNIE_POSTY[_nr] = posty
    try:
        _mapa = st.session_state.get(_KLUCZ_SESJI) or {}
        _mapa[_nr] = posty
        # trzymamy ostatnie 20 spraw, żeby sesja nie puchła
        if len(_mapa) > 20:
            for _k in list(_mapa.keys())[:-20]:
                _mapa.pop(_k, None)
        st.session_state[_KLUCZ_SESJI] = _mapa
    except Exception:
        pass


def ostatnie_posty(nrzam):
    """Struktura wpisów z ostatniego odczytu wątku — z pamięci procesu albo z sesji."""
    _nr = str(nrzam or "").strip()
    _p = _OSTATNIE_POSTY.get(_nr)
    if _p:
        return _p
    try:
        return (st.session_state.get(_KLUCZ_SESJI) or {}).get(_nr, [])
    except Exception:
        return []


def _wyczysc_posty(nrzam):
    """Czyści zapamiętane wpisy sprawy przed świeżym odczytem wątków — żeby nie mieszać
    wyników z poprzedniego wczytania z nowym."""
    _nr = str(nrzam or "").strip()
    if not _nr:
        return
    _OSTATNIE_POSTY.pop(_nr, None)
    try:
        _mapa = st.session_state.get(_KLUCZ_SESJI) or {}
        if _nr in _mapa:
            _mapa.pop(_nr, None)
            st.session_state[_KLUCZ_SESJI] = _mapa
    except Exception:
        pass


def _id_watku(cel):
    """Numer wątku na forum dla celu. Porównujemy wątki PO NUMERZE, nie po nazwie —
    UK i PL mają jeden wspólny wątek pod kilkoma nazwami (CZATOSZTUR_UK/PL, _UKPL, _UK, _PL)."""
    _info = _get_thread_raw(cel) or {}
    _pid = _info.get("post_id")
    return str(_pid) if _pid else ""


def _ostatni_wpis_w_watku(nrzam, cel):
    """🟥 OSTATNI wpis danego zamówienia W TYM SAMYM WĄTKU (wg czasu, potem numeru wpisu).
    Zwraca numer wpisu albo None. Wpisy z innych wątków i wpisy bez znanego wątku są pomijane —
    nigdy nie podpinamy wpisu pod rozmowę z innego wątku."""
    _wid = _id_watku(cel)
    if not _wid:
        return None
    _kand = []
    for _p in (ostatnie_posty(nrzam) or []):
        if str(_p.get("WatekId") or "") != _wid:
            continue
        _id = str(_p.get("Id") or "").strip()
        if not _id.isdigit():
            continue
        _cz = str(_p.get("Czas") or "")
        if not _cz[:1].isdigit():
            _cz = ""                     # brak daty ("?") nie może wygrać jako „najnowszy”
        _kand.append((_cz, int(_id)))
    if not _kand:
        return None
    # 🟥 Forum przyjmuje odpowiedź tylko „do podwątku” — czyli z numerem POCZĄTKU podwątku.
    #    Gdy sprawa ma w wątku kilka podwątków (np. po dawnym błędzie), bierzemy PIERWOTNY
    #    (najstarszy wpis) — nowsze podwątki nie przejmują rozmowy. Na forum wpis ląduje na końcu.
    _kand.sort(key=lambda x: x[1])          # numer wpisu rośnie z czasem → najmniejszy = najstarszy
    return _korzen_podwatku(nrzam, _kand[0][1])


def _korzen_podwatku(nrzam, post_id):
    """Numer POCZĄTKU podwątku, w którym leży wpis post_id (idziemy w górę po Do_Odpid).
    Rodzic nieznany w zapamiętanych wpisach → zwracamy rodzica (tak jak stary kod: Do_Odpid or Id)."""
    try:
        _cur = int(post_id)
    except Exception:
        return post_id
    _rodzic = {}
    for _p in (ostatnie_posty(nrzam) or []):
        try:
            _rodzic[int(_p.get("Id"))] = int(_p.get("Do_Odpid") or 0)
        except Exception:
            continue
    for _ in range(30):
        if _cur not in _rodzic:
            return _cur
        _r = _rodzic[_cur]
        if not _r:
            return _cur                  # Do_Odpid = 0 → to jest początek podwątku
        _cur = _r
    return _cur


def _mem_dla_watku(forum_memory, cel):
    """🟥 Wpis PIERWOTNY z pamięci dla TEGO WĄTKU (po numerze wątku, nie po nazwie celu).
    UK i PL to jeden wątek pod kilkoma nazwami — pamięć zapisana pod „CZATOSZTUR_UK/PL” musi
    zadziałać także, gdy AI napisze „CZATOSZTUR_PL”. Zwraca (nazwa_w_pamieci, wpis) albo (None, None)."""
    if not isinstance(forum_memory, dict) or not forum_memory:
        return None, None
    if cel in forum_memory and (forum_memory[cel] or {}).get("id"):
        return cel, forum_memory[cel]
    _w = _id_watku(cel)
    if not _w:
        return None, None
    for _k, _v in forum_memory.items():
        if (_v or {}).get("id") and _id_watku(_k) == _w:
            return _k, _v
    return None, None


_RE_NAGLOWEK_ZAM = re.compile(r'Zam[óo]wieni[ea]\s*:\s*([^<\n]{0,120})', re.IGNORECASE)
_RE_NUMER_ZAM = re.compile(r'(?<![0-9A-Za-z])\d{5,7}(?![0-9A-Za-z])')


def tytul_wpisu(post):
    """Tytuł wpisu z odczytu forum (różne nazwy pola w API)."""
    if not isinstance(post, dict):
        return ""
    return str(post.get("Title") or post.get("Tytul") or post.get("title") or post.get("PostTitle") or "")


_RE_TYTUL_STALY = re.compile(r'KLIENT\s+STA[ŁL]Y\b', re.IGNORECASE)
_RE_STALY_W_TRESCI = re.compile(r'\s*\|?\s*staly\s*=\s*(STALY_[A-Za-z0-9_]+)\s*\|?', re.IGNORECASE)


def wpis_dotyczy_zamowienia(nrzam, post):
    """🟥 (08.12.2026) Czy wpis jest wpisem TEGO zamówienia:
    1) numer w TYTULE wpisu → tak,
    2) numer w nagłówku treści „Zamówienie: NR” (też „Zamówienie: NR1, NR2”) → tak,
    3) tytuł ma INNY numer zamówienia, a nasz numer jest tylko wspomniany w treści → NIE (cudzy wpis),
    4) tytuł bez numeru (stare / ręczne wpisy) → numer jako osobna liczba w treści."""
    _nr = str(nrzam or "").strip()
    if not _nr or not isinstance(post, dict):
        return False
    _tyt = tytul_wpisu(post)
    _txt = str(post.get("Text") or "")
    # 🟥 (17.12.2026) wpisy „KLIENT STAŁY …” (telefon do klienta stałego) NIE należą do żadnego zamówienia
    if _RE_TYTUL_STALY.match(_tyt.strip()) or _RE_TYTUL_STALY.match(_html_na_tekst(_txt).strip() if _txt else ""):
        return False
    if numer_w_tekscie(_nr, _tyt):
        return True
    for _m in _RE_NAGLOWEK_ZAM.finditer(_txt):
        if numer_w_tekscie(_nr, _m.group(1)):
            return True
    if _RE_NUMER_ZAM.search(_tyt):
        return False
    return numer_w_tekscie(_nr, _txt)


def numer_w_tekscie(nrzam, text):
    """🟥 (01.12.2026) Numer zamówienia tylko jako OSOBNY numer — nie fragment numeru listu / telefonu.
    (np. 394134 NIE pasuje do listu 1288801932900930690400875983941348)."""
    _nr = str(nrzam or "").strip()
    if not _nr:
        return False
    return bool(re.search(r'(?<![0-9A-Za-z])' + re.escape(_nr) + r'(?![0-9A-Za-z])', str(text or "")))


def _szukaj_pierwotnego_w_watku(nrzam, cel, max_pages=5):
    """Ostatnia deska ratunku, gdy w pamięci NIE MA wpisu dla tego wątku: szukamy w wątku najstarszego
    wpisu z numerem zamówienia — od KAŻDEGO autora (także wklejonego ręcznie przez człowieka).
    Zwraca numer początku podwątku albo None."""
    _info = _get_thread_raw(cel) or {}
    _root = _info.get("post_id")
    _nr = str(nrzam or "").strip()
    if not _root or not _nr:
        return None
    try:
        _res = forum_read(root_id=_root, max_pages=max_pages)
    except Exception:
        return None
    if not _res.get("success") or not _res.get("posts"):
        return None
    _posty = _res["posts"]
    _rodzic = {}
    for _p in _posty:
        try:
            _rodzic[int(_p.get("Id"))] = int(_p.get("Do_Odpid") or 0)
        except Exception:
            continue
    _traf = []
    for _p in _posty:
        if wpis_dotyczy_zamowienia(_nr, _p):
            try:
                _traf.append(int(_p.get("Id")))
            except Exception:
                continue
    if not _traf:
        return None
    _cur = min(_traf)                       # najstarszy wpis z tym numerem
    for _ in range(30):
        _r = _rodzic.get(_cur, 0)
        if not _r or _r == int(_root):
            break
        _cur = _r
    return _cur


def _watek_wpisu(nrzam, post_id):
    """Numer wątku, w którym leży znany nam wpis (albo "" gdy nie wiemy)."""
    _k = str(post_id or "").strip()
    if not _k:
        return ""
    for _p in (ostatnie_posty(nrzam) or []):
        if str(_p.get("Id") or "").strip() == _k:
            return str(_p.get("WatekId") or "")
    return ""


def _rozbij_autora(nazwa, osoba_pole=""):
    """Autor bywa podawany jako 'TELEFONIŚCI_DE(anna)' w JEDNYM ciągu, a osobne pole
    z osobą bywa puste. Rozbijamy nawias, żeby imię nie przepadało."""
    _n = str(nazwa or "").strip()
    _os = str(osoba_pole or "").strip()
    _m = re.match(r'^([^(]+)\(([^)]+)\)\s*$', _n)
    if _m:
        _n = _m.group(1).strip()
        if not _os:
            _os = _m.group(2).strip()
    return {"Autor": _n, "Osoba": _os}


def _czas_lokalny(v):
    """🟥 Forum zwraca DateAdd w czasie UTC — interfejs pokazuje czas lokalny.
    Bez przeliczenia wpisy z forum były o 1-2h wcześniejsze niż nasze zapisy, przez co
    rozmowa wyglądała na wykonaną PRZED zleceniem. Przeliczamy przez strefę (nie na sztywno),
    żeby zmiana czasu w październiku niczego nie rozjechała."""
    if not v:
        return "?"
    _s = str(v).replace("T", " ").strip()
    for _fmt, _n in (("%Y-%m-%d %H:%M:%S", 19), ("%Y-%m-%d %H:%M", 16)):
        try:
            _d = datetime.strptime(_s[:_n], _fmt)
            break
        except Exception:
            _d = None
    if _d is None:
        return _s[:16]
    try:
        _utc = _d.replace(tzinfo=timezone.utc)
        if _TZ_PL is not None:
            return _utc.astimezone(_TZ_PL).strftime("%Y-%m-%d %H:%M")
        # awaryjnie: przesunięcie letnie/zimowe wyliczone z reguły UE
        _off = 2 if 3 <= _d.month <= 10 else 1
        return (_utc + timedelta(hours=_off)).strftime("%Y-%m-%d %H:%M")
    except Exception:
        return _s[:16]


# --- KONFIGURACJA ---
FORUM_API_BASE = "https://f15.pmgtechnik.com"
FORUM_USER = "chatoszturek"

# Whitelist znanych userów indywidualnych (type=1)
# Sprzedawcy, telefoniści jako osoby, chatoszturek
KNOWN_INDIVIDUAL_USERS = {
    "chatoszturek", "chatek", "chatosztur",
    # Sprzedawcy z underscore
    "kasia_k", "anna_m", "oliwia_m", "klaudia_k", "rdzen_romanski",
    # Osoby z whitelist
    "sylwia", "justyna", "romana", "EwelinaG",
    # Sprzedawcy bez underscore (lista zastępstw — patrz SPRZEDAWCY niżej)
    "magda", "kinga", "klaudia", "emilia", "marta", "Andy",
}

# ==========================================================
# ZASTĘPSTWA SPRZEDAWCÓW
# ==========================================================
# Sprzedawca NIE jest nigdzie zapisywany w bazie — AI czyta go z trzeciego elementu wsadu
# i emituje user_do=<nick>. Podmiana siedzi więc tutaj, tuż przed wysyłką: widzimy user_do,
# sprawdzamy mapę zastępstw z Firestore i podmieniamy odbiorcę. Prompt o tym nie wie.
#
# Mapa: admin_config/sprzedawcy_zastepstwa -> {"mapa": {"kinga": "emilia", ...},
#                                              "mapa_kraj": {"kinga": {"FR": "klaudia_k"}}}
# "mapa" = cała osoba (urlop). "mapa_kraj" = sprawy z danej grupy (DE/FR/UK/PL) do innej osoby.
# Wpis kinga->kinga (albo brak wpisu) = sprzedawca w pracy, bez podmiany.
# Ustawiana w Wieżowcu, zakładka "⚙️ Ustawienia sprzedawców". Logika: rozwiaz_odbiorce_sprzedawcy().

SPRZEDAWCY = {
    # DE
    "magda", "kinga", "klaudia", "emilia", "sylwia", "oliwia_m",
    # FR
    "kasia_k", "klaudia_k", "anna_m", "rdzen_romanski",
    # UK/PL
    "Andy", "marta",
}

_ZAST_CACHE = {"mapa": None, "mapa_kraj": None, "ts": 0.0}
_ZAST_TTL = 60.0  # sekundy — zmiana w Wieżowcu widoczna najpóźniej po minucie

# Mapa krajowa: admin_config/sprzedawcy_zastepstwa -> {"mapa_kraj": {"kinga": {"FR": "klaudia_k"}}}
# Znaczenie: wpisy do SPRZEDAWCY "kinga" z ZAMÓWIEŃ z grupy FR idą do "klaudia_k".
# Pozostałe zamówienia Kingi (DE, UK, PL) zostają u niej. Kraj = grupa SPRAWY (DE/FR/UK/PL).
_GRUPY_KRAJ = ("DE", "FR", "UK", "PL")
_ZAST_MAX_KROKOW = 5    # bezpiecznik łańcucha przekierowań


def _odczytaj_zastepstwa(db, prefix=""):
    """Obie mapy zastępstw z jednego dokumentu (cache 60s)."""
    import time as _time
    now = _time.time()
    if _ZAST_CACHE["mapa"] is not None and (now - _ZAST_CACHE["ts"]) < _ZAST_TTL:
        return _ZAST_CACHE["mapa"], (_ZAST_CACHE["mapa_kraj"] or {})
    mapa, mapa_kraj = {}, {}
    try:
        doc = db.collection(f"{prefix}admin_config").document("sprzedawcy_zastepstwa").get()
        if getattr(doc, "exists", False):
            _d = doc.to_dict() or {}
            mapa = _d.get("mapa", {}) or {}
            mapa_kraj = _d.get("mapa_kraj", {}) or {}
    except Exception as e:
        _flog(f"ZASTEPSTWA: nie udalo sie odczytac mapy ({e}) — jade bez podmiany")
        mapa, mapa_kraj = {}, {}
    _ZAST_CACHE["mapa"] = mapa
    _ZAST_CACHE["mapa_kraj"] = mapa_kraj
    _ZAST_CACHE["ts"] = now
    return mapa, mapa_kraj


# ==========================================
# 🔔 PONAGLENIA (01.12.2026) — przełączniki per miejsce, osobno dla nocnych przeliczeń i operatorów (dzień)
#    + twarda blokada 2h dla wpisów do telefonistów. Blokuje APLIKACJA (nie tylko prompt).
# ==========================================
ODBIORCY_PONAGLEN = [
    ("tel_de", "📞 Telefoniści DE"),
    ("tel_fr", "📞 Telefoniści FR"),
    ("tel_ukpl", "📞 Telefoniści UK/PL"),
    ("tel_esit", "📞 Telefoniści ES/IT"),
    ("niepozamykane", "NIEPOZAMYKANE_AUSTAUSCHE"),
    ("spedycja", "SPEDYCJA_REKLAMACJE"),
    ("ekspercki", "DZIAŁ_EKSPERCKI"),
    ("ea", "EA"),
    ("szturze", "SZTURZE_WSPARCIE"),
    ("sprzedawcy", "Sprzedawcy"),
    ("atomowki", "TEAM_ATOMOWKI"),
]
TELEFON_ODSTEP_H = 2
_PON_CACHE = {"ts": 0, "cfg": None}
_RE_TEL_ZLECENIE = re.compile(r'delegacja|druga pr[óo]ba|kolejna pr[óo]ba|zlecenie telefon|o wykonanie telefon|obieg', re.IGNORECASE)
_RE_PONAGLENIE = re.compile(r'ponagl|ponawia|podbic|podbij|przypomin|bump|ponowne zapytanie', re.IGNORECASE)


def klucz_odbiorcy(cel, user_do):
    """Do którego „miejsca” z panelu ponagleń należy wpis (None = nieznane → nie blokujemy)."""
    _u = str(user_do or "").strip()
    _ul = _u.lower().replace("ś", "s").replace("ł", "l")
    _c = str(cel or "").upper()
    if _ul.startswith("telefoni"):
        if "_de" in _ul:
            return "tel_de"
        if "_fr" in _ul:
            return "tel_fr"
        if "_uk" in _ul or "_pl" in _ul:
            return "tel_ukpl"
        if "_es" in _ul or "_it" in _ul:
            return "tel_esit"
        return None
    if "niepozamykane" in _ul or "NIEPOZAMYKANE" in _c:
        return "niepozamykane"
    if "spedycja" in _ul:
        return "spedycja"
    if "ekspercki" in _ul:
        return "ekspercki"
    if _ul == "ea":
        return "ea"
    if "szturze" in _ul:
        return "szturze"
    if "atomowki" in _ul:
        return "atomowki"
    if _c.startswith("CZATOSZTUR") and _u and not _ul.startswith("operatorzy"):
        return "sprzedawcy"
    return None


def czy_ponaglenie(tresc, tytul=None):
    """Ponaglenie = słowo ponaglenia w TYTULE wpisu (pierwszy <b>…</b> albo pierwsza linia)."""
    _t = tytul or ""
    if not _t and tresc:
        _m = re.search(r'<b>(.*?)</b>', tresc, re.IGNORECASE | re.DOTALL)
        _t = _m.group(1) if _m else re.split(r'<br\s*/?>|\n', tresc, maxsplit=1)[0]
    return bool(_RE_PONAGLENIE.search(_t or ""))


def odczytaj_ponaglenia(db, prefix=""):
    """{"noc": {klucz: bool}, "dzien": {klucz: bool}} — brak wpisu = włączone. Cache 60 s."""
    import time as _time
    if _PON_CACHE["cfg"] is not None and (_time.time() - _PON_CACHE["ts"]) < 60:
        return _PON_CACHE["cfg"]
    _cfg = {"noc": {}, "dzien": {}}
    try:
        _d = db.collection(f"{prefix}admin_config").document("ponaglenia").get()
        if getattr(_d, "exists", False):
            _x = _d.to_dict() or {}
            _cfg = {"noc": dict(_x.get("noc") or {}), "dzien": dict(_x.get("dzien") or {})}
    except Exception as e:
        _flog(f"PONAGLENIA: nie udało się odczytać ustawień ({e}) — wszystko włączone")
    _PON_CACHE.update({"ts": _time.time(), "cfg": _cfg})
    return _cfg


def zapisz_ponaglenia(db, prefix, cfg):
    db.collection(f"{prefix}admin_config").document("ponaglenia").set(
        {"noc": dict(cfg.get("noc") or {}), "dzien": dict(cfg.get("dzien") or {})})
    _PON_CACHE.update({"ts": 0, "cfg": None})


def wylaczone_ponaglenia(db, prefix, tryb):
    """Lista etykiet miejsc z WYŁĄCZONYM ponaglaniem dla trybu "noc" / "dzien"."""
    _c = (odczytaj_ponaglenia(db, prefix) or {}).get(tryb) or {}
    return [lab for k, lab in ODBIORCY_PONAGLEN if _c.get(k) is False]


def naglowek_ponaglen(db, prefix, tryb):
    """Nagłówek dla AI z listą miejsc, do których ponaglenia są wyłączone. Pusty, gdy wszystko włączone."""
    _w = wylaczone_ponaglenia(db, prefix, tryb)
    if not _w:
        return ""
    return ("[PONAGLENIA WYŁĄCZONE — " + ("NOCNE PRZELICZENIA" if tryb == "noc" else "OPERATORZY") + "]\n"
            "Do tych miejsc NIE wysyłasz ponaglenia (bump / ponowienie / przypomnienie): " + ", ".join(_w) + ".\n"
            "Gdy według sekwencji wypada ponaglenie do takiego miejsca: NIE emitujesz FORUM_WRITE, NIE zwiększasz "
            "bump w tagu, TAG bez zmian stanu, NEXT = następny dzień roboczy. W [INSTRUKCJA DLA OPERATORA]: "
            "„🔕 Ponaglenie do [miejsce] wyłączone — czekamy na odpowiedź”. Pierwszy wpis (nowe zgłoszenie / "
            "nowe zlecenie) i odpowiedź z nową informacją wysyłasz normalnie.\n\n")


def _tel_ostatni(db, prefix, nr):
    try:
        _d = db.collection(f"{prefix}ew_tel_wpisy").document(str(nr)).get()
        if getattr(_d, "exists", False):
            _t = (_d.to_dict() or {}).get("ostatni")
            if _t and getattr(_t, "tzinfo", None) is None:
                _t = _t.replace(tzinfo=timezone.utc)
            return _t
    except Exception:
        pass
    return None


# 📞 (10.12.2026) DOSTĘPNOŚĆ TELEFONISTÓW — przełącznik w Wieżowcu (⚙️ Ustawienia sprzedawców).
#    Zaznaczona grupa jest NIEDOSTĘPNA, dopóki ktoś jej nie odznaczy. Nic nie trafia do tagów.
TELEFONISCI_GRUPY = [
    ("DE_SKR", "Telefoniści DE — skrzynie"), ("DE_KOL", "Telefoniści DE — kolektory"),
    ("PL_SKR", "Telefoniści PL — skrzynie"), ("PL_KOL", "Telefoniści PL — kolektory"),
    ("FR", "Telefoniści FR"), ("IT", "Telefoniści IT"), ("ES", "Telefoniści ES"), ("ENG", "Telefoniści ENG"),
]
_TELDOST_CACHE = {"ts": 0, "v": None}


def odczytaj_niedostepnych_tel(db, prefix=""):
    """Zbiór kluczy grup telefonistów oznaczonych jako niedostępne (cache 60 s)."""
    import time as _time
    if _TELDOST_CACHE["v"] is not None and (_time.time() - _TELDOST_CACHE["ts"]) < 60:
        return _TELDOST_CACHE["v"]
    _v = set()
    try:
        _d = db.collection(f"{prefix}admin_config").document("telefonisci_dostepnosc").get()
        if getattr(_d, "exists", False):
            _v = {k for k, x in ((_d.to_dict() or {}).get("niedostepni") or {}).items() if x}
    except Exception as e:
        _flog(f"TELEFONISCI: nie udało się odczytać dostępności ({e}) — wszyscy dostępni")
    _TELDOST_CACHE.update({"ts": _time.time(), "v": _v})
    return _v


def zapisz_niedostepnych_tel(db, prefix, klucze):
    db.collection(f"{prefix}admin_config").document("telefonisci_dostepnosc").set(
        {"niedostepni": {k: (k in set(klucze)) for k, _ in TELEFONISCI_GRUPY},
         "updated_at": datetime.now(timezone.utc)})
    _TELDOST_CACHE.update({"ts": 0, "v": None})


def klucz_telefonistow(user_do):
    """Telefoniści_DE_SKR → "DE_SKR", Telefoniści_FR → "FR"; inny odbiorca → None."""
    _k = str(kanon_grupy(user_do)[0] or "")
    _kl = _klucz_grupy(_k)
    if not _kl.startswith("telefonisci_"):
        return None
    return _kl[len("telefonisci_"):].upper() or None


def tel_niedostepni_dla(klucz, niedostepni):
    if not klucz:
        return False
    if klucz in niedostepni:
        return True
    if klucz in ("DE", "PL"):      # stara wspólna grupa kraju
        return (klucz + "_SKR") in niedostepni or (klucz + "_KOL") in niedostepni
    return False


def naglowek_telefonistow(db, prefix=""):
    """Linia dla AI z niedostępnymi grupami telefonistów. Pusta, gdy wszyscy dostępni."""
    try:
        _n = odczytaj_niedostepnych_tel(db, prefix)
    except Exception:
        _n = set()
    if not _n:
        return ""
    _et = ", ".join(l for k, l in TELEFONISCI_GRUPY if k in _n)
    return (f"[TELEFONIŚCI NIEDOSTĘPNI: {_et}. Dotyczy WYŁĄCZNIE spraw, w których telefon szedłby do TYCH grup — "
            f"w nich NIE delegujesz telefonu (delegacja / ponaglenie / druga próba) i szturchasz klienta innym kanałem "
            f"wg zwykłej kolejności. Wszystkie inne sprawy (inne kraje / grupy) idą normalnie: telefon i WA jak zawsze. Operatorka dzwoniąca (sama dzwoni) "
            f"dzwoni normalnie. NIE zapisujesz tego w tagu: żadnych znaczników niedostępności, blokad telefonu ani "
            f"TEL_WYCZERPANY. Kanał zapisany w tagu NIE zamyka drogi do telefonu — gdy telefoniści wrócą, telefon "
            f"idzie normalnie.]\n")


def grupa_tel_sprawy(data):
    """Klucz grupy telefonistów dla sprawy (woreczek): z tagu tel_user=… albo z języka + towaru."""
    _l = str((data or {}).get("pelna_linia_szturchacza") or "")
    _m = re.search(r'tel_user\s*=\s*([A-Za-zĄĆĘŁŃÓŚŹŻąćęłńóśźż_/ ]+?)(?=[|;.\s]|$)', _l, re.IGNORECASE)
    if _m:
        _k = klucz_telefonistow(_m.group(1))
        if _k:
            return _k
    _j = str((data or {}).get("telefon_jezyk") or "").upper()
    if _j == "UK":
        _j = "ENG"
    if _j in ("DE", "PL"):
        return _j + ("_KOL" if re.search(r'towar_typ\s*=\s*kolektor', _l, re.IGNORECASE) else "_SKR")
    return _j or None


def _tel_zapisz(db, prefix, nr):
    try:
        db.collection(f"{prefix}ew_tel_wpisy").document(str(nr)).set(
            {"ostatni": datetime.now(timezone.utc), "numer_zamowienia": str(nr)})
    except Exception:
        pass


def _blokada_wpisu(db, prefix, blokady, cel, user_do, tresc, tytul, nr):
    """Komunikat blokady (str) albo None, gdy wpis może iść."""
    if not blokady or db is None:
        return None
    # 📵 (10.12.2026) telefoniści oznaczeni w Wieżowcu jako niedostępni → wpis do nich nie idzie
    try:
        _kt = klucz_telefonistow(user_do)
        if _kt and tel_niedostepni_dla(_kt, odczytaj_niedostepnych_tel(db, prefix)):
            return (f"📵 **Wpis do {kanon_grupy(user_do)[0]} NIE został wysłany** — telefoniści są oznaczeni jako "
                    f"niedostępni (Wieżowiec → Ustawienia sprzedawców). Użyj innego kanału (WA / mail / eBay).")
    except Exception:
        pass
    _k = klucz_odbiorcy(cel, user_do)
    _lab = dict(ODBIORCY_PONAGLEN).get(_k, str(user_do or cel))
    _tryb = blokady.get("tryb") or "dzien"
    if _k and czy_ponaglenie(tresc, tytul):
        _cfg = (odczytaj_ponaglenia(db, prefix) or {}).get(_tryb) or {}
        if _cfg.get(_k) is False:
            return (f"🔕 **Ponaglenie do {_lab} NIE zostało wysłane** — ponaglenia do tego miejsca są wyłączone "
                    f"({'nocne przeliczenia' if _tryb == 'noc' else 'operatorzy'}). Czekamy na odpowiedź.")
    # 2h dotyczy zleceń / prób / ponagleń telefonu — informacja („ustalono…”, wynik) przechodzi zawsze
    if _k and _k.startswith("tel_") and nr and (czy_ponaglenie(tresc, tytul) or
                                                 _RE_TEL_ZLECENIE.search(_diament_tytul(tresc) or "")):
        _ost = _tel_ostatni(db, prefix, nr)
        if _ost and (datetime.now(timezone.utc) - _ost) < timedelta(hours=TELEFON_ODSTEP_H):
            try:
                import pytz as _pytz
                _pl = _pytz.timezone("Europe/Warsaw")
                _o = _ost.astimezone(_pl)
            except Exception:
                _o = _ost
            _nast = _o + timedelta(hours=TELEFON_ODSTEP_H)
            return (f"⏳ **Wpis do telefonistów NIE został wysłany** — ostatni wpis w tej sprawie o "
                    f"{_o.strftime('%H:%M')}, kolejny możliwy od {_nast.strftime('%H:%M')}. Czekamy na wynik telefonu.")
    return None


def load_zastepstwa(db, prefix=""):
    """Mapa zastępstw „cała osoba” z Firestore (cache 60s). Zostawiona dla zgodności."""
    return _odczytaj_zastepstwa(db, prefix)[0]


def _norm_grupa_kraj(grupa):
    """Grupa sprawy -> DE/FR/UK/PL albo "" (nieznana). UKPL (stara wspólna grupa) = UK."""
    _g = str(grupa or "").upper().strip()
    if _g == "UKPL":
        _g = "UK"
    return _g if _g in _GRUPY_KRAJ else ""


def rozwiaz_odbiorce_sprzedawcy(user_do, grupa, mapa, mapa_kraj):
    """🟥 Dokąd faktycznie trafia wpis do sprzedawcy — z uwzględnieniem łańcucha zastępstw.

    Dla KAŻDEJ osoby w łańcuchu sprawdzamy po kolei:
      1) kolumnę kraju tej sprawy (np. kinga + FR -> klaudia_k),
      2) „całą osobę” (urlop: klaudia_k -> anna_m),
      3) nic nie ustawione -> to jest odbiorca, koniec.
    Idziemy dalej po łańcuchu (sylwia FR -> klaudia_k -> urlop -> kinga), najwyżej
    _ZAST_MAX_KROKOW przeskoków. Pętla (A->B->A) = zatrzymujemy się przed powtórzeniem.

    Zwraca (finalny_nick, sciezka), gdzie sciezka = [(nick, powod_przeskoku_do_niego), ...];
    pierwszy element to sprzedawca ze wsadu z powodem None. Brak zmian -> sciezka 1-elementowa.
    Grupy (Telefoniści_*, Operatorzy_*, EA…) i osoby spoza SPRZEDAWCY są nietykalne."""
    _start = user_do
    if not _start or _start not in SPRZEDAWCY:
        return user_do, [(user_do, None)]
    _kraj = _norm_grupa_kraj(grupa)
    mapa = mapa or {}
    mapa_kraj = mapa_kraj or {}
    _sciezka = [(_start, None)]
    _odwiedzeni = {_start}
    _cur = _start
    for _ in range(_ZAST_MAX_KROKOW):
        _nast, _powod = None, None
        _kr = mapa_kraj.get(_cur) or {}
        if _kraj and isinstance(_kr, dict) and _kr.get(_kraj) and _kr.get(_kraj) != _cur:
            _nast, _powod = _kr.get(_kraj), _kraj
        elif mapa.get(_cur) and mapa.get(_cur) != _cur:
            _nast, _powod = mapa.get(_cur), "urlop"
        if not _nast or _nast == _cur:
            break
        if _nast not in SPRZEDAWCY:
            # bezpiecznik: ktoś wpisał do bazy nick spoza listy — nie ryzykujemy błędu 400
            _flog(f"ZASTEPSTWA: {_cur} -> {_nast} poza lista sprzedawcow — zatrzymuje")
            break
        if _nast in _odwiedzeni:
            _flog(f"ZASTEPSTWA: petla w ustawieniach ({_cur} -> {_nast}) — zatrzymuje na {_cur}")
            break
        _sciezka.append((_nast, _powod))
        _odwiedzeni.add(_nast)
        _cur = _nast
    return _cur, _sciezka


def opis_sciezki_zastepstw(sciezka):
    """'sylwia (FR) → klaudia_k (urlop) → kinga' — do stopki we wpisie."""
    if not sciezka or len(sciezka) < 2:
        return ""
    _cz = [str(sciezka[0][0])]
    for _nick, _powod in sciezka[1:]:
        _cz[-1] = f"{_cz[-1]} ({_powod})"
        _cz.append(str(_nick))
    return " → ".join(_cz)


def apply_zastepstwo(user_do, mapa):
    """user_do sprzedawcy -> zastępca, jeśli ustawiony.

    Zwraca (finalny_user_do, oryginalny_nick_albo_None).
    Podmiana odpala się WYŁĄCZNIE dla nicków z SPRZEDAWCY — grupy (Telefoniści_*,
    Operatorzy_*, EA, SZTURZE_WSPARCIE) i inne osoby (justyna) są nietykalne.
    """
    if not user_do or not mapa:
        return user_do, None
    if user_do not in SPRZEDAWCY:
        return user_do, None
    zast = mapa.get(user_do)
    if not zast or zast == user_do:
        return user_do, None
    if zast not in SPRZEDAWCY:
        # bezpiecznik: ktoś wpisał do bazy nick spoza listy — nie ryzykujemy błędu 400
        return user_do, None
    return zast, user_do


# 🟥 Grupy o nazwach z DWOMA podkreślnikami — heurystyka niżej uznałaby je za osobę
#    (wzór „Słowo_XX” ma jeden podkreślnik), a forum odrzuciłoby wpis. Dlatego jawna lista.
#    Telefoniści DE i PL od 10.2026 rozdzieleni wg przedmiotu: SKR = skrzynie, KOL = kolektory.
KNOWN_GROUPS = {
    "Telefoniści_DE_SKR", "Telefoniści_DE_KOL",
    "Telefoniści_PL_SKR", "Telefoniści_PL_KOL",
}


def _nfc(txt):
    """Ujednolica zapis polskich liter (np. „ś” jako jeden znak, nie „s” + kreska) — forum porównuje
    nazwy znak po znaku, a AI bywa zwraca „ś” w rozłożonej postaci (wygląda tak samo, a nie pasuje)."""
    import unicodedata as _ud
    return _ud.normalize("NFC", str(txt or "")).strip()


# 🟥 (07.12.2026) GRUPY FORUM — pisownia kanoniczna. Tag wraca z panelu małymi literami
#    (np. sped_user=spedycja_reklamacje), AI przepisuje to do user_do, a forum szuka wtedy OSOBY
#    o takim nicku → 400 „Nie udało się ustalić użytkowników forumowych”. Przed wysyłką
#    rozpoznajemy grupę bez względu na wielkość liter / ogonki / spacje vs podkreślniki.
GRUPY_FORUM_KANON = [
    "SZTURZE_WSPARCIE", "SPEDYCJA_REKLAMACJE", "NIEPOZAMYKANE AUSTAUSCHE", "DZIAŁ_EKSPERCKI",
    "TEAM_ATOMOWKI", "EA",
    "Operatorzy_DE", "Operatorzy_FR", "OPERATORZY_UK", "OPERATORZY_PL", "Operatorzy_UK/PL",
    "Telefoniści_DE_SKR", "Telefoniści_DE_KOL", "Telefoniści_PL_SKR", "Telefoniści_PL_KOL",
    "Telefoniści_FR", "Telefoniści_IT", "Telefoniści_ES", "Telefoniści_ENG",
]


def _klucz_grupy(nazwa):
    import unicodedata as _ud
    _t = _ud.normalize("NFKD", str(nazwa or "")).replace("ł", "l").replace("Ł", "L")
    _t = "".join(c for c in _t if not _ud.combining(c)).lower().strip()
    return re.sub(r"[\s_\-]+", "_", _t)


_GRUPY_PO_KLUCZU = {_klucz_grupy(g): g for g in GRUPY_FORUM_KANON}


def kanon_grupy(user_do):
    """Znana grupa forum (dowolna wielkość liter) → (pisownia kanoniczna, True). Inaczej (bez zmian, False)."""
    _g = _GRUPY_PO_KLUCZU.get(_klucz_grupy(user_do))
    return (_g, True) if _g else (user_do, False)


# 🟥 (09.12.2026) KURIER ZE WSADU — odczyt programu, nie AI.
#    „Typ kuriera” stoi we wsadzie zawsze w tym samym miejscu (kolumna panelu / linia TYP_KURIERA).
#    Program go wyciąga i podaje AI jako twardą daną; po odpowiedzi AI porównuje.
_KURIER_KANON = {"UPS": "UPS", "FEDEX": "FEDEX", "FED EX": "FEDEX", "DB SCHENKER": "DBSCHENKER",
                 "DBSCHENKER": "DBSCHENKER", "SCHENKER": "DBSCHENKER"}
_RE_KURIER_ETYKIETA = re.compile(r'Typ\s*kuriera\s*[:\t ]\s*(UPS|FED\s?EX|DB\s?SCHENKER|SCHENKER)', re.IGNORECASE)
_RE_KURIER_SLOWO = re.compile(r'(?<![A-Za-z0-9_=.\-])(UPS|FED\s?EX|DB\s?SCHENKER|DBSCHENKER|SCHENKER)(?![A-Za-z0-9_])',
                              re.IGNORECASE)


def _kanon_kuriera(k):
    return _KURIER_KANON.get(re.sub(r'\s+', ' ', str(k or "")).strip().upper())


def kurier_ze_wsadu(tekst):
    """Kurier z „Typ kuriera” we wsadzie panelu (UPS / FEDEX / DBSCHENKER) albo None, gdy brak lub niejednoznaczny.
    Czyta tylko część panelową: bez tagu C#, bez rolek i bez kontekstu forum / nagłówków programu."""
    t = str(tekst or "")
    for _stop in ("[FORUM_CONTEXT", "ROLKA_START", "📞 WYNIK TELEFONU", "--- HISTORIA", "[HISTORIA"):
        _i = t.find(_stop)
        if _i >= 0:
            t = t[:_i]
    t = re.sub(r'(?im)^\s*\[[^\]\n]*\]\s*$', ' ', t)           # nagłówki programu [ ... ]
    t = re.sub(r'(?is)c#\s*:.*?next\s*=\s*[0-9.]+', ' ', t)       # tag C#...NEXT=
    t = re.sub(r'(?i)c#\s*:\S*', ' ', t)
    _m = _RE_KURIER_ETYKIETA.search(t)
    if _m:
        return _kanon_kuriera(_m.group(1))
    _zn = {_kanon_kuriera(m.group(1)) for m in _RE_KURIER_SLOWO.finditer(t)}
    _zn.discard(None)
    return _zn.pop() if len(_zn) == 1 else None


def naglowek_kuriera(tekst):
    """Linia dla AI na górze wsadu z kurierem odczytanym przez program. Pusta, gdy nie da się odczytać."""
    _k = kurier_ze_wsadu(tekst)
    if not _k:
        return ""
    return (f"[KURIER ZE WSADU — odczyt programu z kolumny „Typ kuriera”: {_k}. To informacja na PIERWSZY RUCH "
            f"(pierwsza wiadomość / delegacja telefonu dla telefonistek): podajesz tego kuriera, NIE zgadujesz innego. "
            f"Jeśli kurier był już zamówiony albo zmieniony (tag: KURIER_PRZEWOZNIK / ZLECONY / ZMIANA_KURIERA, forum), "
            f"obowiązuje TEN zamówiony — z jakiegoś powodu tak go zamówiono; NIE każesz go poprawiać na kuriera ze wsadu. "
            f"Kurier we wcześniejszych wpisach Chatoszturka AI nie jest źródłem. Paleta / kilka skrzyń może, ale nie musi "
            f"oznaczać zmiany kuriera — decyduje człowiek. KOLEKTOR = zawsze UPS.]\n")


def sprawdz_kuriera_odpowiedzi(ai_text, kurier_wsad):
    """Po odpowiedzi AI: kurier w tagu (KURIER_PRZEWOZNIK=) / „Kurier:” w delegacji ≠ kurier ze wsadu → opis problemu.
    Pomija kolektor (zawsze UPS) i potwierdzoną zmianę kuriera (ZMIANA_KURIERA)."""
    if not kurier_wsad or not ai_text:
        return None
    _t = str(ai_text)
    _tl = _t.lower()
    if "zmiana_kuriera" in _tl or re.search(r'towar_typ\s*=\s*kolektor', _tl):
        return None
    _inni = set()
    for _m in re.finditer(r'kurier_przewoznik\s*=\s*([A-Za-z ]{2,12}?)(?=[|;.\s]|$)', _t, re.IGNORECASE):
        _k = _kanon_kuriera(_m.group(1))
        if _k and _k != kurier_wsad:
            _inni.add(_k)
    for _m in re.finditer(r'Kurier\s*:\s*(UPS|FED\s?EX|DB\s?SCHENKER|SCHENKER)', _t, re.IGNORECASE):
        _k = _kanon_kuriera(_m.group(1))
        if _k and _k != kurier_wsad:
            _inni.add(_k)
    if _inni:
        return f"Kurier w odpowiedzi: {', '.join(sorted(_inni))}, a we wsadzie („Typ kuriera”): {kurier_wsad}"
    return None


def _is_individual_user(nick):
    """True jeśli nick to pojedynczy user (type=1), False jeśli grupa (type=2)."""
    if not nick:
        return True
    nick = _nfc(nick)
    # 🟥 Telefoniści_* to ZAWSZE grupa — bez względu na końcówkę (_PL_SKR, _DE_KOL…) i wielkość liter.
    #    Wcześniej Telefoniści_PL_SKR potrafiło zostać uznane za osobę (type=1) → forum: „Nie udało się
    #    ustalić użytkowników forumowych” i wpis nie powstawał.
    if nick.lower().startswith("telefoni"):
        return False
    # Jawna lista grup
    if nick in KNOWN_GROUPS or nick.lower() in {g.lower() for g in KNOWN_GROUPS}:
        return False
    # Jawna whitelista
    if nick in KNOWN_INDIVIDUAL_USERS:
        return True
    if nick.lower() in {u.lower() for u in KNOWN_INDIVIDUAL_USERS}:
        return True
    # Heurystyka: grupa = wszystko WIELKIMI lub z "/"
    if nick.isupper():
        return False
    if "/" in nick:
        return False
    # Grupy "mieszane": Telefoniści_DE, Operatorzy_DE
    import re as _re
    if _re.match(r'^[A-ZĄĆĘŁŃÓŚŹŻ][a-ząćęłńóśźż]+_[A-Z]{2,}$', nick):
        return False
    # Domyślnie: user
    return True


# --- DEBUG LOG ---
FORUM_DEBUG = True  # True = loguj wszystko do session_state

def _flog(msg):
    """Loguj do session_state (widoczne w UI) + print (logi Streamlit Cloud)"""
    if not FORUM_DEBUG:
        return
    if "forum_debug_log" not in st.session_state:
        st.session_state.forum_debug_log = []
    st.session_state.forum_debug_log.append(msg)
    print(f"[FORUM_DEBUG] {msg}")

def _get_bearer():
    return st.secrets.get("FORUM_BEARER_TOKEN", "")

def _headers():
    return {
        "Content-Type": "application/json",
        "Authorization": f"Bearer {_get_bearer()}"
    }


# ==========================================
# PISANIE — CreatePost
# ==========================================

def forum_write(post_id, do_odp_id, user_do, tresc, user_do_type=1, user_od=None, ai_user=None, tytul=None):
    """Wpis na forum (CreatePost).

    user_od:
      - chatoszturek (default) → wpis idzie od bota (autopilot)
      - Operatorzy_DE/FR/UK/PL → wpis idzie z grupy, w nawiasie pojawi się user_rzeczywisty

    ai_user: FAKTYCZNY AUTOR wpisu = login osoby/konta które naprawdę pisze (brief §3.2):
             - sesja prowadzona przez operatora → login operatora na forum (np. "kasia_k", "oliwia_m", "ewelina_g"),
             - autopilot / sesja bez operatora → "chatoszturek".
             Trafia do pola SubThread.UserRzeczywisty i wyświetla się na forum jako "GRUPA (login)".

    PRYWATNOŚĆ (brief §6.3a/§3.3): AiUser = ZAWSZE konto AI tej integracji ("chatoszturek"),
    NIGDY nick operatora-człowieka. Nick/login faktycznego autora idzie do UserRzeczywisty.
    """
    if user_od is None:
        user_od = FORUM_USER

    # Stempel autora w treści — widoczne „przerobione przez" gdy za wpisem stoi OPERATOR (nie bot).
    if ai_user and ai_user != FORUM_USER and tresc and "Przerobione przez:" not in tresc:
        tresc = f"{tresc}<br><i>Przerobione przez: {ai_user}</i>"

    # from_user_type: 1=user, 2=grupa (jeśli wysyła grupa operatorów)
    from_user_type = 1 if _is_individual_user(user_od) else 2

    # UserRzeczywisty = faktyczny autor (login): operator (sesja) lub chatoszturek (autopilot/brak).
    user_rzeczywisty = ai_user if ai_user else FORUM_USER

    _flog(f"WRITE: post_id={post_id}, do_odp_id={do_odp_id}, user_do={user_do}, type={user_do_type}")
    _flog(f"WRITE: user_od={user_od}, from_type={from_user_type}, AiUser={FORUM_USER}, UserRzeczywisty={user_rzeczywisty}, tytul='{tytul}'")
    _flog(f"WRITE: tresc={tresc[:80]}...")
    
    payload = {
        "thread": {
            "id": post_id,
            "title": tytul,
            "fromUser": user_od,
            "fromUserType": from_user_type,
            "toUser": user_do,
            "toUserType": user_do_type,
            "private": False
        },
        "subThread": {
            "id": do_odp_id,
            "text": tresc,
            "fromUser": user_od,
            "fromUserType": from_user_type,
            "toUser": user_do,
            "toUserType": user_do_type,
            "type": 0,
            "title": tytul,
            "private": False,
            "AiGenerated": 1,
            "AiUser": FORUM_USER,            # ZAWSZE konto AI (chatoszturek) — brief §6.3a/§3.3
            "UserRzeczywisty": user_rzeczywisty,  # faktyczny autor: operator (sesja) lub chatoszturek (autopilot)
            "SilentConfirmAfterCreate": False,    # brief §5.1
        }
    }
    
    try:
        resp = requests.post(
            f"{FORUM_API_BASE}/api/wpisy/CreatePost",
            headers=_headers(),
            json=payload,
            timeout=30
        )
        resp.raise_for_status()
        data = resp.json()
        
        if data.get("status") == "SUCCESS":
            msg = data.get("message", "")
            id_match = re.search(r'\(id:\s*(\d+)\)', msg)
            if not id_match:
                id_match = re.search(r'id[:\s]+(\d+)', msg, re.IGNORECASE)
            if not id_match:
                id_match = re.search(r'(\d{7,})', msg)
            new_id = int(id_match.group(1)) if id_match else None
            
            _flog(f"WRITE RESULT: success=True, new_id={new_id}, msg={msg[:100]}")
            
            if not new_id:
                import streamlit as _st
                _st.toast(f"⚠️ Forum API OK ale brak ID w: {msg[:200]}")
            
            return {
                "success": True,
                "new_post_id": new_id,
                "message": msg,
                "link": f"{FORUM_API_BASE}/Wpisy/detailWpis?id={post_id}&do_odpid={new_id}#odp-{new_id}" if new_id else None
            }
        else:
            # forum ODPOWIEDZIAŁO i odmówiło — wpis na pewno nie powstał, można ponowić
            return {"success": False, "error": data.get("message", "Nieznany błąd"), "odmowa": True}
    
    except requests.exceptions.HTTPError as e:
        # DIAGNOSTYKA: pokaz TRESC odpowiedzi forum (nie tylko kod HTTP). Przy 401 mowi, czy to
        # nieważny/wygasly TOKEN (auth), czy nieautoryzowany ODBIORCA/grupa. Bez tego widac samo "401".
        _body = ""
        try:
            if e.response is not None:
                _body = e.response.text[:800]
        except Exception:
            _body = ""
        _flog(f"WRITE HTTP ERROR: {e} | odpowiedz forum: {_body}")
        # 4xx = forum odrzuciło żądanie (wpis nie powstał). 5xx/timeout = nie wiemy — NIE ponawiamy,
        # żeby nie zrobić dubla.
        _kod = None
        try:
            _kod = e.response.status_code if e.response is not None else None
        except Exception:
            _kod = None
        return {"success": False, "error": f"{e} | odpowiedz forum: {_body}",
                "odmowa": bool(_kod and 400 <= int(_kod) < 500)}
    except requests.exceptions.ConnectionError as e:
        # 🟥 (27.12.2026) brak połączenia z serwerem forum — wpis NA PEWNO nie powstał (ReadTimeout jest osobno niżej)
        if isinstance(e, requests.exceptions.ReadTimeout) or "read timed out" in str(e).lower():
            return _po_timeoucie(e, post_id, do_odp_id, tresc)
        _flog(f"WRITE ERROR (brak połączenia): {e}")
        return {"success": False, "nie_powstal": True,
                "error": "Brak połączenia z forum — wpis NA PEWNO nie powstał, można wkleić ręcznie. "
                         f"({str(e)[:120]})"}
    except requests.exceptions.Timeout as e:
        return _po_timeoucie(e, post_id, do_odp_id, tresc)
    except Exception as e:
        _flog(f"WRITE ERROR: {e}")
        return {"success": False, "error": str(e)}


def _po_timeoucie(e, post_id, do_odp_id, tresc):
    """🟥 (27.12.2026) Forum nie odpowiedziało w 30 s — wpis MÓGŁ powstać. Sprawdzamy na forum (pod tym samym
    wpisem / w wątku), czy jest świeży wpis z tą treścią. Jest → traktujemy jak sukces (bez dubla).
    Nie ma → prosimy o ręczne wklejenie. Nie da się sprawdzić → ostrzeżenie „sprawdź przed wklejeniem”."""
    _flog(f"WRITE TIMEOUT: {e} — sprawdzam, czy wpis powstał")
    import time as _time
    _probka = re.sub(r'\s+', ' ', _html_na_tekst(tresc or "")).strip()[:80]
    if len(_probka) >= 15:
        for _proba in range(2):
            _time.sleep(5 if _proba == 0 else 10)
            try:
                _r = forum_read(branch_id=do_odp_id, max_pages=2) if do_odp_id else forum_read(root_id=post_id, max_pages=2)
            except Exception:
                _r = None
            if not (_r and _r.get("success")):
                continue
            for _p in reversed(_r.get("posts") or []):
                _t = re.sub(r'\s+', ' ', _html_na_tekst(_p.get("Text") or "")).strip()
                if _probka and _probka in _t and _p.get("Id"):
                    _nid = int(_p.get("Id"))
                    _flog(f"WRITE TIMEOUT → wpis JEST na forum (id {_nid}) — bez dubla")
                    return {"success": True, "new_post_id": _nid, "message": "zapisany (potwierdzony po timeoucie)",
                            "link": f"{FORUM_API_BASE}/Wpisy/detailWpis?id={post_id}&do_odpid={_nid}#odp-{_nid}"}
            _flog("WRITE TIMEOUT → wpisu NIE MA na forum")
            return {"success": False, "nie_powstal": True,
                    "error": "Forum nie odpowiedziało w 30 s, sprawdziłem — wpisu NIE MA na forum, można wkleić ręcznie."}
    return {"success": False,
            "error": "Forum nie odpowiedziało w 30 s i nie udało się sprawdzić, czy wpis powstał — "
                     "SPRAWDŹ NA FORUM przed ręcznym wklejeniem (żeby nie było dubla)."}


# ==========================================
# CZYTANIE — GetPostTree
# ==========================================

def forum_read(branch_id=None, root_id=None, leaf_id=None, max_pages=5,
               login_requested_by=None, login_acting_as=None, member_type_acting_as=None):
    """Czytanie drzewka (GetPostTree).

    PRYWATNOŚĆ (brief §5.2): stare pole "login" USUNIĘTE. Autoryzacja przez stały bearer token,
    tożsamość w body:
      - login_requested_by: login wykonującego zapytanie; domyślnie konto AI "chatoszturek".
      - login_acting_as / member_type_acting_as: opcjonalne — z czyjej perspektywy czytać drzewko
        (czytanie jako grupa: login_acting_as=grupa, member_type_acting_as=2).
    """
    all_posts = []
    thread_title = ""

    for page in range(1, max_pages + 1):
        # FIX 406 (potwierdzone przez IT forum): GetPostTree WYMAGA LoginActingAs (string) oraz
        # MemberTypeActingAs (int: 1=user, 2=grupa). Bez nich serwer zwraca 406 Not Acceptable.
        # Domyślnie czytamy z perspektywy konta wykonującego zapytanie (LoginRequestedBy), typ=user.
        _lrb = login_requested_by or FORUM_USER
        _laa = login_acting_as or _lrb
        _mta = member_type_acting_as if member_type_acting_as else (
            1 if _is_individual_user(_laa) else 2)
        payload = {
            "root": root_id,
            "branch": branch_id,
            "leaf": leaf_id,
            "WholePage": None,
            "LoginRequestedBy": _lrb,           # brief §5.2 — zastępuje "login"; bez JWT
            "LoginActingAs": _laa,              # WYMAGANE (fix 406)
            "MemberTypeActingAs": _mta,         # WYMAGANE (fix 406): 1=user, 2=grupa
            "PagingInfo": {
                "CurrentPage": page
            }
        }

        try:
            resp = requests.post(
                f"{FORUM_API_BASE}/api/wpisy/GetPostTree",
                headers=_headers(),
                json=payload,
                timeout=30
            )
            resp.raise_for_status()
            data = resp.json()
            
            if data.get("status") != "SUCCESS" or not data.get("tree"):
                if page == 1:
                    return {"success": False, "error": data.get("message", "Brak danych")}
                break
            
            tree = data["tree"]
            if page == 1:
                thread_title = tree.get("Title", "")
            
            post_list = tree.get("PostList", [])
            if not post_list:
                break
            
            for p in post_list:
                all_posts.append({
                    "Id": p.get("Id"),
                    "Do_Odpid": p.get("Do_Odpid"),
                    "Text": p.get("Text", ""),
                    "Title": p.get("Title") or p.get("Tytul") or p.get("title") or p.get("PostTitle") or "",
                    "UserAddName": p.get("UserAddName", ""),
                    "UserAddType": p.get("UserAddType"),       # brief §5.2: 1=user, 2=grupa
                    "UserOdInGroup": p.get("UserOdInGroup"),   # brief §5.2: faktyczny autor gdy nadawca=grupa
                    "UserToName": p.get("UserToName", ""),
                    "DateAdd": p.get("DateAdd", ""),
                    "Level": p.get("Level", 0),
                    "Hierarchy": p.get("Hierarchy", ""),
                })
            
            paging = tree.get("PagingInfo", {})
            total_pages = paging.get("TotalPages", 1)
            if page >= total_pages:
                break
        
        except Exception as e:
            if page == 1:
                return {"success": False, "error": str(e)}
            break
    
    return {
        "success": True,
        "posts": all_posts,
        "thread_title": thread_title,
        "count": len(all_posts)
    }


def forum_read_subtree(branch_id=None, leaf_id=None, root_id=None, from_post_id=None, nrzam=None):
    """
    Czyta wątek forum i wyciąga ORAZ FILTRUJE powiązane odpowiedzi.
    Rozszerzone zabezpieczenia, które ZAWSZE odcinają śmietnik z innych zamówień,
    nawet w trybie awaryjnego doczytywania (fallback leaf).
    """
    result = forum_read(branch_id=branch_id, root_id=root_id, leaf_id=leaf_id)
    if not result.get("success"):
        return result
    
    start_hierarchy = None
    root_text = ""
    _root_post = None
    for p in result["posts"]:
        if p["Id"] == from_post_id:
            start_hierarchy = p["Hierarchy"]
            root_text = p.get("Text", "")
            _root_post = p
            break
    
    # BEZPIECZNIK: Sprawdzamy, czy wczytany post faktycznie dotyczy naszego zamówienia
    #    (08.12.2026: także po TYTULE wpisu — ręczne wpisy mają numer często tylko w tytule)
    if start_hierarchy and nrzam:
        if str(nrzam) not in root_text and not wpis_dotyczy_zamowienia(nrzam, _root_post):
            _flog(f"  → UWAGA! Post {from_post_id} dotyczy innego numeru niż {nrzam}! Ignoruję to fałszywe ID.")
            start_hierarchy = None  
    
    if not start_hierarchy and not nrzam:
        return {"success": False, "error": f"Nie znaleziono wpisu {from_post_id} lub fałszywe ID"}
    
    filtered = []
    seen_ids = set()
    for p in result["posts"]:
        pid = p["Id"]
        
        # 1. Pasuje do drzewka odpowiedzi (i przeszło bezpiecznik)
        if start_hierarchy and p["Hierarchy"].startswith(start_hierarchy):
            if pid not in seen_ids:
                filtered.append(p)
                seen_ids.add(pid)
            continue
            
        # 2. Pasuje po numerze zamówienia (nawet z błędem w hierarchii lub trybem awaryjnym)
        if nrzam and wpis_dotyczy_zamowienia(nrzam, p):
            if pid not in seen_ids:
                filtered.append(p)
                seen_ids.add(pid)
                
    if not filtered:
        return {"success": False, "error": f"Brak powiązanych postów dla zamówienia {nrzam}"}

    # 🟥 GŁÓWNY / POBOCZNY (11.2026): każdy wpis dostaje informację, z KTÓREGO podwątku jest
    #    i jakie było pytanie na początku tego podwątku. Wpis z numerem zamówienia, ale z innego
    #    podwątku (np. pytanie poboczne do sprzedawcy), nie może być brany za odpowiedź na naszą
    #    główną sprawę — model musi to widzieć.
    try:
        _po_id = {}
        for _q in result["posts"]:
            try:
                _po_id[int(_q.get("Id"))] = _q
            except Exception:
                continue

        def _korzen(_post):
            try:
                _cur = int(_post.get("Id"))
            except Exception:
                return None
            for _ in range(40):
                _pp = _po_id.get(_cur)
                if _pp is None:
                    return _cur
                try:
                    _r = int(_pp.get("Do_Odpid") or 0)
                except Exception:
                    _r = 0
                if not _r or _r not in _po_id:
                    return _cur
                # rodzic = sam początek wątku (bez rodzica i bez naszego numeru) → stoimy na początku podwątku
                _rp = _po_id.get(_r) or {}
                try:
                    _rr = int(_rp.get("Do_Odpid") or 0)
                except Exception:
                    _rr = 0
                if (not _rr or _rr not in _po_id) and nrzam and str(nrzam) not in str(_rp.get("Text") or ""):
                    return _cur
                _cur = _r
            return _cur

        _oznaczone = []
        for p in filtered:
            q = dict(p)
            if start_hierarchy and str(p.get("Hierarchy") or "").startswith(start_hierarchy):
                q["_grupa"] = "GLOWNY"
                _kid = from_post_id
            else:
                _kid = _korzen(p)
                q["_grupa"] = ("POBOCZNY" if start_hierarchy else "PODWATEK") + f":{_kid}"
            _kp = None
            try:
                _kp = _po_id.get(int(_kid)) if _kid is not None else None
            except Exception:
                _kp = None
            if _kp:
                q["_pytanie"] = _strip_html(str(_kp.get("Text") or ""))[:160]
                q["_pytanie_do"] = str(_kp.get("UserToName") or "")
                q["_pytanie_od"] = str(_kp.get("UserAddName") or "")
            _oznaczone.append(q)
        filtered = _oznaczone
    except Exception as _e_ozn:
        _flog(f"  → oznaczanie GŁÓWNY/POBOCZNY nieudane: {_e_ozn}")

    filtered = sorted(filtered, key=lambda x: x.get("DateAdd", ""))
    
    return {
        "success": True,
        "posts": filtered,
        "thread_title": result["thread_title"],
        "count": len(filtered)
    }


# ==========================================
# PARSOWANIE MARKERÓW Z ODPOWIEDZI AI
# ==========================================

FORUM_MARKER_PATTERN = re.compile(r'\[FORUM_(WRITE|READ)\|([^\]]+)\]', re.DOTALL)

# ==========================================
# 🟥 MARKERY W ZŁYM FORMACIE (10.2026)
# ==========================================
# Model bywa nieposłuszny i zamiast jednej linii [FORUM_WRITE|...] wypisuje „strukturę danych”:
#   [{"marker": "FORUM_WRITE", "payload": {"cel": "...", "user_do": "...", "tresc": "..."}}]
# Taki zapis nie był rozpoznawany: wpis NIE powstawał, a operator widział nieczytelny kod.
# Tu przerabiamy go na właściwy format, ZANIM ktokolwiek zacznie szukać markerów.
_SYGN_MARKERA_JSON = re.compile(r'["\']\s*(?:marker|type|action)\s*["\']\s*:\s*["\']\s*FORUM_(?:WRITE|READ)', re.IGNORECASE)


def _marker_z_obiektu(obj):
    """Słownik z „marker/payload” → linia [FORUM_WRITE|...]. None, gdy to nie marker."""
    if not isinstance(obj, dict):
        return None
    _rodzaj = str(obj.get("marker") or obj.get("type") or obj.get("action") or "").upper().strip()
    if _rodzaj not in ("FORUM_WRITE", "FORUM_READ", "WRITE", "READ"):
        return None
    _rodzaj = "WRITE" if "WRITE" in _rodzaj else "READ"
    _p = obj.get("payload") or obj.get("params") or obj.get("parameters") or obj
    if not isinstance(_p, dict):
        return None
    def _v(k):
        _x = _p.get(k)
        return "" if _x is None else str(_x).strip()
    def _czysc(x):
        # nawias ] zamknąłby marker przedwcześnie — zamieniamy oba nawiasy kwadratowe na okrągłe
        return x.replace("[", "(").replace("]", ")").replace("\r", "")
    if _rodzaj == "WRITE":
        _cel, _ud, _tr = _kanon_cel(_v("cel")), _v("user_do"), _v("tresc")
        if not _cel and not _tr:
            return None
        _cz = [f"cel={_czysc(_cel)}"]
        if _ud:
            _cz.append(f"user_do={_czysc(_ud)}")
        if _v("do_odp_id"):
            _cz.append(f"do_odp_id={_czysc(_v('do_odp_id'))}")
        if _v("tytul"):
            _cz.append(f"tytul={_czysc(_v('tytul')).replace('|', '/')}")
        _cz.append(f"tresc={_czysc(_tr).replace(chr(10), '<br>')}")
        return "[FORUM_WRITE|" + "|".join(_cz) + "]"
    _cz = []
    if _v("cel"):
        _cz.append(f"cel={_czysc(_v('cel'))}")
    if _v("forum_id"):
        _cz.append(f"forum_id={_czysc(_v('forum_id'))}")
    return ("[FORUM_READ|" + "|".join(_cz) + "]") if _cz else None


def _kanon_cel(cel):
    """'czatosztur_fr' → 'CZATOSZTUR_FR' (nazwa dokładnie jak w mapie wątków), inne bez zmian."""
    _c = str(cel or "").strip()
    try:
        if _c and _c not in FORUM_THREADS:
            for _k in FORUM_THREADS:
                if _k.lower() == _c.lower():
                    return _k
    except Exception:
        pass
    return _c


def normalizuj_markery(text):
    """Przerabia markery zapisane przez model jako JSON/listę na jednoliniowe [FORUM_WRITE|...].
    Tekst bez takich zapisów wraca bez zmian. Bezpieczne do wielokrotnego wywołania."""
    import json as _json
    _t = str(text or "")
    if not _SYGN_MARKERA_JSON.search(_t):
        return _t
    _dec = _json.JSONDecoder()
    _out, _i, _zmian = [], 0, 0
    while _i < len(_t):
        _ch = _t[_i]
        if _ch in "[{" and _SYGN_MARKERA_JSON.search(_t, _i, _i + 4000):
            _obj, _end = None, None
            try:
                _obj, _end = _dec.raw_decode(_t, _i)
                _end = _end
            except Exception:
                # zapis w stylu Pythona (pojedyncze cudzysłowy) — próbujemy ostrożnie
                _obj = None
            if _obj is not None:
                _lista = _obj if isinstance(_obj, list) else [_obj]
                _mk = [_marker_z_obiektu(_o) for _o in _lista]
                _mk = [m for m in _mk if m]
                if _mk:
                    _out.append("\n".join(_mk))
                    _i = _end
                    _zmian += len(_mk)
                    continue
        _out.append(_ch)
        _i += 1
    _wynik = "".join(_out)
    if _zmian:
        # zdejmij otoczkę bloku kodu (```json ... ```) wokół przerobionych markerów
        _wynik = re.sub(r'```[a-zA-Z]*\s*((?:\[FORUM_(?:WRITE|READ)\|[^\]]*\]\s*)+)```',
                        lambda m: m.group(1).strip(), _wynik)
        try:
            _flog(f"NORMALIZACJA MARKERÓW: przerobiono {_zmian} marker(y) z formatu JSON")
        except Exception:
            pass
    return _wynik


def _usun_nieczytelne_markery(text):
    """Resztki zapisu JSON, których nie dało się odczytać → czytelny komunikat zamiast kodu."""
    _t = str(text or "")
    if not _SYGN_MARKERA_JSON.search(_t):
        return _t, False
    _komunikat = ("\n\n⚠️ **AI zapisało wpis na forum w nieczytelnym formacie — wpis NIE został wysłany.** "
                  "Poproś Szturchacza o ponowne wygenerowanie odpowiedzi dla tej sprawy.\n\n")
    _nowy = re.sub(r'```[a-zA-Z]*\s*[\[{][\s\S]*?```',
                   lambda m: _komunikat if _SYGN_MARKERA_JSON.search(m.group(0)) else m.group(0), _t)
    if _nowy == _t:
        _nowy = _t + _komunikat
    return _nowy, True

_START_MARKERA = re.compile(r'\[FORUM_(WRITE|READ)\|')


def _znajdz_markery(text):
    """🟥 Markery [FORUM_WRITE|...] z LICZENIEM NAWIASÓW (10.2026).
    Stary wzorzec kończył marker na PIERWSZYM znaku „]” — treść z np. „Kurier: [UPS]”
    była obcinana w tym miejscu, a reszta zostawała w odpowiedzi jako śmieci.
    Teraz marker kończy się na nawiasie, który zamyka CAŁY [FORUM_...|...].
    Zwraca listę (akcja, parametry, surowy_tekst_markera)."""
    _t = str(text or "")
    _out, _i = [], 0
    while True:
        _m = _START_MARKERA.search(_t, _i)
        if not _m:
            break
        _j = _m.end()
        _nast = _START_MARKERA.search(_t, _j)
        _limit = _nast.start() if _nast else len(_t)
        _gl, _koniec = 1, None
        for _k in range(_j, _limit):
            _c = _t[_k]
            if _c == "[":
                _gl += 1
            elif _c == "]":
                _gl -= 1
                if _gl == 0:
                    _koniec = _k
                    break
        if _koniec is None:
            # nawiasy się nie bilansują — zachowanie jak dawniej: pierwszy „]”
            _koniec = _t.find("]", _j, _limit)
            if _koniec == -1:
                _i = _j
                continue
        _out.append((_m.group(1), _t[_j:_koniec], _t[_m.start():_koniec + 1]))
        _i = _koniec + 1
    return _out


def parse_forum_markers(ai_response):
    markers = []
    
    for _akcja, _param, _surowy in _znajdz_markery(ai_response):
        action = _akcja.lower()
        params_str = _param
        
        params = {}
        if action == "write" and "|tresc=" in params_str:
            before_tresc, tresc = params_str.split("|tresc=", 1)
            params["tresc"] = tresc.strip()
            for part in before_tresc.split("|"):
                if "=" in part:
                    k, v = part.split("=", 1)
                    params[k.strip()] = v.strip()
            # 🟥 (17.12.2026) model bywa niedokładny i dopisuje |staly=KLUCZ PO treści — wtedy parametr
            #    lądował w tekście wpisu, a program nie wiedział, że to wpis klienta stałego.
            _m_st = _RE_STALY_W_TRESCI.search(params["tresc"])
            if _m_st:
                if not params.get("staly"):
                    params["staly"] = _m_st.group(1)
                params["tresc"] = _RE_STALY_W_TRESCI.sub("", params["tresc"]).strip()
        else:
            for part in params_str.split("|"):
                if "=" in part:
                    k, v = part.split("=", 1)
                    params[k.strip()] = v.strip()
        
        marker = {"type": action, "raw": _surowy, "params": params}
        
        if action == "write":
            marker["cel"] = _kanon_cel(params.get("cel", ""))
            marker["tresc"] = params.get("tresc", "")
            # 🟥 Model bywa niedokładny — wpisuje tam tekst, pusty ciąg albo numer z opisem.
            #    Bez zabezpieczenia zamiana na liczbę wywalała CAŁĄ aplikację w trakcie
            #    przerabiania sprawy. Niepoprawna wartość = brak podpięcia, nie awaria.
            marker["do_odp_id"] = None
            if "do_odp_id" in params:
                _cyfry = re.sub(r"\D", "", str(params["do_odp_id"] or ""))
                if _cyfry:
                    try:
                        marker["do_odp_id"] = int(_cyfry)
                    except Exception:
                        marker["do_odp_id"] = None
            marker["user_do"] = params.get("user_do", None)
            marker["tytul"] = params.get("tytul", None)
        elif action == "read":
            marker["forum_id"] = None
            _c_forum_id = re.sub(r"\D", "", str(params.get("forum_id") or ""))
            if _c_forum_id:
                try:
                    marker["forum_id"] = int(_c_forum_id)
                except Exception:
                    marker["forum_id"] = None if "forum_id" in params else None
            marker["cel"] = params.get("cel", "")
        
        markers.append(marker)
    
    return markers


# ==========================================
# DIAMENTY v1.5.7d "pomijamyPZ6" — decyzja na podstawie TREŚCI posta
# ==========================================

# Stop-lista: posty zawierające te słowa NIE są diamentami (bumpy/ponaglenia/eskalacje).
# UWAGA: celowo BEZ "etykiet" — etykieta UPS punkt JEST diamentem (decyzja EA).
DIAMOND_STOP_WORDS = re.compile(r'(bump|ponaglenie|eskalacja|dopyt|podbicie)', re.IGNORECASE)

# Walidacja: prawdziwe zlecenie kuriera/etykiety zawsze zawiera "Zamówienie: NNN"
_RE_DIAMOND_ZAMOWIENIE = re.compile(r'Zam[óo]wienie\s*[:=]\s*(\d+)', re.IGNORECASE)

# Ekstrakcja z treści posta — tolerancja [:=] (tag C# w ai_text używa "=", treść posta ":")
_RE_DIAMOND_TOWAR = re.compile(r'TOWAR_TYP\s*[:=]\s*(KOLEKTOR|SKRZYNIA)', re.IGNORECASE)
# v1.5.7e: łapie też samo "Schenker" (normalizacja do DBSCHENKER w log_diamond)
_RE_DIAMOND_KURIER = re.compile(r'Kurier\s*[:=]\s*(UPS|FEDEX|(?:DB[\s_]?)?SCHENKER)', re.IGNORECASE)
_RE_DIAMOND_ETYKIETA = re.compile(r'(UPS_ETYKIETA_PUNKT|KURIER_OPCJA\s*[:=]\s*ETYKIETA_PUNKT)', re.IGNORECASE)
_RE_DIAMOND_KURIER_SLOWO = re.compile(r'(Kurier\s*[:=]|KURIER_PRZEWOZNIK)', re.IGNORECASE)

# v1.5.7e: typy NIE-diamentów ("anulowane") — frazy werdykt EA 1:1 (11.06.2026).
# Te wpisy ZAPISUJĄ się do logu pod kluczem {numer}__{typ} (dedup per data+numer+typ),
# ale NIE liczą się jako diamenty. Zamówione pokazują zamówione, anulowane osobno —
# bez odejmowania jednych od drugich (werdykt EA).
# zmiana: KOREKTA / zmiana terminu / nowy termin / przełożyć / zmienił datę /
#         aktualizacja zlecenia / notatk (werdykt EA: notatki idą do korekty) /
#         NOWA ETYKIETA do tego samego odbioru (30.09.2026: to ten sam kurier, nie diament)
_RE_TYP_ZMIANA = re.compile(
    r'(KOREKTA|zmiana\s+terminu|nowy\s+termin|prze[łl]o[żz]|zmieni[łl]\s+dat|aktualizacja\s+zlecenia|notatk'
    r'|now[aąeyą]\w*\s+etykiet|etykiet\w*\s+ponown|ponown\w*\s+(?:wystawien\w*\s+)?etykiet|reissue)',
    re.IGNORECASE)
# cofniete: WSTRZYMANIE / anulowanie / anulować / cofnięcie / rezygnacja
_RE_TYP_COFNIETE = re.compile(
    r'(WSTRZYMA|anulowa|cofni[ęe]|rezygnacj)',
    re.IGNORECASE)
# ponowienie: ponawiam / ponowienie / przypominam / brak odpowiedzi
_RE_TYP_PONOWIENIE = re.compile(
    r'(ponawiam|ponowieni|przypominam|brak\s+odpowiedzi)',
    re.IGNORECASE)
NIE_DIAMENT_TYPY = ("zmiana", "cofniete", "ponowienie")


def _validate_diamond_from_tresc(tresc):
    """Czy treść posta na AUTOS_KURIERZY to faktyczne zlecenie (diament)?

    Warunki: treść zawiera 'Zamówienie: NNN' AND nie zawiera słów stop-listy
    (bump/ponaglenie/eskalacja/dopyt/podbicie). Decyzja zapada TUTAJ — na treści
    fizycznie wysłanego posta — a NIE na tagach PZ/bump z ai_text (te zawodziły:
    case 380457 PZ2 + ręczne zlecenie kuriera, case 378646 etykieta UPS punkt).
    """
    if not tresc:
        return False
    if not _RE_DIAMOND_ZAMOWIENIE.search(tresc):
        return False
    if DIAMOND_STOP_WORDS.search(tresc):
        return False
    return True


# 🟥 (25.11.2026) DIAMENT ZA KAŻDĄ SKRZYNIĘ.
#    - numery zamówień: z tytułu (<b>…</b>), „Zamówienie:”, „Zamówienia:”, „Numery zamówień:” (lista po , _ ; spacji)
#    - liczba skrzyń: „Liczba skrzyń: N” / LICZBA_SKRZYN=N — gdy większa niż liczba numerów, dodatkowe skrzynie
#      dostają własne diamenty (klucz {numer}__skrzynia{k})
#    - „zmiana / cofnięte / ponowienie” i stop-słowa sprawdzane TYLKO w tytule wpisu (nie w polu Uwagi)
_RE_DIAMOND_TYTUL = re.compile(r'<b>(.*?)</b>', re.IGNORECASE | re.DOTALL)
_RE_DIAMOND_LISTA_NR = re.compile(
    r'(?:Zam[óo]wieni[ea]|Numery\s+zam[óo]wie[ńn]|ZAMOWIENIA_ZBIORCZE)\s*[:=]\s*([0-9][0-9 ,;_/+]*)', re.IGNORECASE)
_RE_DIAMOND_SKRZYNIE = re.compile(r'(?:Liczba\s+skrzy[ńn]|LICZBA_SKRZYN)\s*[:=]\s*(\d{1,2})', re.IGNORECASE)
_RE_NR6 = re.compile(r'(?<!\d)(\d{6})(?!\d)')


def _diament_tytul(tresc):
    """Tytuł wpisu: pierwszy <b>…</b>; bez niego — pierwsza linia."""
    if not tresc:
        return ""
    _m = _RE_DIAMOND_TYTUL.search(tresc)
    if _m:
        return _m.group(1)
    return re.split(r'<br\s*/?>|\n', tresc, maxsplit=1)[0]


def _diament_numery(tresc):
    """Wszystkie numery zamówień wpisu (kolejność wystąpienia, bez powtórzeń)."""
    out = []
    if not tresc:
        return out
    for _nr in _RE_NR6.findall(_diament_tytul(tresc)):
        if _nr not in out:
            out.append(_nr)
    for _m in _RE_DIAMOND_LISTA_NR.finditer(tresc):
        for _nr in _RE_NR6.findall(_m.group(1)):
            if _nr not in out:
                out.append(_nr)
    return out


def _diament_skrzynie(tresc):
    _m = _RE_DIAMOND_SKRZYNIE.search(tresc or "")
    try:
        return int(_m.group(1)) if _m else 0
    except Exception:
        return 0


def _classify_typ_zlecenia(tresc):
    """Klasyfikacja typu zlecenia z treści posta.

    v1.5.7e — kolejność sprawdzania (werdykt EA): zmiana → cofniete → ponowienie
    → etykieta_ups_punkt → kurier → inne. Kolejność rozstrzyga konflikty fraz:
    korekta terminu zawiera też "Anulować" (wygrywa zmiana), treść etykiety
    zawiera też słowo KURIER (etykieta przed kurierem).
    Typy zmiana/cofniete/ponowienie to NIE-diamenty (anulowane).
    """
    if not tresc:
        return "inne"
    if _RE_TYP_ZMIANA.search(tresc):
        return "zmiana"
    if _RE_TYP_COFNIETE.search(tresc):
        return "cofniete"
    if _RE_TYP_PONOWIENIE.search(tresc):
        return "ponowienie"
    if _RE_DIAMOND_ETYKIETA.search(tresc):
        return "etykieta_ups_punkt"
    if _RE_DIAMOND_KURIER_SLOWO.search(tresc):
        return "kurier"
    return "inne"


def log_diamond(db, diamond_prefix, numer_zamowienia, operator, source_type,
                forum_post_id=None, kurier=None, kategoria_towaru=None,
                cel=None, grupa=None, pz=None, bump=None,
                tresc=None, typ_zlecenia=None, is_new_subthread=True, klucz_sufiks=""):
    """Append-only zapis diamentu (zlecenie kuriera = PZ6) do {prefix}ew_diamond_log.
    
    Struktura: {prefix}ew_diamond_log/{YYYY-MM-DD}/numbers/{numer_zamowienia}
    (diamenty) lub .../numbers/{numer}__{typ} (v1.5.7e, nie-diamenty:
    zmiana/cofniete/ponowienie — zapisywane, ale nie liczone jako diamenty).
    Dedup: pierwszy zapis dla danego klucza wygrywa — diamenty per (data, numer),
    nie-diamenty per (data, numer, typ).
    
    Źródła wywołania:
    - app_vertex_ew.py (operator) → source_type="operator"
    - wiezowiecapp.py autopilot (AutoSzturchacz) → source_type="autoszturchacz"
    
    Wstecznie bezpieczne: gdy db=None albo numer_zamowienia=None → no-op.
    Błędy zapisu połykane (nie wywróci sesji forum).

    v1.5.7d "pomijamyPZ6": decyzja "czy to diament" zapada TUTAJ na podstawie
    treści posta (parametr tresc), NIE na tagach PZ/bump z ai_text.
    Ekstrakcja kategoria_towaru/kurier/typ_zlecenia z treści ma pierwszeństwo
    nad wartościami przekazanymi z apek.
    """
    if db is None:
        return
    # v1.5.7e: klasyfikacja typu z treści ZANIM walidacja diamentu —
    # typy zmiana/cofniete/ponowienie (NIE-diamenty, "anulowane") ZAPISUJĄ się
    # do logu pod kluczem {numer}__{typ}, ale NIE liczą się jako diamenty.
    # 🟥 (25.11.2026) typ zmiana/cofnięte/ponowienie i stop-słowa — TYLKO z TYTUŁU wpisu
    #    (słowo w polu „Uwagi” nie zabija zlecenia); numer zamówienia musi być we wpisie
    _tytul = _diament_tytul(tresc) if tresc else ""
    _typ_z_tresci = _classify_typ_zlecenia(_tytul) if _tytul else None
    _czy_diament = True
    if tresc is not None:
        if DIAMOND_STOP_WORDS.search(_tytul):
            _flog(f"DIAMOND SKIP (stop-słowo w tytule): nrzam={numer_zamowienia}")
            return
        if not _diament_numery(tresc):
            _flog(f"DIAMOND SKIP (brak numeru zamówienia we wpisie): nrzam={numer_zamowienia}")
            return
    if _typ_z_tresci in NIE_DIAMENT_TYPY:
        typ_zlecenia = _typ_z_tresci
        _czy_diament = False
    # v1.5.7d: ekstrakcja z treści posta (regexy tolerują [:=]) — pierwszeństwo nad meta z apek
    if tresc:
        _m_towar = _RE_DIAMOND_TOWAR.search(tresc)
        if _m_towar:
            kategoria_towaru = "Kolektor" if _m_towar.group(1).upper() == "KOLEKTOR" else "Skrzynia biegów"
        _m_kurier = _RE_DIAMOND_KURIER.search(tresc)
        if _m_kurier:
            kurier = _m_kurier.group(1).upper().replace(" ", "").replace("_", "")
            # v1.5.7e: samo "Schenker" normalizowane do DBSCHENKER
            if kurier == "SCHENKER":
                kurier = "DBSCHENKER"
        if not numer_zamowienia:
            _m_nr = _RE_DIAMOND_ZAMOWIENIE.search(tresc)
            if _m_nr:
                numer_zamowienia = _m_nr.group(1)
        if not typ_zlecenia:
            typ_zlecenia = ("etykieta_ups_punkt" if _RE_DIAMOND_ETYKIETA.search(tresc)
                            else "kurier" if _RE_DIAMOND_KURIER_SLOWO.search(tresc) else "inne")
    # REGUŁA „TYLKO NOWY PODWĄTEK = DIAMENT” — WYŁĄCZONA (30.09.2026).
    # Kolejne wpisy sprawy idą teraz jako odpowiedź pod OSTATNI wpis w wątku, więc drugie
    # zlecenie kuriera (innego dnia, np. po nieudanym odbiorze) też jest odpowiedzią —
    # a MA się liczyć jako diament. O tym, czy wpis jest diamentem, decyduje TREŚĆ:
    # korekta / zmiana terminu / nowa etykieta → „zmiana”, wstrzymanie → „cofnięte”,
    # ponowienie → „podbicie”. Drugi wpis tego samego zamówienia tego SAMEGO dnia
    # nie liczy się (dedup po dniu i numerze — niżej). Parametr is_new_subthread zostaje
    # dla zgodności wywołań, ale nie wpływa na wynik.
    # v1.5.7e: zasada biznesowa EA "jeżeli kolektor to UPS kurier, zawsze" —
    # kolektor bez wyekstrahowanego kuriera → fallback kurier=UPS;
    # kolektor + FedEx/Schenker → zapis literalny + flaga anomalii (oznaczana w Diamentozie)
    _anomalia_kolektor = False
    if kategoria_towaru == "Kolektor":
        if not kurier:
            kurier = "UPS"
        elif kurier != "UPS":
            _anomalia_kolektor = True
    if not numer_zamowienia:
        return
    try:
        from datetime import datetime
        import pytz
        from firebase_admin import firestore as _fs
        
        tz_pl = pytz.timezone('Europe/Warsaw')
        now = datetime.now(tz_pl)
        date_str = now.strftime("%Y-%m-%d")
        
        prefix = diamond_prefix or ""
        coll_name = f"{prefix}ew_diamond_log"
        # v1.5.7e: diamenty pod kluczem {numer} (wstecznie zgodne z zakładką Diamentoza);
        # NIE-diamenty (zmiana/cofniete/ponowienie) pod {numer}__{typ} — dedup per
        # (data, numer, typ): cofnięcie tego samego dnia nie blokuje (i nie jest
        # blokowane przez) prawdziwego diamentu.
        _doc_id = (str(numer_zamowienia) + (klucz_sufiks or "")) if _czy_diament \
            else f"{numer_zamowienia}__{typ_zlecenia}"
        doc_ref = db.collection(coll_name).document(date_str).collection("numbers").document(_doc_id)
        
        # DEDUP: jeśli już istnieje wpis dla tego klucza — nie nadpisuj
        try:
            existing = doc_ref.get()
            if existing.exists:
                _flog(f"DIAMOND DEDUP: {date_str}/{_doc_id} już istnieje, pomijam")
                return
        except Exception:
            pass
        
        entry = {
            "numer_zamowienia": str(numer_zamowienia),
            "operator": operator or "?",
            "source_type": source_type or "operator",
            "logged_at": _fs.SERVER_TIMESTAMP,
            "date_str": date_str,
            "czy_diament": _czy_diament,
        }
        if klucz_sufiks:
            entry["dodatkowa_skrzynia"] = True
        if _anomalia_kolektor:
            entry["anomalia_kolektor_kurier"] = True
        if forum_post_id:
            entry["forum_post_id"] = forum_post_id
        if kurier:
            entry["kurier"] = kurier
        if kategoria_towaru:
            entry["kategoria_towaru"] = kategoria_towaru
        if cel:
            entry["cel"] = cel
        if grupa:
            entry["grupa"] = grupa
        if pz:
            entry["pz"] = pz
        if bump is not None:
            entry["bump"] = bump
        if typ_zlecenia:
            entry["typ_zlecenia"] = typ_zlecenia
        
        doc_ref.set(entry, merge=False)
        _flog(f"DIAMOND LOGGED: {date_str}/{_doc_id} | diament={_czy_diament} | op={operator} | src={source_type} | cel={cel} | typ={typ_zlecenia} | kat={kategoria_towaru} | kurier={kurier}")
    except Exception as e:
        # Połykamy błędy — log diamentu NIE może wywrócić wysyłki na forum
        _flog(f"DIAMOND LOG ERROR (połknięty): {e}")


def execute_forum_actions(ai_response, forum_memory=None, user_od=None, ai_user=None,
                          db=None, source_type="operator", diamond_prefix="",
                          is_diamond_candidate=False, diamond_meta=None, grupa_sprawy=None, blokady=None):
    """Wykonuje akcje forum (WRITE/READ) z markerów AI.

    grupa_sprawy (opcjonalny): DE/FR/UK/PL — grupa SPRAWY (kraj klienta), używana do
    zastępstw krajowych sprzedawców. None = nie podano → brana z diamond_meta["grupa"]
    (tak działa autopilot Wieżowca). "" = kraj nieznany → działa tylko zastępstwo „cała osoba”.

    Nowe parametry (opcjonalne, wstecznie bezpieczne):
    - db: firestore client — jeśli podane + cel to AUTOS_KURIERZY + success=True
          → log_diamond analizuje TREŚĆ posta i decyduje czy zapisać diament (v1.5.7d)
    - source_type: "operator" | "autoszturchacz" — etykietka źródła w logu diamentów
    - diamond_prefix: prefix kolekcji ("test_" lub "")
    - is_diamond_candidate: DEPRECATED od v1.5.7d — przyjmowany dla wstecznej zgodności
          wywołań z apek (szturchacz blok E2 / wieżowiec blok E3), ale IGNOROWANY;
          decyzja "czy diament" zapada w log_diamond na podstawie treści posta
    - diamond_meta: dict z polami fallback (numer_zamowienia, operator, grupa, pz, bump);
          kategoria_towaru / kurier / typ_zlecenia moduł sam parsuje z treści posta
    """
    # 🟥 marker w złym formacie (JSON) → właściwy format; nieczytelne resztki → komunikat
    ai_response = normalizuj_markery(ai_response)
    ai_response, _zly_format = _usun_nieczytelne_markery(ai_response)
    if _zly_format:
        _flog("MARKER: nieczytelny zapis JSON — nie dało się odczytać, pokazuję komunikat")
    markers = parse_forum_markers(ai_response)
    
    if not markers:
        return {
            "response": ai_response,
            "forum_reads": [],
            "forum_writes": [],
            "had_actions": False
        }
    
    if forum_memory is None:
        forum_memory = {}
    
    modified_response = ai_response
    forum_reads = []
    forum_writes = []
    
    for marker in markers:
        if marker["type"] == "write":
            cel = marker.get("cel", "")
            tresc = marker.get("tresc", "")
            do_odp_id = marker.get("do_odp_id")
            user_do = marker.get("user_do")
            tytul = marker.get("tytul")

            # 🟥 MARKER NIEKOMPLETNY — SPRAWDZANE OD RAZU, przed jakąkolwiek obróbką.
            #    Model bywa niedokładny: wypisuje marker bez celu albo bez treści (czasem
            #    stwierdzając w SELF-CHECK, że wpisu nie ma). Wysyłka nie ma wtedy sensu,
            #    a operator dostawał prośbę o wklejenie PUSTEJ treści.
            if not str(cel or "").strip() or not str(tresc or "").strip():
                _braki = []
                if not str(cel or "").strip():
                    _braki.append("cel (wątek)")
                if not str(tresc or "").strip():
                    _braki.append("treść wpisu")
                _flog(f"MARKER NIEKOMPLETNY: brakuje {', '.join(_braki)} — pomijam")
                forum_writes.append({
                    "success": False,
                    "error": f"Model nie podał: {', '.join(_braki)}. Wpis NIE powstał "
                             f"i nie ma czego wklejać — poproś Szturchacza o ponowne "
                             f"wygenerowanie odpowiedzi dla tej sprawy.",
                    "cel": cel or "", "tresc": "", "tresc_skrot": "",
                    "user_do": user_do or "", "marker_niekompletny": True,
                })
                continue

            # --- ZASTĘPSTWA SPRZEDAWCÓW (osoba + kraj sprawy, z łańcuchem) ---
            # Sprzedawca nieobecny (urlop/rotacja) albo sprawy danego kraju oddane komuś
            # innemu → wpis leci do właściwej osoby wg ustawień z Wieżowca.
            # Stopka ze ŚCIEŻKĄ przekierowania zostaje w treści, żeby odbiorca wiedział,
            # czemu dostał tę sprawę, i żeby był ślad w wątku.
            if db is not None and user_do:
                _zast_mapa, _zast_kraj = _odczytaj_zastepstwa(db, diamond_prefix)
                # Kraj = grupa SPRAWY. Gdy aplikacja jej nie podała (None) — bierzemy grupę
                # z metadanych (autopilot Wieżowca podaje tam grupę sprawy). "" = nieznana.
                _grupa_zast = grupa_sprawy if grupa_sprawy is not None \
                    else (diamond_meta or {}).get("grupa")
                _zast_org = user_do
                user_do, _zast_sciezka = rozwiaz_odbiorce_sprzedawcy(
                    user_do, _grupa_zast, _zast_mapa, _zast_kraj)
                if user_do != _zast_org:
                    _opis = opis_sciezki_zastepstw(_zast_sciezka)
                    if tresc and "Przekierowane:" not in tresc and "Zastępstwo za:" not in tresc:
                        tresc = f"{tresc}<br><i>Przekierowane: {_opis}</i>"
                    _flog(f"ZASTEPSTWO: {_opis} (cel={cel}, grupa={_grupa_zast})")

            # 🔔 (01.12.2026) BLOKADY: wyłączone ponaglenia (noc / dzień) + 2h odstępu dla telefonistów
            _nr_blk = str((diamond_meta or {}).get("numer_zamowienia") or "").strip() or \
                ((re.search(r'Zam[óo]wienie\s*[:=]\s*(\d{6})', _html_na_tekst(tresc) or "") or [None, ""])[1])
            _komunikat_blk = stali_blokada(diamond_meta, cel, user_do) or \
                _blokada_wpisu(db, diamond_prefix or "", blokady, cel, user_do, tresc, tytul, _nr_blk)
            if _komunikat_blk:
                _flog(f"BLOKADA WPISU: {re.sub(r'[*]', '', _komunikat_blk)[:120]} (cel={cel}, do={user_do})")
                forum_writes.append({"success": False, "zablokowany": True, "error": _komunikat_blk,
                                     "cel": cel, "user_do": user_do or "", "tresc": tresc or "",
                                     "tresc_skrot": (tresc or "")[:100]})
                modified_response = modified_response.replace(marker["raw"], _komunikat_blk)
                continue

            # 📞 (10.12.2026) STAŁY WPIS KLIENTA STAŁEGO — pamięć po kliencie (parametr staly=KLUCZ)
            _staly = re.sub(r'[^A-Za-z0-9_]', '', str((marker.get("params") or {}).get("staly") or ""))
            _staly = _staly if _staly.startswith("STALY_") else ""
            # 🟥 (17.12.2026) sprawa klienta stałego (🔒, klucz od programu) + wpis do Telefonistów bez |staly=
            #    → i tak traktujemy jako wpis klienta stałego (bez woreczka, bez podpinania pod zamówienie)
            if not _staly:
                _kl_meta = str((diamond_meta or {}).get("klucz_staly") or "")
                if _kl_meta.startswith("STALY_") and (str(user_do or "").lower().startswith("telefoni")
                                                      or "telefoni" in str(cel or "").lower()):
                    _staly = re.sub(r'[^A-Za-z0-9_]', '', _kl_meta)
            _staly_mem_id = None
            if _staly and db is not None:
                try:
                    _sm = load_forum_memory(db, (lambda n, _p=(diamond_prefix or ""): _p + n), _staly)
                    _staly_mem_id = ((_mem_dla_watku(_sm, cel)[1]) or {}).get("id")
                except Exception:
                    _staly_mem_id = None
                if _staly_mem_id:
                    do_odp_id = _staly_mem_id
                    _flog(f"KLIENT STALY: {_staly} -> pod stały wpis {_staly_mem_id}")
                if not tytul:
                    tytul = (_diament_tytul(tresc) or "")[:120] or None
                # 🟥 (17.12.2026) w tytule wpisu stałego NIE ma numerów zamówień — tylko nazwa klienta i opis
                if tytul:
                    tytul = re.sub(r'\s{2,}', ' ', re.sub(r'(?<![0-9A-Za-z])\d{6}(?![0-9A-Za-z])', '', tytul)).strip(" ,;-–") or None

            # Czy TEN WĄTEK ma już wpis pierwotny w pamięci forum dla tego zamówienia (po numerze wątku).
            _mem_nazwa, _mem_wpis = _mem_dla_watku(forum_memory, cel)
            if _staly:
                _mem_nazwa, _mem_wpis = None, ({"id": _staly_mem_id} if _staly_mem_id else None)
            _cel_existed_before = bool(_mem_wpis)

            # 🟥 PODPINANIE POD OSTATNI WPIS — W TYM SAMYM WĄTKU.
            #    Zasada: jeśli zamówienie ma już wpis w TYM wątku, nowy wpis idzie jako
            #    odpowiedź pod OSTATNI wpis tego zamówienia w tym wątku. Nowy podwątek tylko
            #    wtedy, gdy w tym wątku nie ma jeszcze nic dla tego zamówienia.
            #    Wątki porównujemy po NUMERZE wątku na forum (UK i PL = jeden wątek).
            #    Wcześniej zabezpieczenie brało najnowszy wpis sprawy z DOWOLNEGO wątku —
            #    np. zlecenie kuriera lądowało jako odpowiedź pod delegacją telefonu.
            _nrzam_w = "" if _staly else str((diamond_meta or {}).get("numer_zamowienia") or "").strip()
            if _nrzam_w:
                try:
                    _wid_cel = _id_watku(cel)
                    # 🟥 1) PAMIĘĆ: wpis pierwotny tego wątku → zawsze pod jego podwątek
                    _ost = None
                    if _mem_wpis:
                        _ost = _korzen_podwatku(_nrzam_w, _mem_wpis.get("id"))
                        _flog(f"PODPIECIE: wpis pierwotny z pamięci ({_mem_nazwa}={_mem_wpis.get('id')}) -> podwątek {_ost}")
                    # 2) wpisy wczytane z forum przy otwarciu sprawy → najstarszy podwątek w tym wątku
                    if not _ost:
                        _ost = _ostatni_wpis_w_watku(_nrzam_w, cel)
                    # 3) brak w pamięci i we wczytanych → szukamy w wątku (także wpisów ręcznych)
                    if not _ost and not do_odp_id:
                        _ost = _szukaj_pierwotnego_w_watku(_nrzam_w, cel)
                        if _ost:
                            _flog(f"PODPIECIE: znaleziono wpis pierwotny w wątku (szukanie) -> {_ost}")
                            try:
                                if db is not None:
                                    save_forum_memory(db, (lambda n, _p=(diamond_prefix or ""): _p + n),
                                                      _nrzam_w, cel, _ost, f"szukanie: {cel}")
                            except Exception:
                                pass
                            if isinstance(forum_memory, dict):
                                forum_memory[cel] = {"id": _ost, "new_subthread": True}
                                _cel_existed_before = True
                    if _ost:
                        # znamy ostatni wpis tej sprawy w tym wątku → ZAWSZE pod niego
                        # (także gdy AI podało inny numer, np. wpisu pierwotnego)
                        if do_odp_id and str(do_odp_id) != str(_ost):
                            _flog(f"PODPIECIE: AI podało {do_odp_id}, podpinam pod ostatni wpis {_ost}")
                        do_odp_id = _ost
                        _flog(f"PODPIECIE: nrzam={_nrzam_w} cel={cel} -> pod ostatni wpis {do_odp_id}")
                    elif do_odp_id:
                        # AI podało numer wpisu z INNEGO wątku → nie ufamy mu
                        _wid_ai = _watek_wpisu(_nrzam_w, do_odp_id)
                        if _wid_ai and _wid_cel and _wid_ai != _wid_cel:
                            _flog(f"PODPIECIE: do_odp_id={do_odp_id} z innego wątku ({_wid_ai}≠{_wid_cel}) — pomijam")
                            do_odp_id = None
                        else:
                            _k_ai = _korzen_podwatku(_nrzam_w, do_odp_id)
                            if str(_k_ai) != str(do_odp_id):
                                _flog(f"PODPIECIE: do_odp_id={do_odp_id} to odpowiedź — wysyłam do początku podwątku {_k_ai}")
                                do_odp_id = _k_ai
                except Exception as _e_w:
                    _flog(f"PODPIECIE BLAD: {_e_w}")

            _is_new_subthread = (not _cel_existed_before) and (not do_odp_id)

            result = forum_write_to_thread(
                cel=cel,
                tresc=tresc,
                user_do=user_do,
                do_odp_id=do_odp_id,
                forum_memory=forum_memory,
                user_od=user_od,
                ai_user=ai_user,
                tytul=tytul,
            )
            # 🟥 PONOWNA PRÓBA: forum odrzuciło odpowiedź (wyraźna odmowa, nie timeout) →
            #    próbujemy jeszcze raz do początku podwątku zapamiętanego dla tej sprawy i celu.
            if (not result.get("success")) and do_odp_id and result.get("odmowa"):
                _mem_id = (_mem_dla_watku(forum_memory, cel)[1] or {}).get("id")
                if _mem_id and str(_mem_id) != str(do_odp_id):
                    _flog(f"PODPIECIE: odmowa dla {do_odp_id} — ponawiam do podwątku z pamięci {_mem_id}")
                    _r2 = forum_write_to_thread(
                        cel=cel, tresc=tresc, user_do=user_do, do_odp_id=_mem_id,
                        forum_memory=forum_memory, user_od=user_od, ai_user=ai_user, tytul=tytul,
                    )
                    if _r2.get("success"):
                        result = _r2
                        do_odp_id = _mem_id
                    else:
                        _flog(f"PODPIECIE: ponowienie też nieudane ({str(_r2.get('error'))[:80]})")
                        result = _r2 if _r2.get("error") else result
            # 🟥 PODPIĘCIE MOŻE SIĘ NIE UDAĆ Z POWODU UPRAWNIEŃ. Wątki półprywatne bywają
            #    niewidoczne dla konta, z którego piszemy — forum odmawia odpowiedzi na wpis,
            #    którego nie wolno zobaczyć. Wtedy zakładamy NOWY podwątek, zamiast nie wysłać nic.
            if (not result.get("success")) and do_odp_id:
                _err_txt = str(result.get("error") or result.get("message") or "")
                if ("uprawnie" in _err_txt.lower() or "406" in _err_txt
                        or "not acceptable" in _err_txt.lower()):
                    _flog(f"PODPIECIE ODMOWA ({_err_txt[:80]}) -> zakładam nowy podwątek")
                    result = forum_write_to_thread(
                        cel=cel,
                        tresc=tresc,
                        user_do=user_do,
                        do_odp_id=None,
                        forum_memory=forum_memory,
                        user_od=user_od,
                        ai_user=ai_user,
                        tytul=tytul,
                    )
                    _is_new_subthread = True
                    do_odp_id = None
            result["cel"] = cel
            if _staly:
                # wpis stały: pamięć po kliencie, NIE po zamówieniu (aplikacje nie zapisują go do pamięci zamówienia)
                result["staly"] = _staly
                if result.get("success") and not _staly_mem_id and db is not None:
                    try:
                        save_forum_memory(db, (lambda n, _p=(diamond_prefix or ""): _p + n), _staly, cel,
                                          (result.get("FORUM_ID") or result.get("new_post_id")), "klient staly")
                    except Exception:
                        pass
            result["tresc_skrot"] = tresc[:100] if tresc else ""
            # 🟥 ODBIORCA i PEŁNA TREŚĆ w wyniku — bez nich wywołujący nie wie, czy wpis
            #    szedł do Telefonistów, i nie zapisze go do rejestru telefonów.
            result["user_do"] = user_do or ""
            result["tresc"] = tresc or ""
            if result.get("success") and db is not None and _nr_blk and not _staly \
                    and str(klucz_odbiorcy(cel, user_do) or "").startswith("tel_") \
                    and (czy_ponaglenie(tresc, tytul) or _RE_TEL_ZLECENIE.search(_diament_tytul(tresc) or "")):
                _tel_zapisz(db, diamond_prefix or "", _nr_blk)
            forum_writes.append(result)
            
            if result.get("success") and not _staly:
                if cel not in forum_memory:
                    forum_memory[cel] = {"id": result.get("FORUM_ID"), "new_subthread": USE_NEW_SUBTHREADS}
                # Nowy wpis dopisujemy do zapamiętanych — kolejny wpis w tym samym wątku
                # (w tej samej odpowiedzi albo w dalszej rozmowie) podepnie się POD NIEGO.
                # Autor i treść celowo puste: to znacznik miejsca w wątku, nie odpowiedź
                # telefonistki — funkcje rejestru telefonów go pominą.
                try:
                    _nowy_id = result.get("FORUM_ID") or result.get("new_post_id")
                    if _nrzam_w and _nowy_id and _id_watku(cel):
                        _teraz = (datetime.now(_TZ_PL) if _TZ_PL is not None
                                  else datetime.now()).strftime("%Y-%m-%d %H:%M")
                        _zapamietaj_posty(_nrzam_w, [{
                            "Id": _nowy_id, "Do_Odpid": do_odp_id or 0, "Hierarchy": "",
                            "Autor": "", "Osoba": "", "Czas": _teraz, "Tekst": "",
                            "Cel": cel, "WatekId": _id_watku(cel), "Wlasny": True,
                        }], dolacz=True)
                except Exception:
                    pass
                
                # === DIAMENT v1.5.7d "pomijamyPZ6": KAŻDY udany post na AUTOS_KURIERZY analizowany ===
                # Warunek odpalenia: cel == AUTOS_KURIERZY (lub testowy KURIER_test) AND success AND db.
                # is_diamond_candidate z apek jest celowo IGNOROWANY — decyzja na tagach PZ/bump
                # z ai_text zawodziła (case 380457: PZ2 + ręczne zlecenie kuriera; case 378646:
                # etykieta UPS punkt — posty na forum były, diamentów w logu brak).
                # Decyzja "czy diament" zapada WEWNĄTRZ log_diamond na podstawie treści posta:
                # musi zawierać "Zamówienie: NNN", nie może zawierać stop-listy
                # (bump/ponaglenie/eskalacja/dopyt/podbicie).
                # SZTURZE_WSPARCIE / EA na wątku kurierskim = zgłoszenie problemu albo eskalacja,
                # NIGDY zamówienie kuriera. Bez tego warunku nieudane zlecenie (§11.4.3) dałoby
                # diament: treść ma "Zamówienie: NNN" i nie zawiera słów ze stop-listy.
                # Dosyłka opakowania do klienta (TEAM_ATOMOWKI) to NIE zamówienie kuriera po
                # starą część — nie liczy się jako diament (10.2026).
                _dosylka_opak = bool(re.search(r'Dosy[łl]k\w*\s+opakowa', tresc or "", re.IGNORECASE))
                if (cel in ("AUTOS_KURIERZY", "KURIER_test")
                        and db is not None
                        and not _dosylka_opak
                        and user_do not in ("SZTURZE_WSPARCIE", "EA")):
                    _meta = diamond_meta or {}
                    # 🟥 (25.11.2026) diament za KAŻDĄ skrzynię: każdy numer zamówienia z wpisu
                    #    + dodatkowe skrzynie, gdy „Liczba skrzyń” > liczba numerów
                    _nry_d = _diament_numery(tresc) or (
                        [str(_meta.get("numer_zamowienia"))] if _meta.get("numer_zamowienia") else [])
                    _dod = max(0, _diament_skrzynie(tresc) - len(_nry_d))
                    _klucze_d = [(_n, "") for _n in _nry_d]
                    if _nry_d:
                        _klucze_d += [(_nry_d[0], f"__skrzynia{len(_nry_d) + _k + 1}") for _k in range(_dod)]
                    for _nr_d, _suf_d in _klucze_d:
                        log_diamond(
                            db=db,
                            diamond_prefix=diamond_prefix,
                            numer_zamowienia=_nr_d,
                            operator=_meta.get("operator"),
                            source_type=source_type,
                            forum_post_id=result.get("FORUM_ID"),
                            kurier=_meta.get("kurier"),
                            kategoria_towaru=_meta.get("kategoria_towaru"),
                            cel=cel,
                            grupa=_meta.get("grupa"),
                            pz=_meta.get("pz"),
                            bump=_meta.get("bump"),
                            tresc=tresc,
                            is_new_subthread=_is_new_subthread,
                            klucz_sufiks=_suf_d,
                        )
                
                replacement = (
                    f"✅ Wysłałem na forum ({cel}). "
                    f"Link: {result.get('link', '?')} "
                    f"FORUM_ID={result.get('FORUM_ID', '?')}"
                )
            else:
                # FALLBACK MANUALNY — wpis nie poszedł; operator dostaje CZYSTY tekst gotowy do wklejenia
                _err = re.sub(r'<[^>]+>', ' ', str(result.get('error', '?')))
                _err = re.sub(r'\s+', ' ', _err).strip()[:160]
                _user_do_final = user_do if user_do else "?"
                _full_tresc = _html_na_tekst(tresc) if tresc else "(brak treści)"
                _nr_fb = _nrzam_w or ((re.search(r'Zam[óo]wienie\s*[:=]\s*(\d+)', _full_tresc) or [None, ""])[1]) or "[NR_ZAM]"
                _gdzie = f"**Wątek:** {cel} · **Do:** {_user_do_final}"
                if do_odp_id:
                    _gdzie += f" · **Jako odpowiedź pod wpisem:** {do_odp_id}"
                else:
                    _gdzie += " · **Jako nowy wpis**"
                replacement = (
                    f"❌ **Wpis nie został wysłany automatycznie — wklej go ręcznie.**\n\n"
                    f"{_gdzie}\n\n"
                    f"```\n{_full_tresc}\n```\n\n"
                    f"Po wklejeniu wpisz: `SESJA WYNIK {_nr_fb} – FORUM_ID: XXXXX` (XXXXX = numer nowego wpisu na forum)\n\n"
                    f"_Powód: {_err}_"
                )
                result["fallback_needed"] = True
                result["fallback_cel"] = cel
                result["fallback_user_do"] = _user_do_final
            
            modified_response = modified_response.replace(marker["raw"], replacement)
        
        elif marker["type"] == "read":
            forum_id = marker.get("forum_id")
            cel = marker.get("cel", "")
            
            # Try to extract nrzam from context for filtering
            _ctx_nrzam = st.session_state.get("chat_nrzam") if hasattr(st, 'session_state') else None
            
            if forum_id:
                if USE_NEW_SUBTHREADS:
                    # Czytaj wpis + odpowiedzi z filtrem po nrzam (jeśli znany)
                    result = forum_read_subtree(branch_id=forum_id, from_post_id=forum_id, nrzam=_ctx_nrzam)
                    if not result.get("success"):
                        thread_info = (_get_thread_raw(cel) or {})
                        result = forum_read_subtree(leaf_id=forum_id, root_id=thread_info.get("post_id"), from_post_id=forum_id, nrzam=_ctx_nrzam)
                else:
                    thread_info = (_get_thread_raw(cel) or {})
                    result = forum_read_subtree(leaf_id=forum_id, root_id=thread_info.get("post_id"), from_post_id=forum_id, nrzam=_ctx_nrzam)
            elif cel and forum_memory and cel in forum_memory:
                mem_id = forum_memory[cel].get("id")
                if mem_id:
                    if USE_NEW_SUBTHREADS:
                        result = forum_read_subtree(branch_id=mem_id, from_post_id=mem_id, nrzam=_ctx_nrzam)
                        if not result.get("success"):
                            thread_info = (_get_thread_raw(cel) or {})
                            result = forum_read_subtree(leaf_id=mem_id, root_id=thread_info.get("post_id"), from_post_id=mem_id, nrzam=_ctx_nrzam)
                    else:
                        thread_info = _get_thread_raw(cel)
                        if thread_info and thread_info.get("korzen_id") and thread_info.get("korzen_id") != "DIRECT":
                            result = forum_read_subtree(branch_id=thread_info["korzen_id"], from_post_id=mem_id, nrzam=_ctx_nrzam)
                        else:
                            result = forum_read_subtree(branch_id=mem_id, from_post_id=mem_id, nrzam=_ctx_nrzam)
                            if not result.get("success"):
                                result = forum_read_subtree(leaf_id=mem_id, root_id=thread_info.get("post_id"), from_post_id=mem_id, nrzam=_ctx_nrzam)
                else:
                    result = {"success": False, "error": f"Brak ID w pamięci dla {cel}"}
            elif cel:
                result = {
                    "success": True,
                    "posts": [],
                    "thread_title": "",
                    "count": 0
                }
            else:
                result = {"success": False, "error": "Brak forum_id i cel"}
            
            if result.get("success"):
                if result["count"] == 0:
                    cel_name = cel or "forum"
                    forum_reads.append(f"[FORUM_CONTEXT: {cel_name}] Brak wcześniejszych wpisów chatoszturka dla tego zamówienia. Jeśli trzeba pisać na forum — użyj FORUM_WRITE.")
                    replacement = f"📖 Forum ({cel_name}): brak wcześniejszych wpisów dla tego zamówienia."
                else:
                    context_parts = [f"[FORUM_CONTEXT] ({result['count']} postów)"]
                    context_parts.extend(_formatuj_wpisy_kontekstu(
                        result["posts"], max_glowny=len(result["posts"]), max_poboczne=10, wciecie="", dl=500))
                    forum_reads.append("\n".join(context_parts))
                    replacement = f"📖 Pobrano {result['count']} postów z forum (kontekst wstrzyknięty)."
            else:
                forum_reads.append(f"[FORUM_CONTEXT] Błąd: {result.get('error', '?')}")
                replacement = f"❌ Błąd czytania z forum: {result.get('error', '?')}"
            
            modified_response = modified_response.replace(marker["raw"], replacement)
    
    return {
        "response": modified_response,
        "forum_reads": forum_reads,
        "forum_writes": forum_writes,
        "had_actions": True
    }

def _strip_html(text):
    return re.sub(r'<[^>]+>', ' ', text).strip()


def _html_na_tekst(text):
    """Treść wpisu → czysty tekst do ręcznego wklejenia: <br> = nowa linia, znaczniki usunięte,
    &amp; itp. zamienione na zwykłe znaki."""
    import html as _html
    _t = str(text or "")
    _t = re.sub(r'(?i)<br\s*/?>', '\n', _t)
    _t = re.sub(r'(?i)</(p|div|li|tr|h[1-6])\s*>', '\n', _t)
    _t = re.sub(r'(?i)<li[^>]*>', '- ', _t)
    _t = re.sub(r'<[^>]+>', '', _t)
    _t = _html.unescape(_t)
    _t = "\n".join(_l.rstrip() for _l in _t.split("\n"))
    _t = re.sub(r'\n{3,}', '\n\n', _t)
    return _t.strip()


# ==========================================
# MAPOWANIE WĄTKÓW FORUM (znane post_id)
# ==========================================

FORUM_TEST_MODE = False
USE_NEW_SUBTHREADS = True

_FORUM_THREADS_PROD = {
    "AUTOS_KURIERZY": {
        "post_id": 5687, "korzen_id": None,
        # Od v1.12: atomówki nie istnieją — kuriera zamawia operator, a wpis jest zapisem
        # KONTROLNYM kierowanym do własnej grupy operatora. Prompt zawsze podaje user_do jawnie
        # (Operatorzy_DE/FR/UK/PL); "SELF" to fallback → forum_write_to_thread podstawi user_od.
        "grupa": "SELF", "grupa_type": 2,
        "opis": "Wpis kontrolny po zleceniu kuriera przez operatora (§11.4.3)",
    },
    "SPEDYCJA_REKLAMACJE": {
        "post_id": 5693, "korzen_id": None,
        "grupa": "SPEDYCJA_REKLAMACJE", "grupa_type": 2,
        "opis": "Problemy po zleceniu kuriera (§10.4)",
    },
    "CZATOSZTUR_REKLAMACJE": {
        "post_id": 5688, "korzen_id": None,
        "grupa": "DZIAŁ_EKSPERCKI", "grupa_type": 2,
        "opis": "Reklamacja — wyłącznie pytanie 'czy można szturchać' (§5.3)",
    },
    "NIEPOZAMYKANE_AUSTAUSCHE": {
        "post_id": 5692, "korzen_id": None,
        "grupa": "NIEPOZAMYKANE AUSTAUSCHE", "grupa_type": 2,
        "opis": "Niezamknięte Austausche / zielonka (§10.5)",
    },
    "CZATOSZTUR_DE": {
        "post_id": 5690, "korzen_id": None,
        "grupa": "Operatorzy_DE", "grupa_type": 2,
        "opis": "Czatosztur DE — delegacje TEL, zapytania (§8.3)",
    },
    "CZATOSZTUR_FR": {
        "post_id": 5689, "korzen_id": None,
        "grupa": "Operatorzy_FR", "grupa_type": 2,
        "opis": "Czatosztur FR (§8.3)",
    },
    "CZATOSZTUR_UKPL": {
        "post_id": 5691, "korzen_id": None,
        "grupa": "Operatorzy_UK/PL", "grupa_type": 2,
        "opis": "Czatosztur UK/PL (alias z underscore)",
    },
    "CZATOSZTUR_UK/PL": {
        "post_id": 5691, "korzen_id": None,
        "grupa": "Operatorzy_UK/PL", "grupa_type": 2,
        "opis": "Czatosztur UK/PL (z ukośnikiem — literalna nazwa)",
    },
    # ALIASY BEZPIECZEŃSTWA: UK i PL mają WSPÓLNY wątek (5691). Gdyby AI skleiło nazwę
    # "CZATOSZTUR_" + kod kraju, wpis i tak trafi tutaj zamiast wywalić się na "Nieznany cel".
    "CZATOSZTUR_UK": {
        "post_id": 5691, "korzen_id": None,
        "grupa": "OPERATORZY_UK", "grupa_type": 2,
        "opis": "Alias → wspólny wątek UK/PL (5691)",
    },
    "CZATOSZTUR_PL": {
        "post_id": 5691, "korzen_id": None,
        "grupa": "OPERATORZY_PL", "grupa_type": 2,
        "opis": "Alias → wspólny wątek UK/PL (5691)",
    },
    "szturchacz_błędy": {
        "post_id": 5703, "korzen_id": None,
        "grupa": "SZTURZE_WSPARCIE", "grupa_type": 2,
        "opis": "Zgłoszenia błędów AI / integracji forum",
    },
}

_FORUM_THREADS_TEST = {
    "AUTOS_KURIERZY": {
        "post_id": 5670, "korzen_id": 1464547,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Zlecenie kuriera/etykiety/atomówki",
    },
    "SPEDYCJA_REKLAMACJE": {
        "post_id": 5670, "korzen_id": 1464548,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Problemy po zleceniu kuriera",
    },
    "CZATOSZTUR_REKLAMACJE": {
        "post_id": 5670, "korzen_id": 1464549,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Reklamacja",
    },
    "NIEPOZAMYKANE_AUSTAUSCHE": {
        "post_id": 5670, "korzen_id": 1464550,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Niezamknięte Austausche",
    },
    "CZATOSZTUR_DE": {
        "post_id": 5670, "korzen_id": 1464551,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Czatosztur DE",
    },
    "CZATOSZTUR_FR": {
        "post_id": 5670, "korzen_id": 1464552,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Czatosztur FR",
    },
    "CZATOSZTUR_UKPL": {
        "post_id": 5670, "korzen_id": 1464553,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Czatosztur UKPL",
    },
    "CZATOSZTUR_UK/PL": {
        "post_id": 5670, "korzen_id": 1464553,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: alias UK/PL",
    },
    "CZATOSZTUR_UK": {
        "post_id": 5670, "korzen_id": 1464553,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: alias UK",
    },
    "CZATOSZTUR_PL": {
        "post_id": 5670, "korzen_id": 1464553,
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: alias PL",
    },
    "KURIER_test": {
        "post_id": 5680, "korzen_id": "DIRECT",
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Zlecenia kurierskie (nowy wątek)",
    },
    "REKLA_test": {
        "post_id": 5679, "korzen_id": "DIRECT",
        "grupa": "Sylwia", "grupa_type": 1,
        "opis": "TEST: Reklamacje / czy można szturchać (nowy wątek)",
    },
}

FORUM_THREADS = _FORUM_THREADS_TEST if FORUM_TEST_MODE else _FORUM_THREADS_PROD


def discover_roots():
    cached = st.session_state.get("_forum_roots", {})
    if cached:
        for key, kid in cached.items():
            if key in FORUM_THREADS:
                FORUM_THREADS[key]["korzen_id"] = kid
        return cached
    
    roots = {}
    for key, info in FORUM_THREADS.items():
        result = forum_read(root_id=info["post_id"], max_pages=1)
        if result["success"] and result["posts"]:
            for p in result["posts"]:
                if p["Do_Odpid"] == 0:
                    roots[key] = p["Id"]
                    info["korzen_id"] = p["Id"]
                    break
            if key not in roots and result["posts"]:
                roots[key] = result["posts"][0]["Id"]
                info["korzen_id"] = result["posts"][0]["Id"]
    
    st.session_state["_forum_roots"] = roots
    return roots


def get_thread_info(cel):
    """Pobierz info o wątku po celu (case-insensitive)."""
    info = _get_thread_raw(cel)
    if not info:
        return None
    if info.get("korzen_id") is None and cel not in ["KURIER_test", "REKLA_test"]:
        discover_roots()
    return info


def _get_thread_raw(cel):
    """Case-insensitive lookup w FORUM_THREADS — bez discover_roots()."""
    info = FORUM_THREADS.get(cel)
    if info:
        return info
    if not cel:
        return None
    # Case-insensitive fallback — gdyby AI wysłała 'czatosztur_fr' małymi
    for _k, _v in FORUM_THREADS.items():
        if _k.lower() == cel.lower():
            _flog(f"THREAD LOOKUP: case-insensitive match: '{cel}' → '{_k}'")
            return _v
    return None


def forum_write_to_thread(cel, tresc, user_do=None, do_odp_id=None, forum_memory=None, user_od=None, ai_user=None, tytul=None):
    info = get_thread_info(cel)
    if not info:
        _flog(f"WRITE_TO_THREAD: cel={cel} → NIEZNANY CEL")
        return {"success": False, "error": f"Nieznany cel: {cel}"}
    
    # === TYTUŁ = NUMER ZAMÓWIENIA z treści (zawsze) ===
    # AI w treści zawsze pisze "Zamówienie: 374593" — to wyciągamy jako tytuł.
    # Reszta (zlecenie kuriera, delegacja telefonu itp.) jest w treści wpisu.
    _nrzam_match = re.search(r'Zamówienie[:\s]+(\d{5,7})', tresc)
    tytul = _nrzam_match.group(1) if _nrzam_match else None
    
    _flog(f"WRITE_TO_THREAD: cel={cel}, tytul='{tytul}', do_odp_id={do_odp_id}, USE_NEW={USE_NEW_SUBTHREADS}, user_od={user_od}, ai_user={ai_user}")
    
    if do_odp_id:
        target_do_odp = do_odp_id
        _flog(f"  DECYZJA: explicit do_odp_id={do_odp_id}")
    elif _mem_dla_watku(forum_memory, cel)[1]:
        target_do_odp = _mem_dla_watku(forum_memory, cel)[1].get("id")
        _flog(f"  DECYZJA: kontynuacja z forum_memory (wpis pierwotny), target={target_do_odp}")
    elif USE_NEW_SUBTHREADS:
        target_do_odp = None
        _flog(f"  DECYZJA: NOWY PODWĄTEK (USE_NEW=True, do_odp_id=None)")
    else:
        target_do_odp = info.get("korzen_id")
        if target_do_odp == "DIRECT":
            target_do_odp = 0
            _flog(f"  DECYZJA: tryb DIRECT → nowy post w wątku (do_odp_id=0)")
        elif target_do_odp is not None:
            _flog(f"  DECYZJA: workaround korzen_id={target_do_odp}")
        else:
            target_do_odp = 0
            _flog(f"  DECYZJA: brak korzenia → nowy post w wątku (do_odp_id=0)")
    
    target_user = _nfc(user_do) if user_do else info.get("grupa", "EA")
    # "SELF" = wpis do własnej grupy piszącego (AUTOS_KURIERZY od v1.12 — §11.4.3).
    # Prompt normalnie podaje user_do jawnie; to fallback, gdyby go zabrakło.
    if target_user == "SELF":
        target_user = user_od or FORUM_USER
    _kanon, _to_grupa = kanon_grupy(target_user)
    if _to_grupa and _kanon != target_user:
        _flog(f"  ODBIORCA: '{target_user}' → grupa '{_kanon}' (pisownia kanoniczna)")
    target_user = _kanon
    target_type = info.get("grupa_type", 1) if not user_do else (1 if _is_individual_user(target_user) else 2)
    if _to_grupa:
        target_type = 2
    if not user_do:
        target_type = 1 if _is_individual_user(target_user) else 2
    
    tresc_with_disclaimer = tresc + CHATOSZTUREK_DISCLAIMER
    
    result = forum_write(
        post_id=info["post_id"],
        do_odp_id=target_do_odp,
        user_do=target_user,
        tresc=tresc_with_disclaimer,
        user_do_type=target_type,
        user_od=user_od,
        ai_user=ai_user,
        tytul=tytul,
    )
    
    if result.get("success"):
        result["FORUM_ID"] = result["new_post_id"]
    
    return result


def forum_read_by_forum_id(forum_id):
    result = forum_read(leaf_id=forum_id, max_pages=1)
    if result["success"] and result["posts"]:
        first = result["posts"][0]
        branch = first.get("Id") if first.get("Do_Odpid") == 0 else None
        if not branch:
            return result
    return result


CHATOSZTUREK_DISCLAIMER = (
    '<br><br>---<br>'
    '<b>Jestem Chatoszturkiem AI, asystentem działu zwrotów.</b> '
    'Jeśli ta wiadomość wymaga korekty — odpisz tutaj.'
)


# ==========================================
# PAMIĘĆ FORUMOWA (przetrwa czyszczenie casów)
# ==========================================

def save_forum_memory(db, col_fn, numer_zamowienia, cel, forum_id, co=""):
    from datetime import datetime
    import pytz
    tz_pl = pytz.timezone('Europe/Warsaw')
    data_str = datetime.now(tz_pl).strftime("%Y-%m-%d %H:%M")
    
    _flog(f"SAVE_MEMORY: nrzam={numer_zamowienia}, cel={cel}, forum_id={forum_id}")
    
    entry = {
        "id": forum_id,
        "data": data_str,
        "co": co[:100] if co else "",
        "new_subthread": USE_NEW_SUBTHREADS,
    }
    
    doc_ref = db.collection(col_fn("forum_memory")).document(str(numer_zamowienia))
    try:
        existing = doc_ref.get()
        if existing.exists:
            existing_posts = existing.to_dict().get("forum_posts", {})
            if cel in existing_posts:
                _flog(f"  → JUŻ ISTNIEJE (nie nadpisuję, pierwotny id={existing_posts[cel].get('id')})")
                return
        doc_ref.update({f"forum_posts.{cel}": entry})
        _flog(f"  → ZAPISANO (update)")
    except Exception:
        doc_ref.set({"forum_posts": {cel: entry}})
        _flog(f"  → ZAPISANO (set — nowy dokument)")


def load_forum_memory(db, col_fn, numer_zamowienia):
    try:
        doc = db.collection(col_fn("forum_memory")).document(str(numer_zamowienia)).get()
        if doc.exists:
            result = doc.to_dict().get("forum_posts", {})
            return result
    except Exception as e:
        _flog(f"LOAD_MEMORY BŁĄD: {e}")
    return {}



def _formatuj_wpisy_kontekstu(posts, max_glowny=10, max_poboczne=6, wciecie="  ", dl=1200):
    """🟥 Wpisy z forum do kontekstu modelu — POGRUPOWANE po podwątkach.
    [GŁÓWNY] = podwątek wpisu pierwotnego tej sprawy (zawsze pierwszy, ostatnie max_glowny wpisów).
    [POBOCZNY] = wpis z numerem zamówienia, ale w INNYM podwątku — z pytaniem, które ten podwątek otworzyło.
    Wpisy bez oznaczenia (stary odczyt) → zwykła lista, jak dotąd."""
    def _linia(p, pelny=False):
        # 🟥 (11.2026) NAJPIERW usuwamy HTML, POTEM ewentualnie skracamy — wcześniej cięcie surowego tekstu
        #    (z <br>, <b>) do 400 znaków ucinało adresy i numery listów przewozowych z końca wpisów.
        #    Wpisy z [GŁÓWNY] podwątku idą W CAŁOŚCI; poboczne do `dl` znaków (z wyraźnym znacznikiem ucięcia).
        date_str = _czas_lokalny(p.get('DateAdd'))
        import html as _html_m
        _txt = re.sub(r'[ \t]+', ' ', _html_m.unescape(_strip_html(str(p.get('Text') or '')))).strip()
        if not pelny and dl and len(_txt) > dl:
            _txt = _txt[:dl] + " …[UCIĘTO — pełna treść na forum]"
        return (f"{wciecie}[{date_str}] {p.get('UserAddName', '')}"
                f"{('(' + str(p.get('UserOdInGroup')) + ')') if p.get('UserOdInGroup') else ''} → {p.get('UserToName', '')}: "
                f"{_txt}")

    if not posts:
        return []
    if not any(p.get("_grupa") for p in posts):
        return [_linia(p, pelny=True) for p in posts[-max_glowny:]]

    grupy, kolej = {}, []
    for p in posts:
        g = p.get("_grupa") or "PODWATEK:?"
        if g not in grupy:
            grupy[g] = []
            kolej.append(g)
        grupy[g].append(p)
    if "GLOWNY" in grupy:
        kolej = ["GLOWNY"] + [g for g in kolej if g != "GLOWNY"]

    out, poboczne_uzyte = [], 0
    for g in kolej:
        wpisy = grupy[g]
        p0 = wpisy[0]
        pyt = (p0.get("_pytanie") or "").strip()
        pyt_do = p0.get("_pytanie_do") or ""
        if g == "GLOWNY":
            etyk = "[GŁÓWNY] podwątek wpisu pierwotnego tej sprawy"
            wybrane = wpisy[-max_glowny:]
        else:
            _rodz, _, _kid = g.partition(":")
            etyk = (f"[POBOCZNY] inny podwątek #{_kid} — odpowiedzi tu dotyczą TYLKO pytania, które otworzyło ten podwątek"
                    if _rodz == "POBOCZNY" else f"[PODWĄTEK #{_kid}]")
            zostalo = max_poboczne - poboczne_uzyte
            if zostalo <= 0:
                out.append(f"{wciecie}{etyk}: pominięto {len(wpisy)} wpis(y) (limit)")
                continue
            wybrane = wpisy[-zostalo:]
            poboczne_uzyte += len(wybrane)
        if pyt:
            etyk += f" | pytanie otwierające{(' → ' + pyt_do) if pyt_do else ''}: „{pyt}”"
        out.append(f"{wciecie}── {etyk}")
        if len(wybrane) < len(wpisy):
            out.append(f"{wciecie}   (pominięto {len(wpisy) - len(wybrane)} starszych wpisów)")
        out.extend(_linia(p, pelny=(g == "GLOWNY")) for p in wybrane)
    return out

_RE_KLUCZ_STALY = re.compile(r'KLUCZ_STALY\s*=\s*(STALY_[A-Za-z0-9_]+)')


def klucz_stalego_z_tekstu(tekst):
    _m = _RE_KLUCZ_STALY.search(str(tekst or ""))
    return _m.group(1) if _m else None


# ==========================================
# 📞 (27.12.2026) JĘZYK BEZ OPERATORA DZWONIĄCEGO — zamiast na sztywno „ES/IT: nikt nie dzwoni”.
#    ES ma operatora, gdy w Wieżowcu → Ustawienia operatorów ktoś ma „dzwoni” + język ES (np. klaudia_k).
#    IT — nikt nie dzwoni (bez zmian).
# ==========================================
_JEZ_OP_CACHE = {"ts": 0, "v": None}


def jezyki_z_operatorem(db, prefix=""):
    """Języki, w których dzwoni co najmniej jeden operator (cache 60 s)."""
    import time as _time
    if _JEZ_OP_CACHE["v"] is not None and (_time.time() - _JEZ_OP_CACHE["ts"]) < 60:
        return _JEZ_OP_CACHE["v"]
    _v = set()
    try:
        for _d in db.collection(f"{prefix}operator_configs").stream():
            _x = _d.to_dict() or {}
            if _x.get("dzwoni"):
                for _j in (_x.get("jezyki_dzwoniacy") or []):
                    _j = str(_j or "").upper().strip()
                    _v.add("EN" if _j == "ENG" else _j)
    except Exception as e:
        _flog(f"JEZYKI OPERATOROW: błąd odczytu ({e}) — ES traktowany jak bez operatora")
    _JEZ_OP_CACHE.update({"ts": _time.time(), "v": _v})
    return _v


def naglowek_jezykow(db, prefix=""):
    """Linia dla AI, gdy po hiszpańsku jest operator dzwoniący (ustawienie w Wieżowcu). Inaczej pusto."""
    try:
        if "ES" in jezyki_z_operatorem(db, prefix):
            return ("📞 JĘZYK ES: JEST operator dzwoniący po hiszpańsku — sprawy ES jak DE/EN/PL/FR (§8.1.1): "
                    "operatorka z ES dzwoni sama; pozostali delegują do Telefoniści_ES ze zwykłym obiegiem 2h / woreczkiem.\n")
    except Exception:
        pass
    return ""


def jezyk_bez_operatora(db, prefix, jezyk):
    """True = w tym języku nikt u nas nie dzwoni (delegacja do telefonistów, bez woreczka)."""
    _j = str(jezyk or "").upper().strip()
    if _j == "IT":
        return True
    if _j == "ES":
        return "ES" not in jezyki_z_operatorem(db, prefix)
    return False


# ==========================================
# 🟥 (27.12.2026) LISTA STAŁYCH KLIENTÓW (Wieżowiec → zakładka „Stali”)
#    admin_config/stali_lista = {"telefony_wl": bool, "klienci": [{"nazwa", "maile": [...], "dzwonimy": bool,
#    "numery": str}]}. LISTA DECYDUJE: na liście = stały (🔒), poza listą = zwykły — bez względu na liczbę
#    zamówień i napis z panelu. Dane klientów leżą w BAZIE, nie w kodzie.
# ==========================================
_STALI_CACHE = {"ts": 0, "v": None}
_RE_MAIL_ST = re.compile(r'[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}')


def maile_z_tekstu(tekst):
    """Wszystkie maile z tekstu (małe litery, bez powtórzeń, w kolejności)."""
    _out = []
    for _m in _RE_MAIL_ST.findall(str(tekst or "")):
        _m = _m.strip(".").lower()
        if _m not in _out:
            _out.append(_m)
    return _out


def _stali_puste():
    return {"telefony_wl": False, "klienci": []}


def odczytaj_stalych(db, prefix=""):
    """Lista stałych (cache 60 s). Brak / błąd → pusta lista, telefony wyłączone."""
    import time as _time
    if _STALI_CACHE["v"] is not None and (_time.time() - _STALI_CACHE["ts"]) < 60:
        return _STALI_CACHE["v"]
    _v = _stali_puste()
    try:
        _d = db.collection(f"{prefix}admin_config").document("stali_lista").get()
        if getattr(_d, "exists", False):
            _x = _d.to_dict() or {}
            _kl = []
            for _k in (_x.get("klienci") or []):
                _ma = [m for m in (maile_z_tekstu(" ".join(_k.get("maile") or [])))]
                if _ma:
                    _kl.append({"nazwa": str(_k.get("nazwa") or "").strip(), "maile": _ma,
                                "dzwonimy": bool(_k.get("dzwonimy")), "numery": str(_k.get("numery") or "").strip()})
            _v = {"telefony_wl": bool(_x.get("telefony_wl")), "klienci": _kl}
    except Exception as e:
        _flog(f"STALI: nie udało się odczytać listy ({e}) — pusta")
    _STALI_CACHE.update({"ts": _time.time(), "v": _v})
    return _v


def zapisz_stalych(db, prefix, dane):
    _kl = []
    for _k in (dane.get("klienci") or []):
        _ma = maile_z_tekstu(" ".join(_k.get("maile") or []) if isinstance(_k.get("maile"), list) else _k.get("maile"))
        if _ma:
            _kl.append({"nazwa": str(_k.get("nazwa") or "").strip(), "maile": _ma,
                        "dzwonimy": bool(_k.get("dzwonimy")), "numery": str(_k.get("numery") or "").strip()})
    db.collection(f"{prefix}admin_config").document("stali_lista").set(
        {"telefony_wl": bool(dane.get("telefony_wl")), "klienci": _kl, "updated_at": datetime.now(timezone.utc)})
    _STALI_CACHE.update({"ts": 0, "v": None})


def stali_klient_dla_tekstu(dane, tekst):
    """Klient z listy stałych, którego którykolwiek mail jest w tekście (wierszu wsadu) — albo None."""
    _w = set(maile_z_tekstu(tekst))
    if not _w:
        return None
    for _k in ((dane or {}).get("klienci") or []):
        if _w & set(_k.get("maile") or []):
            return _k
    return None


def stali_klucz(klient):
    """KLUCZ_STALY klienta z listy = z PIERWSZEGO maila na liście (ten sam bez względu na mail w wierszu)."""
    _m = ((klient or {}).get("maile") or [""])[0]
    return ("STALY_" + re.sub(r'[^a-z0-9]+', '_', _m.lower()).strip('_')) if _m else ""


def stali_tel_dozwolony(dane, klient):
    return bool((dane or {}).get("telefony_wl")) and bool((klient or {}).get("dzwonimy"))


def stali_linia_tel(dane, klient):
    """Linia dla AI (INFORMACJE PROGRAMU): czy do tego klienta stałego dzwonimy i na jakie numery."""
    if not klient:
        return ""
    if stali_tel_dozwolony(dane, klient):
        _num = klient.get("numery") or ""
        return ("📞 TELEFON DO KLIENTA STAŁEGO: TAK — " + (f"dzwonić WYŁĄCZNIE na: {_num}. Numerów z wsadu NIE podajemy."
                if _num else "numerów z wsadu NIE podajemy (bez numeru we wpisie).") + "\n")
    return ("📵 TELEFONY DO TEGO KLIENTA STAŁEGO WYŁĄCZONE — nie dzwonimy (ani operatorka, ani telefoniści), "
            "bez wpisu do telefonistów; tylko mail.\n")


def stali_blokada(diamond_meta, cel, user_do):
    """🟥 (27.12.2026) Twarde blokady dla spraw klienta stałego (🔒). Komunikat albo None.
    • EA / SZTURZE_WSPARCIE — NIGDY (na stałe): wyjaśnia operatorka / telefonistka, bez eskalacji.
    • Telefoniści — tylko, gdy telefony do tego klienta są włączone (zakładka „Stali”).
    Spedycja, reklamacje, niepozamykane itd. — bez zmian."""
    _dm = diamond_meta or {}
    if not _dm.get("staly_zab"):
        return None
    _ud = str(user_do or "").strip().lower()
    _cel = str(cel or "").strip().lower()
    if _ud in ("ea", "szturze_wsparcie") or _cel in ("ea",):
        return ("⛔ **Wpis NIE został wysłany** — klient stały: bez eskalacji (EA / SZTURZE_WSPARCIE). "
                "Sprawę wyjaśnia operatorka / telefonistka.")
    if (_ud.startswith("telefoni") or klucz_telefonistow(user_do)) and not _dm.get("staly_tel"):
        return ("📵 **Wpis do telefonistów NIE został wysłany** — telefony do tego klienta stałego są wyłączone "
                "(Wieżowiec → zakładka „Stali”). Tylko mail.")
    return None


def kontekst_klienta_stalego(db, col_fn, klucz):
    """📞 (10.12.2026, 17.12.2026) Wpis telefoniczny klienta stałego „KLIENT STAŁY – NAZWA – opis” to JEDNORAZOWE
    zlecenie („zadzwońcie, bo słabo idzie”) — odcinamy się, nie przerabiamy go dalej. Wcześniejszych wpisów
    NIE czytamy i nie podajemy AI. Zwraca tylko instrukcję, jak oznaczyć wpis."""
    if not klucz:
        return ""
    return (f"[KLIENT STAŁY — {klucz}: wpis do telefonistów (jeśli w tym cyklu jest potrzebny) = FORUM_WRITE z parametrem "
            f"|staly={klucz}| PRZED |tresc=. Tytuł: „KLIENT STAŁY – [nazwa klienta] – zwroty spadły, liczba nieoddanych "
            f"nie spada”, bez numerów zamówień. Jednorazowo: bez woreczka, bez podbić, bez EA, bez czekania na odpowiedź.]")


def auto_load_forum_context(db, col_fn, numer_zamowienia):
    _flog(f"AUTO_LOAD: start, nrzam={numer_zamowienia}")

    try:
        # świeży odczyt — zapamiętane wpisy tej sprawy budujemy od nowa, ze wszystkich wątków
        _wyczysc_posty(numer_zamowienia)
        memory = load_forum_memory(db, col_fn, numer_zamowienia)
        
        if not memory:
            memory = _scan_forum_for_case(db, col_fn, str(numer_zamowienia))
        
        if not memory:
            _flog(f"AUTO_LOAD: scan też pusty → zwracam pusty kontekst")
            return ""
        
        context_parts = []
        for cel, info in memory.items():
            forum_id = info.get("id")
            if not forum_id:
                continue
            
            is_new_subthread = info.get("new_subthread", USE_NEW_SUBTHREADS)
            _flog(f"AUTO_LOAD: czytam {cel}, forum_id={forum_id}, new_sub={is_new_subthread}")
            
            thread_info = (_get_thread_raw(cel) or {})
            root_id = thread_info.get("post_id")
            
            # ZAWSZE filtruj po numerze zamówienia (nie ładuj całego wątku)
            if is_new_subthread:
                # Nowy podwątek — branch_id=forum_id, filtruj po nrzam
                result = forum_read_subtree(branch_id=forum_id, from_post_id=forum_id, nrzam=numer_zamowienia)
                if not result.get("success"):
                    # Fallback: czytaj jako leaf w korzeniu wątku z filtrem nrzam
                    result = forum_read_subtree(leaf_id=forum_id, root_id=root_id, from_post_id=forum_id, nrzam=numer_zamowienia)
            else:
                if thread_info and thread_info.get("korzen_id") and thread_info.get("korzen_id") != "DIRECT":
                    _flog(f"  → subtree: branch={thread_info['korzen_id']}, from={forum_id}")
                    result = forum_read_subtree(branch_id=thread_info["korzen_id"], from_post_id=forum_id, nrzam=numer_zamowienia)
                else:
                    _flog(f"  → subtree (brak korzenia/DIRECT): branch={forum_id}, from={forum_id}")
                    result = forum_read_subtree(branch_id=forum_id, from_post_id=forum_id, nrzam=numer_zamowienia)
                    
                    if not result.get("success"):
                         _flog(f"  → fallback leaf z filtrem: forum_id={forum_id}")
                         result = forum_read_subtree(leaf_id=forum_id, root_id=root_id, from_post_id=forum_id, nrzam=numer_zamowienia)
            
            _flog(f"  → wynik odczytu: success={result.get('success')}, postow={result.get('count', 0)}")
            co = info.get("co", cel)
            # (08.12.2026) WYCOFANE kasowanie z pamięci („SKAN BŁĘDNY” z 01.12) — zapamiętane ID wpisu
            #    nie jest usuwane; skan i tak dopasowuje już tylko wpisy tego zamówienia (tytuł / nagłówek / treść).
            
            if result.get("success") and result.get("posts"):
                posts = result["posts"][-10:]
                try:
                    _zapamietaj_posty(numer_zamowienia, [{
                        "Id": p.get("Id"),
                        "Do_Odpid": p.get("Do_Odpid"),
                        "Hierarchy": p.get("Hierarchy", ""),
                        **_rozbij_autora(p.get("UserAddName", ""), p.get("UserOdInGroup", "")),
                        "Czas": _czas_lokalny(p.get("DateAdd")),
                        "Tekst": _strip_html(str(p.get("Text") or ""))[:300],
                        # z którego wątku jest wpis — podpinamy tylko w obrębie tego samego
                        "Cel": cel,
                        "WatekId": _id_watku(cel),
                    } for p in result["posts"]], dolacz=True)
                except Exception:
                    pass
                
                # „Ostatnia odpowiedź” liczona z GŁÓWNEGO podwątku (gdy jest) — odpowiedź na pytanie
                # poboczne nie może wyglądać jak odpowiedź na naszą sprawę.
                _glowne = [p for p in result["posts"] if p.get("_grupa") == "GLOWNY"]
                _baza_odp = _glowne[-10:] if _glowne else posts
                human_replies = [p for p in _baza_odp if p.get("UserAddName") != FORUM_USER]
                
                if human_replies:
                    context_parts.append(f"[FORUM_CONTEXT: {cel}] ({co}, {result['count']} postów. Ostatnia odpowiedź od: {human_replies[-1].get('UserAddName')})")
                else:
                    context_parts.append(f"[FORUM_CONTEXT: {cel}] ({co}, brak nowych odpowiedzi)")
                
                # 🟥 pogrupowane po podwątkach: [GŁÓWNY] zawsze pierwszy i zawsze widoczny
                context_parts.extend(_formatuj_wpisy_kontekstu(result["posts"]))
            else:
                err_msg = result.get("error", "API zwróciło pustą listę")
                _flog(f"  → UWAGA: błąd lub brak postów ({err_msg}). Dodaję bezpiecznik.")
                context_parts.append(f"[FORUM_CONTEXT: {cel}] ({co}, w pamięci istnieje wpis ID={forum_id}, ale odczyt nie znalazł odpowiedzi. Zakładam: brak nowych odpowiedzi.)")

        if context_parts:
            return "\n".join(context_parts)
        return ""
        
    except Exception as e:
        _flog(f"AUTO_LOAD BŁĄD KRYTYCZNY: {e}\n{traceback.format_exc()}")
        return ""


def check_forum_answer(db, col_fn, numer_zamowienia, cel_filter=None):
    """Moduł Telefony — czy pod wątkiem (delegacji) jest ODPOWIEDŹ CZŁOWIEKA (nie bota chatoszturek)?
    Używane przez nocny routing Wieżowca: jest odpowiedź telefonisty → standard; brak → woreczek.
    Reużywa pamięci forum + forum_read_subtree (jeden GetPostTree na cel — bez ciężkiego skanu).
    Decyzja per ustalenie użytkownika: liczy się KAŻDY wpis nie-bota pod wątkiem (UserAddName != FORUM_USER).
    cel_filter (opcjonalnie): zbiór/lista nazw cel — sprawdzaj tylko te wątki (np. TEL-owe).
    Zwraca: {answered: bool, last_author, last_date, last_text, cel}.
    """
    out = {"answered": False, "last_author": None, "last_date": None, "last_text": None, "cel": None}
    try:
        memory = load_forum_memory(db, col_fn, numer_zamowienia)
        if not memory:
            return out
        for cel, info in memory.items():
            if cel_filter and cel not in cel_filter:
                continue
            forum_id = info.get("id")
            if not forum_id:
                continue
            result = forum_read_subtree(branch_id=forum_id, from_post_id=forum_id, nrzam=numer_zamowienia)
            if not result.get("success"):
                # Fallback jak w auto_load_forum_context: czytaj korzeń wątku i filtruj po hierarchii+nrzam.
                # Bez tego dla części struktur podwątków gubimy realną odpowiedź telefonisty (fałszywe „brak").
                _root_id = (_get_thread_raw(cel) or {}).get("post_id")
                result = forum_read_subtree(leaf_id=forum_id, root_id=_root_id,
                                            from_post_id=forum_id, nrzam=numer_zamowienia)
            if not result.get("success") or not result.get("posts"):
                continue
            # 🟥 odpowiedź = wpis nie-bota w GŁÓWNYM podwątku albo wpis telefonistki (gdziekolwiek pod tym
            #    numerem). Odpowiedź na pytanie POBOCZNE (np. sprzedawca o fakturze) nie jest odpowiedzią na zlecenie.
            human = [p for p in result["posts"] if p.get("UserAddName") != FORUM_USER
                     and (p.get("_grupa") in (None, "GLOWNY")
                          or str(p.get("UserAddName") or "").lower().startswith("telefoni"))]
            if human:
                last = human[-1]
                out.update({
                    "answered": True,
                    "last_author": last.get("UserAddName"),
                    "last_date": (last.get("DateAdd") or "")[:16],
                    "last_text": _strip_html((last.get("Text") or "")[:200]),
                    "cel": cel,
                })
                return out
        return out
    except Exception as e:
        _flog(f"CHECK_FORUM_ANSWER BŁĄD: {e}")
        return out


def load_forum_context_by_id(db, col_fn, numer_zamowienia, cel, forum_id):
    _flog(f"LOAD_BY_ID: nrzam={numer_zamowienia}, cel={cel}, forum_id={forum_id}")

    thread_info = _get_thread_raw(cel)
    if thread_info and thread_info.get("korzen_id") and thread_info.get("korzen_id") != "DIRECT":
        result = forum_read_subtree(branch_id=thread_info["korzen_id"], from_post_id=forum_id, nrzam=numer_zamowienia)
    else:
        result = forum_read_subtree(branch_id=forum_id, from_post_id=forum_id, nrzam=numer_zamowienia)
        if not result.get("success"):
            result = forum_read_subtree(leaf_id=forum_id, root_id=thread_info.get("post_id"), from_post_id=forum_id, nrzam=numer_zamowienia)

    context_parts = []
    if result.get("success") and result.get("posts"):
        context_parts.append(f"[FORUM_CONTEXT: {cel}] (wczytano po ID={forum_id}, {result['count']} postów)")
        context_parts.extend(_formatuj_wpisy_kontekstu(result["posts"]))
        try:
            save_forum_memory(db, col_fn, numer_zamowienia, cel, forum_id, f"manual: {cel}")
        except Exception as e:
            _flog(f"  → błąd zapisu memory: {e}")
    else:
        context_parts.append(
            f"[FORUM_CONTEXT: {cel}] (wpis id={forum_id}, brak treści do odczytu — "
            f"NIE generuj FORUM_WRITE, czekaj na odpowiedź)"
        )
        try:
            save_forum_memory(db, col_fn, numer_zamowienia, cel, forum_id, f"manual_empty: {cel}")
        except Exception:
            pass

    return "\n".join(context_parts)


def _scan_forum_for_case(db, col_fn, numer_zamowienia):
    found = {}
    nrzam = str(numer_zamowienia)
    _flog(f"SCAN: szukam {nrzam} w wątkach forum")
    
    scanned_roots = set()
    for cel, info in FORUM_THREADS.items():
        post_id = info.get("post_id")
        if post_id in scanned_roots:
            continue
        scanned_roots.add(post_id)
        
        try:
            result = forum_read(root_id=post_id, max_pages=3)
            if not result.get("success") or not result.get("posts"):
                continue
            
            for post in result["posts"]:
                # 🟥 każdy autor — także wpis wklejony ręcznie przez człowieka
                text = str(post.get("Text", "") or "")
                if not wpis_dotyczy_zamowienia(nrzam, post):
                    continue
                
                post_forum_id = post.get("Id")
                if not post_forum_id:
                    continue
                
                text_lower = text.lower()
                matched_cel = None
                for c, cinfo in FORUM_THREADS.items():
                    if cinfo.get("post_id") != post_id:
                        continue
                    if "AUTOS_KURIERZY" == c and ("kurier" in text_lower or "zlecenie kuri" in text_lower or "etykiet" in text_lower):
                        matched_cel = c
                        break
                    elif "CZATOSZTUR_" in c and ("delegacja" in text_lower or "telefon" in text_lower):
                        matched_cel = c
                        break
                    elif "SPEDYCJA" in c and ("spedycj" in text_lower or "reklamacj" in text_lower):
                        matched_cel = c
                        break
                    elif "NIEPOZAMYKANE" in c and ("austausch" in text_lower or "zielonk" in text_lower):
                        matched_cel = c
                        break
                
                if not matched_cel:
                    for c, cinfo in FORUM_THREADS.items():
                        if cinfo.get("post_id") == post_id:
                            matched_cel = c
                            break
                
                if matched_cel and matched_cel not in found:
                    is_root = post.get("Do_Odpid") == 0 or post.get("Level") == 0
                    found[matched_cel] = {
                        "id": post_forum_id,
                        "new_subthread": is_root,
                        "co": f"scan: {matched_cel}",
                    }
                    try:
                        save_forum_memory(db, col_fn, nrzam, matched_cel, post_forum_id, f"scan: {matched_cel}")
                    except Exception:
                        pass
        except Exception as e:
            _flog(f"SCAN ERROR: {e}")
            continue
    
    return found if found else None
