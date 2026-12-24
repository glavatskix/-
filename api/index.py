"""
Ежедневный мониторинг перспективных музыкальных лонгов молодых каналов.
Поиск тематический, с ротацией рынков; только публичные лонги от 20 минут,
без очевидных каверов/ремиксов, детского и религиозного контента и эфиров.
Фактические просмотры и дата первого доступного подходящего лонга —
не подтверждение авторства, дохода, CTR, удержания или будущего роста.
Ограничение: неполный каталог не даёт подтверждения возраста; такие каналы
не получают уведомлений и не считаются просмотренными навсегда.

Сохраняются существующие Vercel/cron-job.org/Telegram/Redis и переменные
YOUTUBE_API_KEY, TELEGRAM_TOKEN, TELEGRAM_CHAT_ID, MONITOR_SECRET,
UPSTASH_REDIS_REST_URL, UPSTASH_REDIS_REST_TOKEN. Не добавляются платные API.
MONITOR_MIN_VIEWS (5000), MONITOR_MAX_SUBS (10000), MAX_AGE_DAYS (90),
DAYS_BACK (10), PAGES_PER_DAY (2), MAX_ALERTS (15) — с префиксом MONITOR_
для настройки, как раньше. Новый внутренний лимит: до 5 результатов за запуск,
не более 20 поисковых запросов (2000 единиц). Старые явные значения env
сохраняются. Дополнительно MONITOR_MIN_VIEWS_PER_DAY (1000).
"""

import os
import hmac
import json
import re
import time
import unicodedata
import urllib.request
import urllib.parse
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

YOUTUBE_API_KEY = os.environ.get("YOUTUBE_API_KEY", "")
TELEGRAM_TOKEN = os.environ.get("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")
MONITOR_SECRET = os.environ.get("MONITOR_SECRET", "")
UPSTASH_URL = os.environ.get("UPSTASH_REDIS_REST_URL", "").rstrip("/")
UPSTASH_TOKEN = os.environ.get("UPSTASH_REDIS_REST_TOKEN", "")

def env_int(name, default, low, high):
    try:
        return min(high, max(low, int(os.environ.get(name, default))))
    except (ValueError, TypeError):
        return default

MIN_VIEWS = env_int("MONITOR_MIN_VIEWS", 5000, 1000, 10000000)
MIN_VIEWS_PER_DAY = env_int("MONITOR_MIN_VIEWS_PER_DAY", 1000, 100, 1000000)
MAX_SUBS = env_int("MONITOR_MAX_SUBS", 10000, 100, 1000000)
MAX_AGE_DAYS = env_int("MONITOR_MAX_AGE_DAYS", 90, 1, 90)
DAYS_BACK = env_int("MONITOR_DAYS_BACK", 10, 1, 30)
PAGES_PER_DAY = env_int("MONITOR_PAGES_PER_DAY", 2, 1, 4)
MAX_ALERTS = env_int("MONITOR_MAX_ALERTS", 15, 1, 15)

SEARCH_LIMIT = min(20, DAYS_BACK * PAGES_PER_DAY)
ALERT_LIMIT = min(5, MAX_ALERTS)
MAX_CATALOG_CHANNELS = 10
CATALOG_PAGES = 2
TIME_BUDGET_SEC = 18
SEEN_LIMIT = 3000
MIN_LONG_SECONDS = 20 * 60

# Тематическая релевантность проверяется по названию (а не только по запросу).
LANES = (
    ("Workout / Bass House", "bass house workout|gym workout music|workout bass house",
     r"\bbass\s*house\b|\b(?:gym|workout|training|fitness)\s*(?:music|mix|beats)\b|トレーニング(?:音楽|bgm)|筋トレ|musik zum training|musique (?:sport|fitness)|música para entrenar|música para treino|musica allenamento|운동 음악|운동할 때|muzyka do treningu"),
    ("Trance / Melodic Techno", "progressive trance mix|female vocal trance|melodic techno mix",
     r"\b(?:vocal|melodic|progressive|uplifting|hypnotic)\s+trance\b|\btrance\s*(?:mix|music|set)\b|\bmelodic\s+techno\b|トランス(?:音楽|bgm)|멜로딕 테크노|melodischer techno|techno mélodique|techno melódico|trance melódico"),
    ("Vintage City Jazz", "vintage jazz cafe|nostalgic city jazz|noir jazz",
     r"\b(?:vintage|retro|noir|nostalgic|city|late night|night|coffee|cafe|café|winter|snowy|rainy|oldies|romantic)\s+(?:\w+\s+){0,2}jazz\b|\bjazz\s*(?:cafe|café|club|noir|ballad|bar)\b|ジャズ(?:喫茶|カフェ)|レトロジャズ|빈티지 재즈|nostalgischer jazz|jazz rétro|jazz vintage|jazz retrô|jazz nostalgiczny"),
    ("Cozy Jazz / Bossa", "cozy jazz music|bossa nova cafe|relaxing jazz music",
     r"\b(?:cozy|smooth|relaxing|soft|coffee|morning|evening)\s+(?:\w+\s+){0,2}jazz\b|\bbossa\s*nova\b|ボサノバ|카페 재즈|재즈 카페|entspannter jazz"),
    ("Focus / Lofi", "lofi focus music|study ambient music|deep focus music",
     r"\blo[\s-]?fi\b|\b(?:deep\s+focus|study|coding|reading|focus|concentration)\s*(?:music|mix|beats|ambient)\b|作業用bgm|勉強用bgm|集中(?:音楽|bgm)|공부 음악|집중 음악|musik zum lernen|musique pour étudier|música para estudar|música para estudiar|musica per studiare|muzyka do nauki"),
    ("Ambient / Sleep", "ambient sleep music|deep ambient music|space ambient",
     r"\b(?:ambient|sleep|meditation|relaxation)\s*(?:music|mix|soundscape)\b|\b(?:deep|space|dark|calm|dreamy|healing)\s+ambient\b|睡眠(?:音楽|bgm)|瞑想(?:音楽|bgm)|수면 음악|ambient musik|musique ambient|musica ambient|música ambiente|muzyka ambient"),
    ("Nostalgic Radio", "nostalgic radio original music|retro city ambience|vintage radio jazz",
     r"\b(?:nostalgic|retro|vintage)\s+(?:\w+\s+){0,2}(?:radio|ambience|ambient|original music)\b|\b(?:1980s|1990s|80s|90s)\s+(?:\w+\s+){0,2}(?:ambience|ambient|retro music)\b|昭和(?:レトロ|bgm)|추억의 라디오|retro radio|radio rétro|rádio retrô|radio nostálgica"),
    ("Noir / Downtempo", "noir jazz trip hop|downtempo instrumental|trip hop jazz",
     r"\bnoir\b.*\bjazz\b|\bjazz\b.*\bnoir\b|\btrip[\s-]?hop\b|\bdowntempo\b|ダウンテンポ|누아르 재즈"),
)

# По 4 локализованных запроса, смена языка/темы по дате. Вне этого набора
# англоязычные запросы идут глобально, а не только по территории США.
MARKETS = (
    ("ja", ("筋トレ BGM bass house", "トランス BGM", "レトロジャズ ジャズ喫茶", "ボサノバ カフェ", "作業用BGM", "睡眠 BGM ambient", "昭和 レトロ BGM", "ダウンテンポ jazz")),
    ("de", ("Musik zum Training bass house", "melodischer techno", "nostalgischer jazz", "entspannter jazz bossa nova", "Musik zum Lernen lofi", "ambient musik schlafen", "retro radio ambience", "downtempo jazz")),
    ("fr", ("musique sport bass house", "techno mélodique trance", "jazz rétro café", "bossa nova jazz", "musique pour étudier lofi", "musique ambient sommeil", "radio rétro ambience", "jazz noir trip hop")),
    ("ko", ("운동 음악 bass house", "멜로딕 테크노 trance", "빈티지 재즈", "카페 재즈 bossa nova", "공부 음악 lofi", "수면 음악 ambient", "추억의 라디오", "누아르 재즈 trip hop")),
    ("it", ("musica allenamento bass house", "melodic techno trance", "jazz vintage", "bossa nova jazz", "musica per studiare lofi", "musica ambient relax", "retro radio ambience", "jazz noir trip hop")),
    ("es", ("música para entrenar bass house", "techno melódico trance", "jazz vintage café", "bossa nova jazz", "música para estudiar lofi", "música ambiente relax", "radio nostálgica", "trip hop jazz noir")),
    ("pl", ("muzyka do treningu bass house", "melodic techno trance", "jazz nostalgiczny", "bossa nova jazz", "muzyka do nauki lofi", "muzyka ambient", "retro radio ambience", "jazz noir trip hop")),
    ("pt", ("música para treino bass house", "trance melódico", "jazz retrô", "bossa nova jazz", "música para estudar lofi", "música ambiente relax", "rádio retrô", "jazz noir trip hop")),
)

REJECT = re.compile(
    r"\b(?:covers?|karaoke|remix(?:es|ed)?|mash[\s-]?ups?|bootleg|nightcore|sped up|slowed(?:\s*(?:and|&|\+)\s*reverb)?|"
    r"bollywood|arijit|bhajans?|kirtan|katha|devotional|gospel|"
    r"nursery rhymes?|kids songs?|baby shark|disney|pixar|rayo mcqueen|learn(?:ing)? (?:colors|colours)|"
    r"live(?:\s*stream)?|livestream|streaming|24\s*/\s*7|24\s*h(?:our)?s?|premiere live|"
    r"viral reels songs?|instagram trending songs?|official music video|original soundtrack|ost)\b"
    r"|(?:ライブ配信|生配信|カバー曲|リミックス|子供向け|생방송|라이브 방송|리믹스|어린이 노래|"
    r"directo|transmissão ao vivo|en vivo|en direct|ao vivo|retransmission|livestream|dla dzieci|jugendliche kinder)",
    re.I,
)

VIDEO_PARTS = "snippet,statistics,contentDetails,status,liveStreamingDetails"
CHANNEL_PARTS = "statistics,snippet,contentDetails"

def safe_error(error):
    # Не возвращаем секрет API/Telegram/Redis в журналы cron и ответы API.
    value = str(error)
    for token in (YOUTUBE_API_KEY, TELEGRAM_TOKEN, UPSTASH_TOKEN, MONITOR_SECRET, TELEGRAM_CHAT_ID):
        if token:
            value = value.replace(token, "[скрыто]")
    return value[:500]

def normalized(value):
    return unicodedata.normalize("NFKC", str(value or "")).casefold()

def lane_for(title):
    t = normalized(title)
    if REJECT.search(t):
        return None
    for name, _, pattern in LANES:
        if re.search(pattern, t, flags=re.I):
            return name
    return None

def duration_seconds(value):
    m = re.fullmatch(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?", str(value or ""))
    if not m or not any(g is not None for g in m.groups()):
        return None
    days, hours, minutes, seconds = (int(g or 0) for g in m.groups())
    return ((days * 24 + hours) * 60 + minutes) * 60 + seconds

def catalog_long(item):
    """Формат лонга для возраста: старые публичные длинные ролики учитываются
    даже если их жанр/права не подходят для уведомлений."""
    snippet = item.get("snippet", {})
    cd = item.get("contentDetails", {})
    status = item.get("status", {})
    duration = duration_seconds(cd.get("duration"))
    if duration is None or duration < MIN_LONG_SECONDS:
        return False
    if status.get("privacyStatus") != "public":
        return False
    if snippet.get("liveBroadcastContent") not in (None, "none") or item.get("liveStreamingDetails"):
        return False
    return True

def long_public(item):
    if not catalog_long(item) or item.get("status", {}).get("madeForKids") is True:
        return False
    snippet = item.get("snippet", {})
    cd = item.get("contentDetails", {})
    # True is only a conservative exclusion signal, never proof of infringement.
    if REJECT.search(normalized(snippet.get("title"))) or cd.get("licensedContent") is True:
        return False
    return True

def parse_dt(s):
    try:
        value = datetime.fromisoformat(str(s).replace("Z", "+00:00"))
        return value.astimezone(timezone.utc) if value.tzinfo else None
    except (ValueError, TypeError):
        return None

def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")

def age_days(now, dt):
    return max(0.0, (now - dt).total_seconds() / 86400)

def views_count(item):
    try:
        return max(0, int(item.get("statistics", {}).get("viewCount", 0)))
    except (ValueError, TypeError):
        return 0

def search_plan(now):
    # При малом лимите угол поиска меняется ежедневно. С обычной квотой все
    # 8 жанров проверяются в свежем окне, затем 8 в более старом, затем локально.
    n = len(LANES)
    shift = now.date().toordinal() % n
    order = [(shift + j) % n for j in range(n)]
    early = min(3, DAYS_BACK)
    recent = [(LANES[i][1], None, now - timedelta(days=early), now) for i in order]
    older = [(LANES[i][1], None, now - timedelta(days=DAYS_BACK), now - timedelta(days=early))
             for i in order] if DAYS_BACK > early else []
    # Каждый день локальные рынки меняются, в том числе при уменьшенной квоте.
    local = []
    local_count = min(4, max(1, SEARCH_LIMIT // 5))
    for j in range(local_count):
        lang, queries = MARKETS[(now.date().toordinal() + j) % len(MARKETS)]
        i = (shift + j * 2) % n
        local.append((queries[i], lang, now - timedelta(days=DAYS_BACK), now))
    recent_count = min(n, max(0, SEARCH_LIMIT - local_count))
    return (recent[:recent_count] + local + older + recent[recent_count:])[:SEARCH_LIMIT]

def api_get(endpoint, params, deadline=None):
    remaining = 5.0 if deadline is None else deadline - time.monotonic()
    if remaining < 0.5:
        raise TimeoutError("Достигнут лимит времени проверки")
    url = f"https://www.googleapis.com/youtube/v3/{endpoint}?" + urllib.parse.urlencode(params)
    try:
        with urllib.request.urlopen(url, timeout=min(5, remaining)) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        try:
            body = json.loads(e.read().decode())
            reason = body.get("error", {}).get("message", str(e))
        except Exception:
            reason = str(e)
        raise RuntimeError(f"YouTube API ({e.code}): {reason}")

def search_window(query, language, start, end, deadline):
    params = {
        "part": "snippet", "type": "video", "videoDuration": "long", "order": "viewCount",
        "videoCategoryId": "10", "maxResults": 50, "q": query,
        "publishedAfter": iso(start), "publishedBefore": iso(end), "key": YOUTUBE_API_KEY,
    }
    if language:
        params["relevanceLanguage"] = language
    return api_get("search", params, deadline).get("items", [])

def fetch_batches(endpoint, part, ids, errors, deadline):
    ids = list(dict.fromkeys(ids))
    batches = [ids[i:i + 50] for i in range(0, len(ids), 50)]
    def one(batch):
        try:
            return api_get(endpoint, {"part": part, "id": ",".join(batch),
                                      "key": YOUTUBE_API_KEY}, deadline).get("items", [])
        except Exception as e:
            errors.append(safe_error(e))
            return []
    result = {}
    if batches:
        with ThreadPoolExecutor(max_workers=5) as ex:
            for items in ex.map(one, batches):
                for it in items:
                    if it.get("id"):
                        result[it["id"]] = it
    return result

def catalog_channel(channel, now, deadline):
    """Проверяется полный публичный доступный каталог <=100, 2 страницы.
    Дата берётся только из videos.snippet.publishedAt, не дата регистрации
    и не дата добавления элемента в playlist. Неизвестные/отсутствующие
    элементы или nextPageToken означают неподтверждённый возраст."""
    playlist = channel.get("contentDetails", {}).get("relatedPlaylists", {}).get("uploads")
    if not playlist:
        return None
    ids, token = [], None
    for _ in range(CATALOG_PAGES):
        p = {"part": "contentDetails", "playlistId": playlist, "maxResults": 50,
             "key": YOUTUBE_API_KEY}
        if token:
            p["pageToken"] = token
        data = api_get("playlistItems", p, deadline)
        ids.extend(it.get("contentDetails", {}).get("videoId") for it in data.get("items", []))
        token = data.get("nextPageToken")
        if not token:
            break
    if token or not ids or any(not v for v in ids):
        return None
    ids = list(dict.fromkeys(ids))
    details = {}
    for i in range(0, len(ids), 50):
        batch = api_get("videos", {"part": VIDEO_PARTS, "id": ",".join(ids[i:i+50]),
                                   "key": YOUTUBE_API_KEY}, deadline).get("items", [])
        details.update({it["id"]: it for it in batch if it.get("id")})
    if any(v not in details for v in ids):
        return None
    longs = [details[v] for v in ids if catalog_long(details[v])]
    dated = [(parse_dt(it.get("snippet", {}).get("publishedAt")), it) for it in longs]
    if not dated or any(dt is None or dt > now for dt, _ in dated):
        return None
    first = min(dt for dt, _ in dated)
    return {"first_long": first, "channel_age": age_days(now, first),
            "long_count": len(longs),
            "relevant_long_views": {name: sum(views_count(it) for it in longs
                if long_public(it) and lane_for(it.get("snippet", {}).get("title")) == name)
                for name, _, _ in LANES},
            "long_ids": {it["id"] for _, it in dated}}

def reason_for(age, subs, long_views):
    # B требует независимой проверки 3 сопоставимых каналов и здесь не заявляется.
    if age < 30 and subs is not None and subs >= 1000:
        return "A: <30 дней и ≥1 000 публичных подписчиков"
    if 30 <= age <= 90 and long_views > 1000000:
        return "C: 30–90 дней и >1 млн просмотров проверенных лонгов этого направления"
    return "ранний сигнал (A/C не подтверждены)"

def redis_command(*args):
    if not UPSTASH_URL or not UPSTASH_TOKEN:
        return None
    resp = requests.post(UPSTASH_URL, headers={"Authorization": f"Bearer {UPSTASH_TOKEN}"},
                         json=list(args), timeout=3)
    resp.raise_for_status()
    return resp.json().get("result")


def load_seen_ids():
    """Возвращает список в порядке добавления (старые — в начале)."""
    raw = redis_command("GET", "monitor:seen_ids")
    if not raw:
        return []
    data = json.loads(raw)
    if not isinstance(data, list) or not all(isinstance(v, str) for v in data):
        raise ValueError("Некорректный формат памяти Redis")
    return data


def save_seen_ids(seen_list):
    redis_command("SET", "monitor:seen_ids", json.dumps(seen_list[-SEEN_LIMIT:]))



def telegram_send_message(text, preview_url=None):
    """preview_url — ссылка, для которой Telegram покажет карточку с обложкой видео.
    Без неё карточка строится по ПЕРВОЙ ссылке в тексте (раньше это была ссылка на канал,
    поэтому обложки видео не было)."""
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text}
    if preview_url:
        payload["link_preview_options"] = {"url": preview_url, "prefer_large_media": True}
    resp = requests.post(url, json=payload, timeout=4)
    resp.raise_for_status()
    data = resp.json()
    if not data.get("ok"):
        raise RuntimeError(f"Telegram отклонил сообщение: {data.get('description', data)}")




def run_check():
    if not (YOUTUBE_API_KEY and TELEGRAM_TOKEN and TELEGRAM_CHAT_ID and UPSTASH_URL and UPSTASH_TOKEN):
        return {"error": "Не заданы обязательные переменные YouTube/Telegram/Redis"}
    t0 = time.monotonic()
    deadline = t0 + TIME_BUDGET_SEC
    now = datetime.now(timezone.utc)
    errors, found = [], []
    plan = search_plan(now)
    stats = {"days_searched": DAYS_BACK, "search_requests_planned": len(plan), "pool": 0,
             "already_seen": 0, "views_ok": 0, "format_rejected": 0, "subs_ok": 0,
             "catalog_checked": 0, "catalog_deferred": 0, "young": 0,
             "alerts_sent": 0, "messages_sent": 0, "waiting_for_next_run": 0}

    # Если память недоступна, не спамим теми же видео: следующий запуск повторит проверку.
    try:
        seen_list = load_seen_ids()
    except Exception as e:
        return {"found": [], "errors": [f"Redis (чтение): {safe_error(e)}"], "stats": stats,
                "redis_configured": True}
    seen = set(seen_list)

    def one_query(p):
        try:
            return search_window(*p, deadline)
        except Exception as e:
            errors.append(safe_error(e))
            return []

    with ThreadPoolExecutor(max_workers=5) as ex:
        raw = list(ex.map(one_query, plan))
    videos = {}
    for items in raw:
        for it in items:
            vid = it.get("id", {}).get("videoId")
            if vid and it.get("snippet", {}).get("channelId"):
                videos.setdefault(vid, it)
    stats["pool"] = len(videos)
    fresh = [vid for vid in videos if vid not in seen]
    stats["already_seen"] = len(videos) - len(fresh)

    vd = fetch_batches("videos", VIDEO_PARTS, fresh, errors, deadline)
    popular = []
    for vid in fresh:
        v = vd.get(vid)
        if not v:
            continue
        sn = v.get("snippet", {})
        lane = lane_for(sn.get("title"))
        if not (lane and long_public(v)):
            stats["format_rejected"] += 1
            continue
        published = parse_dt(sn.get("publishedAt"))
        if not published or published > now or age_days(now, published) > DAYS_BACK + 0.01:
            continue
        views = views_count(v)
        age = age_days(now, published)
        pace = views / max(0.25, age)
        if views < MIN_VIEWS or pace < MIN_VIEWS_PER_DAY:
            continue
        cid = sn.get("channelId")
        if not cid or cid != videos[vid]["snippet"]["channelId"]:
            continue
        popular.append({"vid": vid, "cid": cid, "v": v, "lane": lane, "age": age,
                        "views": views, "pace": pace})
    popular.sort(key=lambda c: (c["pace"], c["views"]), reverse=True)
    stats["views_ok"] = len(popular)

    # Один лучший кандидат на канал, по реальной скорости просмотра с даты выхода.
    by_channel = {}
    for cand in popular:
        by_channel.setdefault(cand["cid"], cand)
    channels = fetch_batches("channels", CHANNEL_PARTS, list(by_channel), errors, deadline)
    shortlist = []
    for cid, cand in by_channel.items():
        c = channels.get(cid)
        if not c:
            continue
        cs = c.get("statistics", {})
        try:
            subs = None if cs.get("hiddenSubscriberCount") or "subscriberCount" not in cs else int(cs["subscriberCount"])
            count = int(cs.get("videoCount", 0))
        except (ValueError, TypeError):
            continue
        if subs is None or subs > MAX_SUBS:
            continue
        stats["subs_ok"] += 1
        if count > CATALOG_PAGES * 50:
            stats["catalog_deferred"] += 1
            continue
        shortlist.append((cand, c, subs))
    stats["catalog_deferred"] += max(0, len(shortlist) - MAX_CATALOG_CHANNELS)
    shortlist = shortlist[:MAX_CATALOG_CHANNELS]

    def one_catalog(entry):
        cand, channel, subs = entry
        try:
            cat = catalog_channel(channel, now, deadline)
        except Exception as e:
            errors.append(f"Каталог: {safe_error(e)}")
            return None
        if not cat:
            return None
        return cand, channel, subs, cat

    candidates = []
    with ThreadPoolExecutor(max_workers=4) as ex:
        for result in ex.map(one_catalog, shortlist):
            if not result:
                stats["catalog_deferred"] += 1
                continue
            stats["catalog_checked"] += 1
            cand, channel, subs, cat = result
            if cat["channel_age"] > MAX_AGE_DAYS or cand["vid"] not in cat["long_ids"]:
                continue
            stats["young"] += 1
            candidates.append({**cand, "channel": channel, "subs": subs, "catalog": cat,
                               "signal": reason_for(cat["channel_age"], subs, cat["relevant_long_views"].get(cand["lane"], 0))})

    # Сначала фактическая скорость; максимум два результата на один жанр.
    chosen, lane_counts = [], {}
    for cand in candidates:
        lane = cand["lane"]
        if lane_counts.get(lane, 0) >= 2:
            continue
        chosen.append(cand)
        lane_counts[lane] = lane_counts.get(lane, 0) + 1
        if len(chosen) >= ALERT_LIMIT:
            break

    if chosen:
        lines = ["🚀 Музыкальные находки — молодые каналы",
                 "Только проверенные публичные лонги; не доказательство дохода или прав.",
                 "Скорость — среднее с даты выхода, не прирост за сутки.\n"]
        for i, cand in enumerate(chosen, 1):
            v, cat = cand["v"], cand["catalog"]
            sn = v.get("snippet", {})
            ch = cand["channel"].get("snippet", {}).get("title", sn.get("channelTitle", "?"))
            url = f"https://www.youtube.com/watch?v={cand['vid']}"
            channel_url = f"https://www.youtube.com/channel/{cand['cid']}"
            title = sn.get("title", "?")[:150]
            dur = duration_seconds(v["contentDetails"]["duration"]) // 60
            published = parse_dt(sn["publishedAt"]).strftime("%d.%m.%Y")
            first = cat["first_long"].strftime("%d.%m.%Y")
            a = f"{cand['views']:,}".replace(",", " ")
            pace = f"{int(cand['pace']):,}".replace(",", " ")
            lines.extend([f"{i}. {cand['lane']} | {ch[:80]}",
                          f"{title} · {dur} мин · {published}",
                          f"{a} просмотров / ~{pace} в день",
                          f"Первый доступный лонг: {first}; {cat['long_count']} лонгов; {cand['subs']} подписчиков.",
                          cand["signal"], url, channel_url, ""])
        try:
            message = "\n".join(lines)
            telegram_send_message(message, preview_url=f"https://www.youtube.com/watch?v={chosen[0]['vid']}")
            stats["messages_sent"] = 1
            for cand in chosen:
                vid = cand["vid"]
                sn = cand["v"]["snippet"]
                found.append({"title": sn.get("title", "?"),
                              "channel": cand["channel"].get("snippet", {}).get("title", sn.get("channelTitle", "?")),
                              "views": cand["views"], "url": f"https://www.youtube.com/watch?v={vid}",
                              "lane": cand["lane"], "average_views_per_day": int(cand["pace"]),
                              "published_at": sn["publishedAt"], "first_verified_long": cand["catalog"]["first_long"].isoformat(),
                              "eligible_longs": cand["catalog"]["long_count"], "signal": cand["signal"]})
                if vid not in seen:
                    seen.add(vid)
                    seen_list.append(vid)
            # Успешные отправления только; отсеянное/непроверенное не теряется.
            save_seen_ids(seen_list)
        except Exception as e:
            errors.append(f"Отправка/запоминание: {safe_error(e)}")
    stats["alerts_sent"] = len(found)
    stats["waiting_for_next_run"] = max(0, len(candidates) - len(found))
    stats["seconds"] = round(time.monotonic() - t0, 1)
    return {"found": found, "errors": sorted(set(errors)), "stats": stats,
            "redis_configured": True}


@app.route("/", methods=["GET", "POST"])
@app.route("/api/monitor", methods=["GET", "POST"])
def monitor():
    secret = request.args.get("secret", "")
    if not MONITOR_SECRET or not hmac.compare_digest(secret.encode(), MONITOR_SECRET.encode()):
        return jsonify({"error": "Неверный или отсутствующий secret"}), 401
    result = run_check()
    return jsonify(result)
