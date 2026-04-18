"""
Albion Online Killboard Discord Bot  –  ASIA SERVER EDITION  v3.6
=================================================================
FIXES v3.6:
• !track no longer spams old kills — only events that occur AFTER the bot
  starts (or after tracking is enabled) are posted. Historical events are
  silently marked as seen on first scan so they never get posted.
• BOT_START_TIME used as a hard cutoff: any event with a timestamp older
  than when the bot came online is ignored permanently.
• First-run "seed" pass: on startup (and when a new entity is tracked),
  the bot fetches the current kill list and marks everything seen WITHOUT
  posting — so only truly new kills appear going forward.
• All v3.5 fixes retained (buy_price_max EMV, gear EMV included, etc.)
"""

import asyncio
import base64
import io
import logging
import os
import sqlite3
from datetime import datetime, timezone
from typing import Optional

import aiohttp
import discord
from discord.ext import commands, tasks
from dotenv import load_dotenv

try:
    from playwright.async_api import async_playwright, Browser, Page
    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    PLAYWRIGHT_AVAILABLE = False

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("albion-bot-asia")

BOT_TOKEN: str          = os.getenv("DISCORD_TOKEN", "")
COMMAND_PREFIX: str     = "!"
TRACKING_INTERVAL: int  = 60
MAX_TRACKED_PER_GUILD   = 20
PNG_TIMEOUT_SECS        = 12
PAGE_POOL_SIZE          = 3

# Set at startup — events older than this are NEVER posted
BOT_START_TIME: datetime = datetime.now(timezone.utc)

AO_API_BASE    = "https://gameinfo-sgp.albiononline.com/api/gameinfo"
AO_RENDER_BASE = "https://render.albiononline.com/v1/item"
AO_PRICES_BASE     = "https://west.albion-online-data.com/api/v2/stats/prices"
AO_PRICES_FALLBACK = "https://east.albion-online-data.com/api/v2/stats/prices"
PRICE_MARKETS = (
    "Black Market,Caerleon,Martlock,Lymhurst,Bridgewatch,"
    "Fort Sterling,Thetford,Brecilien"
)

intents = discord.Intents.default()
intents.message_content = True
bot = commands.Bot(command_prefix=COMMAND_PREFIX, intents=intents, help_command=None)

# ---------------------------------------------------------------------------
#  IMAGE BASE64 CACHE
# ---------------------------------------------------------------------------
_img_b64_cache: dict[str, str] = {}
_img_fetch_sem = asyncio.Semaphore(8)

async def fetch_image_b64(url: str, session: aiohttp.ClientSession) -> str:
    if not url:
        return ""
    if url in _img_b64_cache:
        return _img_b64_cache[url]
    async with _img_fetch_sem:
        if url in _img_b64_cache:
            return _img_b64_cache[url]
        try:
            async with session.get(
                url, timeout=aiohttp.ClientTimeout(total=8)
            ) as resp:
                if resp.status != 200:
                    return ""
                data   = await resp.read()
                b64    = base64.b64encode(data).decode()
                ct     = resp.headers.get("Content-Type", "image/png").split(";")[0]
                result = f"data:{ct};base64,{b64}"
                _img_b64_cache[url] = result
                if len(_img_b64_cache) > 500:
                    oldest = next(iter(_img_b64_cache))
                    del _img_b64_cache[oldest]
                return result
        except Exception as e:
            log.debug("Failed to fetch image %s: %s", url, e)
            return ""

# ---------------------------------------------------------------------------
#  PRICE / EMV ENGINE
# ---------------------------------------------------------------------------
_price_cache: dict[str, int] = {}

def _build_price_id(item: dict) -> str:
    if not isinstance(item, dict):
        return ""
    raw = (item.get("Type") or "").strip()
    if not raw:
        return ""
    base = raw.split("@")[0]
    try:
        enchant = int(item.get("EnchantmentLevel") or 0)
    except (TypeError, ValueError):
        enchant = 0
    return f"{base}@{enchant}" if enchant > 0 else base


def _pick_best_price(rows: list[dict]) -> int:
    """
    buy_price_max first = instant sell price = true loot value.
    Matches the methodology used by the official Albion killboard.
    """
    buy_maxs = [
        r["buy_price_max"] for r in rows
        if isinstance(r.get("buy_price_max"), (int, float))
        and r["buy_price_max"] > 0
    ]
    if buy_maxs:
        return int(max(buy_maxs))

    sell_mins = [
        r["sell_price_min"] for r in rows
        if isinstance(r.get("sell_price_min"), (int, float))
        and r["sell_price_min"] > 0
    ]
    if sell_mins:
        return int(min(sell_mins))

    sell_maxs = [
        r["sell_price_max"] for r in rows
        if isinstance(r.get("sell_price_max"), (int, float))
        and r["sell_price_max"] > 0
    ]
    if sell_maxs:
        return int(max(sell_maxs))

    return 0


async def fetch_item_prices(
    canonical_ids: list[str],
    session: aiohttp.ClientSession,
) -> dict[str, int]:
    if not canonical_ids:
        return {}

    to_fetch = [i for i in canonical_ids if i not in _price_cache]

    if to_fetch:
        chunk_size = 100
        chunks = [to_fetch[x:x + chunk_size]
                  for x in range(0, len(to_fetch), chunk_size)]

        async def _fetch_chunk(ids: list[str]) -> list[dict]:
            joined = ",".join(ids)
            for base_url in [AO_PRICES_BASE, AO_PRICES_FALLBACK]:
                url = f"{base_url}/{joined}.json"
                try:
                    async with session.get(
                        url,
                        params={
                            "locations": PRICE_MARKETS,
                            "qualities": "0,1,2,3,4,5",
                        },
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as resp:
                        if resp.status == 200:
                            data = await resp.json(content_type=None)
                            if isinstance(data, list) and data:
                                return data
                except Exception as exc:
                    log.debug("Price fetch error (%s): %s", base_url, exc)
            return []

        raw_results = await asyncio.gather(*[_fetch_chunk(c) for c in chunks])
        all_entries: list[dict] = [e for chunk in raw_results for e in chunk]

        from collections import defaultdict
        grouped: dict[str, list[dict]] = defaultdict(list)
        for row in all_entries:
            iid = row.get("item_id", "")
            if iid:
                grouped[iid].append(row)

        for cid in to_fetch:
            rows  = grouped.get(cid, [])
            price = _pick_best_price(rows)
            _price_cache[cid] = price
            log.debug("Price [%s] = %s silver (%d rows)", cid, price, len(rows))

        while len(_price_cache) > 2000:
            del _price_cache[next(iter(_price_cache))]

    return {cid: _price_cache.get(cid, 0) for cid in canonical_ids}


async def fetch_event_prices(
    event: dict,
    session: aiohttp.ClientSession,
) -> dict[str, int]:
    ids: set[str] = set()
    victim = event.get("Victim") or {}

    for item in (victim.get("Inventory") or []):
        if isinstance(item, dict) and item.get("Type"):
            ids.add(_build_price_id(item))

    for slot_item in (victim.get("Equipment") or {}).values():
        if isinstance(slot_item, dict) and slot_item.get("Type"):
            ids.add(_build_price_id(slot_item))

    ids.discard("")
    return await fetch_item_prices(list(ids), session)


def format_silver(n: int) -> str:
    if n >= 1_000_000:
        return f"{n/1_000_000:.2f}M"
    if n >= 10_000:
        return f"{n/1_000:.1f}k"
    return f"{n:,}"

async def prefetch_event_images(event: dict, session: aiohttp.ClientSession):
    urls: list[str] = []
    for side_key in ("Killer", "Victim"):
        equip = (event.get(side_key) or {}).get("Equipment") or {}
        for slot_val in equip.values():
            if isinstance(slot_val, dict) and slot_val.get("Type"):
                urls.append(item_icon_url(
                    slot_val["Type"], slot_val.get("Quality", 1)
                ))
    inv = (event.get("Victim") or {}).get("Inventory") or []
    for item in inv:
        if isinstance(item, dict) and item.get("Type"):
            urls.append(item_icon_url(item["Type"]))
    if urls:
        await asyncio.gather(*[fetch_image_b64(u, session) for u in urls])

# ---------------------------------------------------------------------------
#  EVENT TIMESTAMP HELPER
# ---------------------------------------------------------------------------
def event_timestamp(ev: dict) -> Optional[datetime]:
    """Parse the event's TimeStamp into a timezone-aware datetime. Returns None on failure."""
    ts_raw = ev.get("TimeStamp", "")
    if not ts_raw:
        return None
    try:
        return datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
    except Exception:
        return None


def is_event_too_old(ev: dict) -> bool:
    """
    Returns True if the event happened before the bot started.
    These events should be silently marked as seen and never posted.
    """
    ts = event_timestamp(ev)
    if ts is None:
        return False  # unknown timestamp — let it through to be safe
    return ts < BOT_START_TIME

# ---------------------------------------------------------------------------
#  PERSISTENT BROWSER + PAGE POOL
# ---------------------------------------------------------------------------
class BrowserPool:
    def __init__(self, size: int = PAGE_POOL_SIZE):
        self._size       = size
        self._playwright = None
        self._browser:   Optional[Browser]  = None
        self._pages:     asyncio.Queue      = asyncio.Queue()
        self._ready                         = False

    async def start(self):
        if not PLAYWRIGHT_AVAILABLE:
            return
        try:
            self._playwright = await async_playwright().start()
            self._browser    = await self._playwright.chromium.launch(
                args=["--no-sandbox", "--disable-dev-shm-usage",
                      "--disable-gpu", "--disable-extensions"]
            )
            for _ in range(self._size):
                page = await self._browser.new_page(
                    viewport={"width": 740, "height": 1200}
                )
                await self._pages.put(page)
            self._ready = True
            log.info("BrowserPool ready (%d pages, Chromium %s)",
                     self._size, self._browser.version)
        except Exception as e:
            log.error("BrowserPool failed to start: %s", e)
            self._ready = False

    async def stop(self):
        if self._browser:
            await self._browser.close()
        if self._playwright:
            await self._playwright.stop()

    async def render(self, html: str) -> Optional[bytes]:
        if not self._ready or not PLAYWRIGHT_AVAILABLE:
            return None
        page: Page = await asyncio.wait_for(self._pages.get(), timeout=5)
        try:
            async def _do_render():
                await page.set_content(html, wait_until="domcontentloaded")
                card = await page.query_selector(".kb")
                if card:
                    return await card.screenshot(type="png")
                return await page.screenshot(type="png", full_page=True)

            return await asyncio.wait_for(_do_render(), timeout=PNG_TIMEOUT_SECS)
        except asyncio.TimeoutError:
            log.warning("PNG render timed out after %ss", PNG_TIMEOUT_SECS)
            try:
                await page.close()
                page = await self._browser.new_page(viewport={"width": 740, "height": 1200})
            except Exception:
                pass
            return None
        except Exception as e:
            log.error("PNG render error: %s", e)
            return None
        finally:
            await self._pages.put(page)

browser_pool: BrowserPool = BrowserPool()

# ---------------------------------------------------------------------------
#  DATABASE
# ---------------------------------------------------------------------------
DB_PATH = "albion_killboard_asia.db"

def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS tracked_entities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                discord_guild INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                entity_type TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                entity_name TEXT NOT NULL,
                added_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS seen_events (
                event_id TEXT PRIMARY KEY,
                seen_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_tracked_discord
                ON tracked_entities (discord_guild, entity_type, entity_id);
        """)
    log.info("Database initialised.")

def db_add_tracked(discord_guild, channel_id, entity_type, entity_id, entity_name):
    with sqlite3.connect(DB_PATH) as conn:
        if conn.execute(
            "SELECT 1 FROM tracked_entities WHERE discord_guild=? AND entity_type=? AND entity_id=?",
            (discord_guild, entity_type, entity_id)
        ).fetchone():
            return False
        count = conn.execute(
            "SELECT COUNT(*) FROM tracked_entities WHERE discord_guild=?", (discord_guild,)
        ).fetchone()[0]
        if count >= MAX_TRACKED_PER_GUILD:
            raise ValueError(f"Tracking limit ({MAX_TRACKED_PER_GUILD}) reached.")
        conn.execute(
            "INSERT INTO tracked_entities VALUES (NULL,?,?,?,?,?,?)",
            (discord_guild, channel_id, entity_type, entity_id, entity_name,
             datetime.now(timezone.utc).isoformat())
        )
    return True

def db_remove_tracked(discord_guild, entity_type, entity_name):
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            "DELETE FROM tracked_entities WHERE discord_guild=? AND entity_type=? AND LOWER(entity_name)=LOWER(?)",
            (discord_guild, entity_type, entity_name)
        )
    return cur.rowcount > 0

def db_get_all_tracked():
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT discord_guild,channel_id,entity_type,entity_id,entity_name FROM tracked_entities"
        ).fetchall()
    return [{"discord_guild": r[0], "channel_id": r[1], "entity_type": r[2],
             "entity_id": r[3], "entity_name": r[4]} for r in rows]

def db_list_tracked(discord_guild):
    with sqlite3.connect(DB_PATH) as conn:
        rows = conn.execute(
            "SELECT entity_type,entity_name,channel_id FROM tracked_entities WHERE discord_guild=?",
            (discord_guild,)
        ).fetchall()
    return [{"type": r[0], "name": r[1], "channel_id": r[2]} for r in rows]

def db_mark_seen(event_ids):
    if not event_ids:
        return
    now = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(DB_PATH) as conn:
        conn.executemany(
            "INSERT OR IGNORE INTO seen_events (event_id, seen_at) VALUES (?, ?)",
            [(eid, now) for eid in event_ids]
        )

def db_is_seen(event_id):
    with sqlite3.connect(DB_PATH) as conn:
        return conn.execute(
            "SELECT 1 FROM seen_events WHERE event_id=?", (event_id,)
        ).fetchone() is not None

# ---------------------------------------------------------------------------
#  API CLIENT
# ---------------------------------------------------------------------------
class AlbionAPI:
    def __init__(self, session: aiohttp.ClientSession):
        self.session = session

    async def _get(self, url, params=None):
        try:
            async with self.session.get(
                url, params=params, timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                if resp.status == 404:
                    return None
                resp.raise_for_status()
                return await resp.json(content_type=None)
        except asyncio.TimeoutError:
            log.warning("Timeout: %s", url)
        except aiohttp.ClientError as e:
            log.warning("HTTP error %s: %s", url, e)
        return None

    async def search_raw(self, query):
        return await self._get(f"{AO_API_BASE}/search", {"q": query})

    async def find_player(self, name):
        for query in [name, name.split()[0]]:
            data = await self.search_raw(query)
            if not data:
                continue
            players = data.get("players", [])
            for p in players:
                if p.get("Name", "").lower() == name.lower():
                    return p
            for p in players:
                if name.lower() in p.get("Name", "").lower():
                    return p
            if players:
                return players[0]
        return None

    async def find_guild(self, name):
        for query in [name, name.split()[0]]:
            data = await self.search_raw(query)
            if not data:
                continue
            guilds = data.get("guilds", [])
            for g in guilds:
                if g.get("Name", "").lower() == name.lower():
                    return g
            for g in guilds:
                if name.lower() in g.get("Name", "").lower():
                    return g
            if guilds:
                return guilds[0]
        return None

    async def get_player_info(self, pid):
        return await self._get(f"{AO_API_BASE}/players/{pid}")

    async def get_player_stats(self, pid):
        stats = await self._get(f"{AO_API_BASE}/players/{pid}/playerstatistics")
        info  = await self.get_player_info(pid)
        return stats, info

    async def get_player_kills(self, pid, limit=10, offset=0):
        data = await self._get(
            f"{AO_API_BASE}/players/{pid}/kills",
            {"limit": limit, "offset": offset}
        )
        if not isinstance(data, list):
            return []
        return [e for e in data if isinstance(e, dict) and e.get("EventId") is not None]

    async def get_player_deaths(self, pid, limit=10, offset=0):
        data = await self._get(
            f"{AO_API_BASE}/players/{pid}/deaths",
            {"limit": limit, "offset": offset}
        )
        if not isinstance(data, list):
            return []
        return [e for e in data if isinstance(e, dict) and e.get("EventId") is not None]

    async def get_guild_data(self, gid):
        return await self._get(f"{AO_API_BASE}/guilds/{gid}")

    async def get_guild_kills(self, gid, limit=20):
        data = await self._get(f"{AO_API_BASE}/guilds/{gid}/kills", {"limit": limit})
        if not isinstance(data, list):
            return []
        return [e for e in data if isinstance(e, dict) and e.get("EventId") is not None]

    async def get_guild_deaths(self, gid, limit=20):
        data = await self._get(f"{AO_API_BASE}/guilds/{gid}/deaths", {"limit": limit})
        if not isinstance(data, list):
            return []
        return [e for e in data if isinstance(e, dict) and e.get("EventId") is not None]

    async def get_guild_members(self, gid):
        data = await self._get(f"{AO_API_BASE}/guilds/{gid}/members")
        if not isinstance(data, list):
            return []
        return data

    async def get_recent_events(self, limit=51, offset=0):
        data = await self._get(f"{AO_API_BASE}/events", {"limit": limit, "offset": offset})
        if not isinstance(data, list):
            return []
        return [e for e in data if isinstance(e, dict) and e.get("EventId") is not None]

# ---------------------------------------------------------------------------
#  SEED HELPER — silently mark all current events as seen (no posting)
# ---------------------------------------------------------------------------
async def seed_entity(api: "AlbionAPI", entity: dict):
    """
    Fetch the current kill/death history for an entity and mark everything
    as seen WITHOUT posting. Called once when tracking starts so only
    future events get posted.
    """
    entity_type = entity["entity_type"]
    entity_id   = entity["entity_id"]
    entity_name = entity["entity_name"]

    try:
        if entity_type == "player":
            kills, deaths = await asyncio.gather(
                api.get_player_kills(entity_id, limit=20),
                api.get_player_deaths(entity_id, limit=20)
            )
            events = kills + deaths
        else:
            kills, deaths = await asyncio.gather(
                api.get_guild_kills(entity_id, limit=50),
                api.get_guild_deaths(entity_id, limit=50)
            )
            events = kills + deaths

        eids = [safe_event_id(ev) for ev in events]
        eids = [e for e in eids if e]
        db_mark_seen(eids)
        log.info("Seeded %d events for %s (%s) — none will be posted",
                 len(eids), entity_name, entity_type)
    except Exception as e:
        log.warning("Seed failed for %s: %s", entity_name, e)

# ---------------------------------------------------------------------------
#  STAT EXTRACTION
# ---------------------------------------------------------------------------
def extract_player_fame(stats_raw, player_info):
    result = {"KillFame": 0, "DeathFame": 0, "TotalFame": 0}
    if isinstance(player_info, dict):
        direct_map = {
            "KillFame":  ["KillFame", "killFame"],
            "DeathFame": ["DeathFame", "deathFame"],
            "TotalFame": ["TotalFame", "totalFame", "FameRanking"],
        }
        for key, aliases in direct_map.items():
            for alias in aliases:
                val = player_info.get(alias)
                if val is not None:
                    try:
                        result[key] = int(val); break
                    except (TypeError, ValueError):
                        pass

    if isinstance(stats_raw, list):
        stat_name_map = {
            "KillFame": "KillFame", "DeathFame": "DeathFame",
            "Total": "TotalFame",   "TotalFame": "TotalFame",
        }
        for entry in stats_raw:
            if not isinstance(entry, dict):
                continue
            stat   = entry.get("Statistic") or entry.get("statistic") or ""
            amount = entry.get("Amount") or entry.get("amount") or 0
            mapped = stat_name_map.get(stat)
            if mapped:
                try:
                    result[mapped] = max(result[mapped], int(amount))
                except (TypeError, ValueError):
                    pass
    elif isinstance(stats_raw, dict):
        for key in result:
            val = stats_raw.get(key) or stats_raw.get(key.lower()) or 0
            try:
                result[key] = max(result[key], int(val))
            except (TypeError, ValueError):
                pass
        lifetime = stats_raw.get("LifetimeStatistics") or {}
        if isinstance(lifetime, dict):
            lifetime_map = {
                "KillFame":  ["PvPFame", "KillFame"],
                "DeathFame": ["DeathFame"],
                "TotalFame": ["Total", "TotalFame"],
            }
            for key, aliases in lifetime_map.items():
                for alias in aliases:
                    val = lifetime.get(alias)
                    if val is not None:
                        try:
                            result[key] = max(result[key], int(val)); break
                        except (TypeError, ValueError):
                            pass

    if result["TotalFame"] == 0:
        result["TotalFame"] = result["KillFame"] + result["DeathFame"]
    return result

# ---------------------------------------------------------------------------
#  HELPERS
# ---------------------------------------------------------------------------
def item_icon_url(item_id, quality=1):
    if not item_id:
        return ""
    return f"{AO_RENDER_BASE}/{item_id}.png?quality={quality}"

def format_number(n):
    try:
        return f"{int(n):,}"
    except (TypeError, ValueError):
        return str(n)

def tier_label(item):
    tier    = item.get("Tier")
    enchant = item.get("EnchantmentLevel", 0)
    if tier is None:
        return ""
    label = f"T{tier}"
    if enchant and int(enchant) > 0:
        label += f".{enchant}"
    return label

def friendly_name(item_type):
    base  = item_type.split("@")[0]
    parts = base.split("_")
    clean = [p for p in parts if not p.startswith("LEVEL") and p not in ("ROYAL",)]
    return " ".join(p.capitalize() for p in clean)

def safe_event_id(ev):
    if not isinstance(ev, dict):
        return None
    eid = ev.get("EventId")
    return str(eid) if eid is not None else None

def get_zone_type(event):
    victim   = event.get("Victim") or {}
    location = event.get("Location") or victim.get("Location") or ""
    if "BLACK" in location.upper():
        return "⬛ Black Zone"
    if "RED" in location.upper():
        return "🔴 Red Zone"
    if "YELLOW" in location.upper():
        return "🟡 Yellow Zone"
    if "BLUE" in location.upper():
        return "🔵 Blue Zone"
    return "🌍 Unknown Zone"

# ---------------------------------------------------------------------------
#  HTML KILL CARD
# ---------------------------------------------------------------------------
def gear_slot_html(item, b64_map: dict, extra_style=""):
    if not item or not item.get("Type"):
        return f'<div class="gs empty" style="{extra_style}"></div>'
    t    = item["Type"]
    url  = item_icon_url(t, quality=item.get("Quality", 1))
    src  = b64_map.get(url) or url
    tier = tier_label(item)
    qty  = int(item.get("Count") or item.get("Amount") or item.get("Quantity") or 1)
    qty  = max(1, qty)
    qty_html  = f'<div class="qty">{qty}</div>'   if qty and int(qty) > 1 else ''
    tier_html = f'<div class="tier">{tier}</div>' if tier else ''
    return (f'<div class="gs" style="{extra_style}" title="{friendly_name(t)}">'
            f'<img src="{src}">'
            f'{qty_html}{tier_html}</div>')

def build_gear_block(equip, b64_map: dict):
    def get(key):
        return gear_slot_html(equip.get(key) if equip else None, b64_map)
    return f"""
    <div class="gear-custom">
        <div class="row row-1">{get("Head")}{get("Cape")}</div>
        <div class="row row-2">{get("MainHand")}{get("Armor")}{get("OffHand")}</div>
        <div class="row row-3">{get("Potion")}{get("Shoes")}</div>
        <div class="row row-4">{get("Mount")}</div>
    </div>"""

def build_loot_html(loot, b64_map: dict, price_map: dict = None):
    if not loot:
        return '<div class="inv-empty">No inventory</div>', 0

    price_map  = price_map or {}
    items_html = ""
    total_emv  = 0

    for item in loot:
        if not isinstance(item, dict):
            continue
        t   = item.get("Type", "")
        qty = int(item.get("Count") or item.get("Quantity") or item.get("Amount") or 1)
        qty = max(1, qty)
        url = item_icon_url(t) if t else ""
        src = b64_map.get(url) or url
        name = friendly_name(t) if t else "Unknown"

        cid        = _build_price_id(item)
        unit_price = price_map.get(cid, 0)
        line_value = unit_price * qty
        total_emv += line_value

        if unit_price > 0:
            price_html = f'<div class="emv">{format_silver(line_value)}</div>'
            tooltip    = f"{name} x{qty} — {format_silver(line_value)} silver"
        else:
            price_html = ""
            tooltip    = f"{name} x{qty}"

        items_html += (
            f'<div class="loot-slot" title="{tooltip}">'
            f'<img src="{src}">'
            f'<div class="qty">{qty}</div>'
            f'{price_html}'
            f'</div>'
        )
    return f'<div class="loot-grid">{items_html}</div>', total_emv


def _compute_gear_emv(equip: dict, price_map: dict) -> int:
    total = 0
    for slot_item in equip.values():
        if not isinstance(slot_item, dict) or not slot_item.get("Type"):
            continue
        cid    = _build_price_id(slot_item)
        price  = price_map.get(cid, 0)
        total += price
    return total


def build_kill_card_html(event: dict, b64_map: dict, price_map: dict = None) -> str:
    if not isinstance(event, dict):
        return "<html><body><h1>Invalid event</h1></body></html>"

    killer       = event.get("Killer") or {}
    victim       = event.get("Victim") or {}
    killer_name  = killer.get("Name", "Unknown")
    victim_name  = victim.get("Name", "Unknown")
    killer_guild = killer.get("GuildName", "") or ""
    victim_guild = victim.get("GuildName", "") or ""
    fame         = format_number(event.get("TotalVictimKillFame", 0))
    event_id     = event.get("EventId", "?")
    killer_ip    = int(killer.get("AverageItemPower", 0) or 0)
    victim_ip    = int(victim.get("AverageItemPower", 0) or 0)

    ts_raw = event.get("TimeStamp", "")
    try:
        ts     = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
        ts_str = ts.strftime("%d.%m.%Y %H:%M")
    except Exception:
        ts_str = ts_raw[:16] if ts_raw else "Unknown"

    killer_gear_html = build_gear_block(killer.get("Equipment") or {}, b64_map)
    victim_gear_html = build_gear_block(victim.get("Equipment") or {}, b64_map)

    price_map = price_map or {}

    loot_html, inv_emv = build_loot_html(
        victim.get("Inventory") or [], b64_map, price_map
    )
    victim_equip = victim.get("Equipment") or {}
    gear_emv     = _compute_gear_emv(victim_equip, price_map)
    total_emv    = inv_emv + gear_emv

    participants = event.get("Participants") or event.get("GroupMembers") or []
    assist_count = max(0, len(participants) - 1)
    assist_str   = f"(+{assist_count} assists)" if assist_count else ""

    skull_svg = ('<svg viewBox="0 0 24 24" width="26" height="26" fill="#ccc">'
                 '<path d="M12 2C7 2 3 6 3 11c0 3.2 1.7 6 4.2 7.6V21h9.6v-2.4'
                 'C19.3 17 21 14.2 21 11c0-5-4-9-9-9zm-2 14H8v-2h2v2zm6 0h-2v-2h2v2z"/></svg>')
    fame_star = ('<svg viewBox="0 0 24 24" width="14" height="14" fill="#ffc060">'
                 '<path d="M12 2l3 7h7l-5.5 4 2 7L12 16l-6.5 4 2-7L2 9h7z"/></svg>')

    killer_guild_html = f'<div class="gname">{killer_guild}</div>' if killer_guild else ''
    victim_guild_html = f'<div class="gname">{victim_guild}</div>' if victim_guild else ''
    assist_html       = f'<div class="assist-badge">{assist_str}</div>' if assist_str else ''

    if total_emv > 0:
        if gear_emv > 0 and inv_emv > 0:
            breakdown = (f' <span style="color:#888;font-size:11px;">'
                         f'(gear {format_silver(gear_emv)} + loot {format_silver(inv_emv)})</span>')
        elif gear_emv > 0:
            breakdown = ' <span style="color:#888;font-size:11px;">(gear only)</span>'
        else:
            breakdown = ''
        emv_html = (f'<div class="emv-total">💰 Est. Market Value: '
                    f'<span class="emv-num">{format_silver(total_emv)} silver</span>'
                    f'{breakdown}</div>')
    else:
        emv_html = ''

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Kill #{event_id}</title>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{background:#1a1a1a;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;color:#e0ddd5;display:flex;justify-content:center;padding:16px}}
.kb{{background:#2a2a2a;border-radius:6px;overflow:hidden;width:700px;font-size:13px;box-shadow:0 8px 32px rgba(0,0,0,.6)}}
.kb-header{{background:linear-gradient(135deg,#8b1c1c,#6b0f0f);padding:8px 14px;font-size:11px;font-weight:700;letter-spacing:.1em;color:#f0d0c0;display:flex;justify-content:space-between;align-items:center}}
.kb-header .server{{color:#c09080;font-weight:400}}
.top{{display:grid;grid-template-columns:1fr auto 1fr;align-items:start;padding:16px 18px 0;gap:10px}}
.top-side{{display:flex;flex-direction:column;gap:3px}}
.top-side.right{{text-align:right}}
.label{{font-size:10px;letter-spacing:.07em;color:#777;text-transform:uppercase;margin-bottom:2px}}
.pname{{font-size:15px;font-weight:700}}
.pname.killer{{color:#7ec87e}}
.pname.victim{{color:#e07070}}
.gname{{font-size:11px;color:#c8963c}}
.center{{display:flex;flex-direction:column;align-items:center;gap:4px}}
.skull-icon{{width:52px;height:52px;background:#3a3a3a;border-radius:50%;display:flex;align-items:center;justify-content:center;border:2px solid #555}}
.killed-label{{font-size:15px;font-weight:700}}
.killed-time{{font-size:10px;color:#888}}
.fame-row{{display:flex;align-items:center;gap:6px;margin:4px 0}}
.fame-num{{font-size:18px;font-weight:700;color:#ffd060}}
.ip-row{{display:flex;align-items:center;gap:8px;margin-bottom:6px}}
.ip-pill{{background:#1e1e1e;border-radius:20px;padding:3px 14px;font-size:13px;border:1px solid #3a3a3a}}
.ip-dot{{width:8px;height:8px;background:#cc3333;border-radius:50%}}
.assist-badge{{font-size:10px;color:#888}}
.sides{{display:grid;grid-template-columns:1fr 1fr;gap:1px;background:#1a1a1a;margin-top:12px}}
.side{{background:#242424;padding:12px}}
.side-header{{font-size:10px;color:#777;margin-bottom:8px}}
.gear-custom{{position:relative;width:240px;height:240px;display:flex;align-items:center;justify-content:center}}
.gear-custom .row{{position:absolute;display:flex;gap:8px}}
.row-1{{top:8px;right:20px}}
.row-2{{top:70px;left:45px}}
.row-3{{bottom:70px;left:45px}}
.row-4{{bottom:8px;right:20px}}
.gs{{width:54px;height:54px;background:#1e1e1e;border:1px solid #383838;border-radius:4px;display:flex;align-items:center;justify-content:center;position:relative;overflow:hidden}}
.gs img{{width:46px;height:46px;object-fit:contain;display:block}}
.gs .tier{{position:absolute;bottom:1px;right:2px;font-size:9px;color:#b0c0d0}}
.gs .qty{{position:absolute;top:1px;left:2px;font-size:9px;color:#e0c060}}
.gs.empty{{opacity:.12}}
.inv-section{{background:#202020;padding:12px 14px;border-top:1px solid #1a1a1a}}
.inv-header{{font-size:10px;color:#777;margin-bottom:7px}}
.loot-grid{{display:flex;flex-wrap:wrap;gap:3px}}
.loot-slot{{width:48px;height:48px;background:#1e1e1e;border:1px solid #383838;border-radius:4px;display:flex;align-items:center;justify-content:center;position:relative}}
.loot-slot img{{width:40px;height:40px;display:block;object-fit:contain}}
.loot-slot .qty{{position:absolute;bottom:1px;right:2px;font-size:9px;color:#e0c060}}
.loot-slot .emv{{position:absolute;top:1px;left:2px;font-size:8px;color:#6dffb0;font-weight:700;line-height:1;text-shadow:0 0 3px rgba(0,0,0,.9)}}
.emv-total{{margin-top:8px;font-size:12px;color:#aaa;display:flex;align-items:center;gap:6px;flex-wrap:wrap}}
.emv-num{{color:#6dffb0;font-weight:700;font-size:13px}}
.footer{{background:#1e1e1e;padding:6px 14px;display:flex;justify-content:space-between}}
.footer-left{{font-size:10px;color:#444}}
.footer-right{{font-size:10px;color:#555}}
</style>
</head>
<body>
<div class="kb">
  <div class="kb-header">
    <span>KILL EVENT #{event_id}</span>
    <span class="server">🌏 Albion Online — Asia Server</span>
  </div>
  <div class="top">
    <div class="top-side">
      <div class="label">Killer</div>
      <div class="pname killer">{killer_name}</div>
      {killer_guild_html}
    </div>
    <div class="center">
      <div class="skull-icon">{skull_svg}</div>
      <div class="killed-label">KILLED</div>
      <div class="killed-time">{ts_str}</div>
      <div class="fame-row">{fame_star}<div class="fame-num">{fame}</div></div>
      <div class="ip-row">
        <div class="ip-pill">{killer_ip:,} IP</div>
        <div class="ip-dot"></div>
        <div class="ip-pill">{victim_ip:,} IP</div>
      </div>
      {assist_html}
    </div>
    <div class="top-side right">
      <div class="label">Victim</div>
      <div class="pname victim">{victim_name}</div>
      {victim_guild_html}
    </div>
  </div>
  <div class="sides">
    <div class="side">
      <div class="side-header">⚔️ Killer's Gear</div>
      {killer_gear_html}
    </div>
    <div class="side">
      <div class="side-header">🛡️ Victim's Gear</div>
      {victim_gear_html}
    </div>
  </div>
  <div class="inv-section">
    <div class="inv-header">📦 Victim's Inventory</div>
    {loot_html}
    {emv_html}
  </div>
  <div class="footer">
    <span class="footer-left">Fame: {fame}  •  EMV: {format_silver(total_emv) if total_emv > 0 else "N/A"} silver</span>
    <span class="footer-right">Asia Server • {ts_str}</span>
  </div>
</div>
</body>
</html>"""

# ---------------------------------------------------------------------------
#  RENDER HELPER
# ---------------------------------------------------------------------------
async def render_event_png(event: dict) -> Optional[bytes]:
    session: aiohttp.ClientSession = bot.http_session
    images_task = prefetch_event_images(event, session)
    prices_task = fetch_event_prices(event, session)
    await asyncio.gather(images_task, prices_task)
    html = build_kill_card_html(event, _img_b64_cache, _price_cache)
    return await browser_pool.render(html)

# ---------------------------------------------------------------------------
#  PNG CACHE
# ---------------------------------------------------------------------------
_png_cache: dict[str, Optional[bytes]] = {}

async def get_event_png(event: dict) -> Optional[bytes]:
    eid = str(event.get("EventId", ""))
    if eid and eid in _png_cache:
        return _png_cache[eid]
    png = await render_event_png(event)
    if eid:
        _png_cache[eid] = png
        if len(_png_cache) > 200:
            oldest = next(iter(_png_cache))
            del _png_cache[oldest]
    return png

# ---------------------------------------------------------------------------
#  SEND KILL EVENT
# ---------------------------------------------------------------------------
async def send_kill_event(channel, event, perspective="kill", author_label=None):
    if not isinstance(event, dict):
        return
    event_id = event.get("EventId")
    if event_id is None:
        return
    try:
        embed = build_kill_summary_embed(event, perspective, author_label)
        png   = await get_event_png(event)
        if png:
            f = discord.File(io.BytesIO(png), filename=f"kill_{event_id}.png")
            embed.set_image(url=f"attachment://kill_{event_id}.png")
            await channel.send(embed=embed, file=f)
        else:
            await channel.send(embed=embed)
    except Exception as e:
        log.error("Failed to send kill event %s: %s", event_id, e)

# ---------------------------------------------------------------------------
#  EMBED BUILDERS
# ---------------------------------------------------------------------------
def build_kill_summary_embed(event, perspective="kill", author_label=None):
    color  = discord.Color.from_rgb(0, 200, 80) if perspective == "kill" else discord.Color.from_rgb(210, 50, 50)
    killer = event.get("Killer") or {}
    victim = event.get("Victim") or {}
    fame   = int(event.get("TotalVictimKillFame", 0))

    ts_raw = event.get("TimeStamp", "")
    try:
        ts     = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
        ts_str = f"<t:{int(ts.timestamp())}:R>"
    except Exception:
        ts_str = ts_raw[:16] if ts_raw else "?"

    icon  = "⚔️" if perspective == "kill" else "💀"
    embed = discord.Embed(
        title=f"{icon}  {killer.get('Name','Unknown')}  ›  {victim.get('Name','Unknown')}",
        description=(
            f"**Fame:** {format_number(fame)}   **When:** {ts_str}\n"
            f"**IP:** {int(killer.get('AverageItemPower',0) or 0):,} vs "
            f"{int(victim.get('AverageItemPower',0) or 0):,}   "
            f"**ID:** `{event.get('EventId','?')}`"
        ),
        color=color,
    )
    if author_label:
        embed.set_author(name=author_label)
    main_hand = (killer.get("Equipment") or {}).get("MainHand") or {}
    if main_hand.get("Type"):
        embed.set_thumbnail(url=item_icon_url(main_hand["Type"]))
    footer_parts = []
    if killer.get("GuildName"):
        footer_parts.append(f"⚔️ {killer['GuildName']}")
    if victim.get("GuildName"):
        footer_parts.append(f"🛡️ {victim['GuildName']}")
    footer_parts.append("🌏 Asia Server")
    embed.set_footer(text="  |  ".join(footer_parts))
    return embed

def build_event_text_summary(event, perspective="kill"):
    killer = event.get("Killer") or {}
    victim = event.get("Victim") or {}
    kname  = killer.get("Name", "Unknown")
    vname  = victim.get("Name", "Unknown")
    fame   = format_number(event.get("TotalVictimKillFame", 0))
    kip    = int(killer.get("AverageItemPower", 0) or 0)
    vip    = int(victim.get("AverageItemPower", 0) or 0)
    zone   = get_zone_type(event)
    killers_count = len(event.get("Participants") or event.get("GroupMembers") or []) or 1

    ts_raw = event.get("TimeStamp", "")
    try:
        ts     = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
        ts_str = f"<t:{int(ts.timestamp())}:R>"
    except Exception:
        ts_str = "?"

    if perspective == "kill":
        return (f"🟢 **Kill**\n**{kname}** killed **{vname}**\n"
                f"📍 {zone}\n⚔️ IP: {kip:,} vs {vip:,}\n"
                f"💰 Kill Fame: {fame}\n🕐 {ts_str}")
    else:
        return (f"🔴 **Death**\n**{vname}** was killed by **{kname}**\n"
                f"📍 {zone}\n💀 Killers: {killers_count}\n"
                f"⚔️ IP: {kip:,} vs {vip:,}\n💸 Lost Fame: {fame}\n🕐 {ts_str}")

# ---------------------------------------------------------------------------
#  INTERACTIVE VIEWS
# ---------------------------------------------------------------------------
class EventNavigatorView(discord.ui.View):
    def __init__(self, events, perspective, entity_name, timeout=180):
        super().__init__(timeout=timeout)
        self.events      = events
        self.perspective = perspective
        self.entity_name = entity_name
        self.index       = 0
        self._update_buttons()
        self._schedule_prerender(1)

    def _update_buttons(self):
        self.prev_btn.disabled  = (self.index == 0)
        self.next_btn.disabled  = (self.index >= len(self.events) - 1)
        self.counter_btn.label  = f"{self.index + 1} / {len(self.events)}"

    def _schedule_prerender(self, idx: int):
        if 0 <= idx < len(self.events):
            asyncio.create_task(get_event_png(self.events[idx]))

    async def _refresh(self, interaction: discord.Interaction):
        await interaction.response.defer()
        self._update_buttons()
        event = self.events[self.index]
        text  = build_event_text_summary(event, self.perspective)
        png   = await get_event_png(event)

        embed = discord.Embed(
            description=text,
            color=discord.Color.green() if self.perspective == "kill" else discord.Color.red()
        )
        embed.set_author(
            name=f"{'⚔️ Kills' if self.perspective == 'kill' else '💀 Deaths'} — {self.entity_name}"
        )

        if png:
            eid = event.get("EventId", "ev")
            f   = discord.File(io.BytesIO(png), filename=f"kill_{eid}.png")
            embed.set_image(url=f"attachment://kill_{eid}.png")
            await interaction.edit_original_response(embed=embed, view=self, attachments=[f])
        else:
            await interaction.edit_original_response(embed=embed, view=self, attachments=[])

        self._schedule_prerender(self.index + 1)
        self._schedule_prerender(self.index - 1)

    @discord.ui.button(label="◀ Prev", style=discord.ButtonStyle.secondary)
    async def prev_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.index = max(0, self.index - 1)
        await self._refresh(interaction)

    @discord.ui.button(label="1 / ?", style=discord.ButtonStyle.primary, disabled=True)
    async def counter_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()

    @discord.ui.button(label="Next ▶", style=discord.ButtonStyle.secondary)
    async def next_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.index = min(len(self.events) - 1, self.index + 1)
        await self._refresh(interaction)


class PlayerMenuView(discord.ui.View):
    def __init__(self, player, fame, kills, deaths, timeout=180):
        super().__init__(timeout=timeout)
        self.player = player
        self.fame   = fame
        self.kills  = kills
        self.deaths = deaths
        if kills:
            asyncio.create_task(get_event_png(kills[0]))
        if deaths:
            asyncio.create_task(get_event_png(deaths[0]))

    @discord.ui.select(
        placeholder="🔍 Select an action…",
        options=[
            discord.SelectOption(label="View Recent Kills",  value="kills",  emoji="⚔️",
                                 description="See the player's latest kills"),
            discord.SelectOption(label="View Recent Deaths", value="deaths", emoji="💀",
                                 description="See the player's latest deaths"),
        ]
    )
    async def select_action(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer(thinking=True)
        choice = select.values[0]
        name   = self.player.get("Name", "Unknown")
        events = self.kills  if choice == "kills" else self.deaths
        persp  = "kill"      if choice == "kills" else "death"

        if not events:
            await interaction.followup.send(
                f"ℹ️ No recent {'kills' if choice == 'kills' else 'deaths'} found for **{name}**.",
                ephemeral=True
            )
            return

        first = events[0]
        text  = build_event_text_summary(first, persp)
        png   = await get_event_png(first)
        nav   = EventNavigatorView(events, persp, name)
        nav._update_buttons()

        embed = discord.Embed(
            description=text,
            color=discord.Color.green() if persp == "kill" else discord.Color.red()
        )
        embed.set_author(name=f"{'⚔️ Kills' if persp == 'kill' else '💀 Deaths'} — {name}")

        if png:
            eid = first.get("EventId", "ev")
            f   = discord.File(io.BytesIO(png), filename=f"kill_{eid}.png")
            embed.set_image(url=f"attachment://kill_{eid}.png")
            await interaction.followup.send(embed=embed, view=nav, file=f)
        else:
            await interaction.followup.send(embed=embed, view=nav)


class GuildMenuView(discord.ui.View):
    def __init__(self, guild_info, kills, deaths, timeout=180):
        super().__init__(timeout=timeout)
        self.guild_info = guild_info
        self.kills      = kills
        self.deaths     = deaths
        if kills:
            asyncio.create_task(get_event_png(kills[0]))
        if deaths:
            asyncio.create_task(get_event_png(deaths[0]))

    @discord.ui.select(
        placeholder="🔍 Select an action…",
        options=[
            discord.SelectOption(label="View Recent Guild Kills",  value="kills",  emoji="⚔️",
                                 description="See the guild's latest kills"),
            discord.SelectOption(label="View Recent Guild Deaths", value="deaths", emoji="💀",
                                 description="See the guild's latest deaths"),
        ]
    )
    async def select_action(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer(thinking=True)
        choice = select.values[0]
        name   = self.guild_info.get("Name", "Unknown")
        events = self.kills if choice == "kills" else self.deaths
        persp  = "kill"     if choice == "kills" else "death"

        if not events:
            await interaction.followup.send(
                f"ℹ️ No recent {'kills' if choice == 'kills' else 'deaths'} found for **{name}**.",
                ephemeral=True
            )
            return

        first = events[0]
        text  = build_event_text_summary(first, persp)
        png   = await get_event_png(first)
        nav   = EventNavigatorView(events, persp, name)
        nav._update_buttons()

        embed = discord.Embed(
            description=text,
            color=discord.Color.green() if persp == "kill" else discord.Color.red()
        )
        embed.set_author(name=f"{'⚔️ Guild Kills' if persp == 'kill' else '💀 Guild Deaths'} — {name}")

        if png:
            eid = first.get("EventId", "ev")
            f   = discord.File(io.BytesIO(png), filename=f"kill_{eid}.png")
            embed.set_image(url=f"attachment://kill_{eid}.png")
            await interaction.followup.send(embed=embed, view=nav, file=f)
        else:
            await interaction.followup.send(embed=embed, view=nav)

# ---------------------------------------------------------------------------
#  PLAYER / GUILD EMBEDS
# ---------------------------------------------------------------------------
def build_player_embed(player_info, fame: dict):
    name  = player_info.get("Name", "Unknown")
    guild = player_info.get("GuildName") or "—"
    embed = discord.Embed(title=f"🏹 {name}", color=discord.Color.from_rgb(60, 120, 220))
    embed.add_field(name="Guild",          value=guild,                            inline=True)
    embed.add_field(name="🌐 Total Fame",  value=format_number(fame["TotalFame"]), inline=True)
    embed.add_field(name="\u200b",         value="\u200b",                         inline=True)
    embed.add_field(name="⚔️ Kill Fame",  value=format_number(fame["KillFame"]),  inline=True)
    embed.add_field(name="💀 Death Fame", value=format_number(fame["DeathFame"]), inline=True)
    embed.add_field(name="\u200b",         value="\u200b",                         inline=True)
    embed.set_footer(text="🌏 Asia Server  •  Use the dropdown below to view kills/deaths")
    return embed

def build_guild_embed(guild_info, kills):
    name       = guild_info.get("Name", "Unknown")
    alliance   = guild_info.get("AllianceName") or "—"
    members    = guild_info.get("MemberCount", 0)
    founded    = (guild_info.get("Founded") or "")[:10] or "?"
    leader     = guild_info.get("FounderName") or guild_info.get("MasterId") or "—"
    kill_fame  = sum(e.get("TotalVictimKillFame", 0) for e in kills)
    season_pts = guild_info.get("SeasonPoints") or guild_info.get("GvGSeasonPoints") or "—"
    embed = discord.Embed(title=f"🏰 {name}", color=discord.Color.gold())
    embed.add_field(name="🤝 Alliance",      value=alliance,                 inline=True)
    embed.add_field(name="👥 Members",       value=str(members),             inline=True)
    embed.add_field(name="👑 Leader",        value=str(leader),              inline=True)
    embed.add_field(name="📅 Founded",       value=founded,                  inline=True)
    embed.add_field(name="🏆 Season Points", value=str(season_pts),          inline=True)
    embed.add_field(name="⚔️ Recent Kills",  value=str(len(kills)),          inline=True)
    embed.add_field(name="💰 Kill Fame",     value=format_number(kill_fame), inline=True)
    embed.set_footer(text="🌏 Asia Server  •  Use the dropdown below to view kills/deaths")
    return embed

# ---------------------------------------------------------------------------
#  TRACKING LOOP
# ---------------------------------------------------------------------------
@tasks.loop(seconds=TRACKING_INTERVAL)
async def tracking_loop():
    tracked = db_get_all_tracked()
    if not tracked:
        return
    api: AlbionAPI = bot.albion_api

    for entity in tracked:
        channel = bot.get_channel(entity["channel_id"])
        if channel is None:
            continue
        try:
            if entity["entity_type"] == "player":
                kills, deaths = await asyncio.gather(
                    api.get_player_kills(entity["entity_id"],  limit=10),
                    api.get_player_deaths(entity["entity_id"], limit=10)
                )
                for ev in kills:
                    eid = safe_event_id(ev)
                    if not eid:
                        continue
                    if db_is_seen(eid):
                        continue
                    # Always mark seen first — prevents double-posting on error
                    db_mark_seen([eid])
                    if is_event_too_old(ev):
                        log.debug("Skipping old kill event %s for %s", eid, entity["entity_name"])
                        continue
                    await send_kill_event(channel, ev, "kill",
                                          f"🟢 New Kill — {entity['entity_name']}")

                for ev in deaths:
                    eid = safe_event_id(ev)
                    if not eid:
                        continue
                    if db_is_seen(eid):
                        continue
                    db_mark_seen([eid])
                    if is_event_too_old(ev):
                        log.debug("Skipping old death event %s for %s", eid, entity["entity_name"])
                        continue
                    await send_kill_event(channel, ev, "death",
                                          f"🔴 New Death — {entity['entity_name']}")

            elif entity["entity_type"] == "guild":
                kills, deaths = await asyncio.gather(
                    api.get_guild_kills(entity["entity_id"],  limit=20),
                    api.get_guild_deaths(entity["entity_id"], limit=20)
                )
                for ev in kills:
                    eid = safe_event_id(ev)
                    if not eid:
                        continue
                    if db_is_seen(eid):
                        continue
                    db_mark_seen([eid])
                    if is_event_too_old(ev):
                        log.debug("Skipping old guild kill %s for %s", eid, entity["entity_name"])
                        continue
                    await send_kill_event(channel, ev, "kill",
                                          f"🏰 Guild Kill — {entity['entity_name']}")

                for ev in deaths:
                    eid = safe_event_id(ev)
                    if not eid:
                        continue
                    if db_is_seen(eid):
                        continue
                    db_mark_seen([eid])
                    if is_event_too_old(ev):
                        log.debug("Skipping old guild death %s for %s", eid, entity["entity_name"])
                        continue
                    await send_kill_event(channel, ev, "death",
                                          f"🔴 Guild Death — {entity['entity_name']}")

        except Exception as exc:
            log.error("Tracking error for %s: %s", entity["entity_name"], exc, exc_info=True)

@tracking_loop.before_loop
async def before_tracking_loop():
    await bot.wait_until_ready()

# ---------------------------------------------------------------------------
#  BOT EVENTS
# ---------------------------------------------------------------------------
@bot.event
async def on_ready():
    global BOT_START_TIME
    BOT_START_TIME = datetime.now(timezone.utc)
    log.info("Logged in as %s (ID: %s) [ASIA SERVER]", bot.user, bot.user.id)
    log.info("BOT_START_TIME = %s  (events older than this will not be posted)",
             BOT_START_TIME.isoformat())

    bot.http_session = aiohttp.ClientSession(
        headers={"User-Agent": "AlbionKillboardBot-Asia/3.6"}
    )
    bot.albion_api = AlbionAPI(bot.http_session)
    await browser_pool.start()

    # Seed all already-tracked entities so their old history is silently ignored
    tracked = db_get_all_tracked()
    if tracked:
        log.info("Seeding %d tracked entities (marking existing events as seen)…", len(tracked))
        await asyncio.gather(*[seed_entity(bot.albion_api, e) for e in tracked])
        log.info("Seeding complete. Only new events will be posted from now on.")

    tracking_loop.start()
    log.info("Bot ready. Playwright=%s  Pool size=%d", PLAYWRIGHT_AVAILABLE, PAGE_POOL_SIZE)

@bot.event
async def on_command_error(ctx, error):
    if isinstance(error, commands.MissingRequiredArgument):
        await ctx.send(f"❌ Missing argument. Use `{COMMAND_PREFIX}help`.")
    elif isinstance(error, commands.CommandNotFound):
        pass
    else:
        log.error("Unhandled error in %s: %s", ctx.command, error, exc_info=True)
        await ctx.send(f"❌ Unexpected error: `{error}`")

# ---------------------------------------------------------------------------
#  COMMANDS
# ---------------------------------------------------------------------------
@bot.command(name="player")
async def cmd_player(ctx, *, player_name: str):
    async with ctx.typing():
        api    = bot.albion_api
        player = await api.find_player(player_name)
        if not player:
            await ctx.send(
                f"❌ Player **{player_name}** not found on the **Asia** server.\n"
                "• Names are case-sensitive.\n• The player must have logged in recently."
            )
            return

        pid = player["Id"]
        (stats_raw, player_info), kills, deaths = await asyncio.gather(
            api.get_player_stats(pid),
            api.get_player_kills(pid, limit=10),
            api.get_player_deaths(pid, limit=10)
        )

        fame = extract_player_fame(stats_raw, player_info)
        if not player_info:
            player_info = player
        if not player_info.get("GuildName") and player.get("GuildName"):
            player_info["GuildName"] = player["GuildName"]

        embed = build_player_embed(player_info, fame)
        view  = PlayerMenuView(player_info, fame, kills, deaths)
        await ctx.send(embed=embed, view=view)


@bot.command(name="guild")
async def cmd_guild(ctx, *, guild_name: str):
    async with ctx.typing():
        api   = bot.albion_api
        guild = await api.find_guild(guild_name)
        if not guild:
            await ctx.send(f"❌ Guild **{guild_name}** not found on the Asia server.")
            return

        gid = guild["Id"]
        guild_data, kills, deaths = await asyncio.gather(
            api.get_guild_data(gid),
            api.get_guild_kills(gid, limit=10),
            api.get_guild_deaths(gid, limit=10)
        )
        info  = guild_data or guild
        embed = build_guild_embed(info, kills)
        view  = GuildMenuView(info, kills, deaths)
        await ctx.send(embed=embed, view=view)


@bot.command(name="guildstats")
async def cmd_guildstats(ctx, *, guild_name: str):
    async with ctx.typing():
        api   = bot.albion_api
        guild = await api.find_guild(guild_name)
        if not guild:
            await ctx.send(f"❌ Guild **{guild_name}** not found on the Asia server.")
            return

        gid = guild["Id"]
        events, deaths = await asyncio.gather(
            api.get_guild_kills(gid, limit=50),
            api.get_guild_deaths(gid, limit=50)
        )

        if not events and not deaths:
            await ctx.send(f"ℹ️ No recent event data found for **{guild_name}**.")
            return

        kill_count:  dict[str, int]   = {}
        kill_fame:   dict[str, int]   = {}
        assist_dmg:  dict[str, float] = {}
        best_kill:   dict[str, int]   = {}
        death_count: dict[str, int]   = {}

        for ev in events:
            killer = (ev.get("Killer") or {})
            kname  = killer.get("Name", "Unknown")
            fame   = int(ev.get("TotalVictimKillFame", 0))
            kill_count[kname] = kill_count.get(kname, 0) + 1
            kill_fame[kname]  = kill_fame.get(kname, 0) + fame
            best_kill[kname]  = max(best_kill.get(kname, 0), fame)
            for p in (ev.get("Participants") or ev.get("GroupMembers") or []):
                if not isinstance(p, dict):
                    continue
                pname = p.get("Name", "Unknown")
                dmg   = float(p.get("DamageDone", 0))
                assist_dmg[pname] = assist_dmg.get(pname, 0) + dmg

        for ev in deaths:
            vname = (ev.get("Victim") or {}).get("Name", "Unknown")
            death_count[vname] = death_count.get(vname, 0) + 1

        def top_n(d: dict, n=5):
            return sorted(d.items(), key=lambda x: x[1], reverse=True)[:n]

        embed = discord.Embed(
            title=f"🏆 Guild Fight Summary — {guild.get('Name', guild_name)}",
            description=f"Based on {len(events)} kills and {len(deaths)} deaths.",
            color=discord.Color.orange()
        )
        if kill_count:
            embed.add_field(name="🔥 Top Killers",
                value="\n".join(f"`{i:02}.` **{n}** — {c} kill{'s' if c!=1 else ''}"
                                for i,(n,c) in enumerate(top_n(kill_count),1)), inline=False)
        if kill_fame:
            embed.add_field(name="💰 Highest Kill Fame",
                value="\n".join(f"`{i:02}.` **{n}** — {format_number(f)} fame"
                                for i,(n,f) in enumerate(top_n(kill_fame),1)), inline=False)
        if assist_dmg:
            embed.add_field(name="💥 Top Damage Dealers",
                value="\n".join(f"`{i:02}.` **{n}** — {dmg:,.0f}% total dmg"
                                for i,(n,dmg) in enumerate(top_n(assist_dmg),1)), inline=False)
        if death_count:
            embed.add_field(name="💀 Most Deaths",
                value="\n".join(f"`{i:02}.` **{n}** — {c} death{'s' if c!=1 else ''}"
                                for i,(n,c) in enumerate(top_n(death_count),1)), inline=False)
        if best_kill:
            embed.add_field(name="🎯 Highest Single Kill",
                value="\n".join(f"`{i:02}.` **{n}** — {format_number(f)} fame"
                                for i,(n,f) in enumerate(top_n(best_kill,3),1)), inline=False)

        embed.set_footer(text=f"🌏 Asia Server  •  {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}")
        await ctx.send(embed=embed)


@bot.command(name="topkills")
async def cmd_topkills(ctx):
    async with ctx.typing():
        events = await bot.albion_api.get_recent_events(limit=51)
        if not events:
            await ctx.send("❌ Could not fetch recent events.")
            return

        fame_map: dict[str, int] = {}
        kill_map: dict[str, int] = {}
        for ev in events:
            kn   = (ev.get("Killer") or {}).get("Name", "Unknown")
            fame = int(ev.get("TotalVictimKillFame", 0))
            fame_map[kn] = fame_map.get(kn, 0) + fame
            kill_map[kn] = kill_map.get(kn, 0) + 1

        top   = sorted(fame_map.items(), key=lambda x: x[1], reverse=True)[:10]
        embed = discord.Embed(title="🏆 Top Killers — Asia Server", color=discord.Color.orange())
        embed.description = "\n".join(
            f"`{i:02}.` **{n}** — {kill_map[n]} kill{'s' if kill_map[n]!=1 else ''}, "
            f"{format_number(f)} fame"
            for i,(n,f) in enumerate(top,1)
        )
        embed.set_footer(text=f"🌏 Asia Server  •  Based on last {len(events)} events")
        await ctx.send(embed=embed)


@bot.command(name="track")
@commands.has_permissions(manage_channels=True)
async def cmd_track(ctx, entity_type: str, *, entity_name: str):
    entity_type = entity_type.lower()
    if entity_type not in ("player", "guild"):
        await ctx.send("❌ Type must be `player` or `guild`.")
        return

    async with ctx.typing():
        api    = bot.albion_api
        entity = await (api.find_player(entity_name) if entity_type == "player"
                        else api.find_guild(entity_name))
        if not entity:
            await ctx.send(f"❌ {entity_type.title()} **{entity_name}** not found on Asia server.")
            return

        try:
            added = db_add_tracked(ctx.guild.id, ctx.channel.id, entity_type,
                                   entity["Id"], entity["Name"])
        except ValueError as e:
            await ctx.send(f"❌ {e}")
            return

        if not added:
            await ctx.send(f"ℹ️ **{entity['Name']}** is already being tracked.")
            return

        # Seed immediately so old history is never posted
        seed_entity_data = {
            "entity_type": entity_type,
            "entity_id":   entity["Id"],
            "entity_name": entity["Name"],
        }
        await ctx.send(
            f"✅ Now tracking **{entity['Name']}** ({entity_type}) in {ctx.channel.mention}.\n"
            f"⏳ Scanning existing events to prevent old kills from being posted…"
        )
        await seed_entity(api, seed_entity_data)
        await ctx.send(
            f"✔️ Done! Only **new** kills/deaths from this point forward will be posted. "
            f"Updates check every ~{TRACKING_INTERVAL}s. 🌏"
        )


@bot.command(name="untrack")
@commands.has_permissions(manage_channels=True)
async def cmd_untrack(ctx, entity_type: str, *, entity_name: str):
    entity_type = entity_type.lower()
    if entity_type not in ("player", "guild"):
        await ctx.send("❌ Type must be `player` or `guild`.")
        return
    removed = db_remove_tracked(ctx.guild.id, entity_type, entity_name)
    await ctx.send(f"✅ Stopped tracking **{entity_name}**." if removed
                   else f"❌ **{entity_name}** was not tracked as a {entity_type}.")


@bot.command(name="tracked")
async def cmd_tracked(ctx):
    items = db_list_tracked(ctx.guild.id)
    if not items:
        await ctx.send("ℹ️ Nothing is being tracked yet. Use `!track player|guild <name>`.")
        return
    embed   = discord.Embed(title="📋 Tracked Entities (Asia)", color=discord.Color.blue())
    players = [i for i in items if i["type"] == "player"]
    guilds  = [i for i in items if i["type"] == "guild"]
    if players:
        embed.add_field(name="Players",
            value="\n".join(f"• {p['name']} → <#{p['channel_id']}>" for p in players),
            inline=False)
    if guilds:
        embed.add_field(name="Guilds",
            value="\n".join(f"• {g['name']} → <#{g['channel_id']}>" for g in guilds),
            inline=False)
    await ctx.send(embed=embed)


@bot.command(name="help")
async def cmd_help(ctx):
    embed = discord.Embed(
        title="📖 Albion Killboard Bot — Asia Server",
        description=("Interactive killboard bot for Albion Online's **Asia** server.\n"
                     "Kill events display as **PNG images** with navigation buttons.\n"
                     "**Tracking only posts events that happen AFTER you run** `!track`."),
        color=discord.Color.blurple()
    )
    for name, desc in [
        ("!player <name>",            "Full stats + dropdown to browse kills & deaths"),
        ("!guild <name>",             "Guild stats + dropdown to browse events"),
        ("!guildstats <name>",        "Top killers, damage, deaths, best kill"),
        ("!topkills",                 "Top 10 killers on Asia server right now"),
        ("!track player|guild <name>","*(Mod only)* Auto-post kills — only NEW events"),
        ("!untrack player|guild <name>","*(Mod only)* Stop tracking"),
        ("!tracked",                  "List everything tracked in this server"),
        ("!emvcheck <event_id>",      "Debug: show per-item EMV breakdown"),
    ]:
        embed.add_field(name=f"`{name}`", value=desc, inline=False)
    embed.set_footer(text="🌏 Asia Server  •  Powered by the Albion Online public API")
    await ctx.send(embed=embed)


@bot.command(name="emvcheck")
async def cmd_emvcheck(ctx, event_id: str):
    """Debug: show per-item price breakdown for a kill event."""
    async with ctx.typing():
        api  = bot.albion_api
        data = await api._get(f"{AO_API_BASE}/events/{event_id}")
        if not data:
            await ctx.send(f"❌ Event `{event_id}` not found.")
            return

        victim    = data.get("Victim") or {}
        equip     = victim.get("Equipment") or {}
        inv       = victim.get("Inventory") or []
        price_map = await fetch_event_prices(data, bot.http_session)

        lines = ["**⚔️ Victim's Equipped Gear (counted in EMV):**"]
        total = 0

        for slot, slot_item in equip.items():
            if not isinstance(slot_item, dict) or not slot_item.get("Type"):
                continue
            cid   = _build_price_id(slot_item)
            price = price_map.get(cid, 0)
            total += price
            tag   = f"{format_silver(price)} silver" if price else "❓ no price data"
            lines.append(f"  `{slot}` {friendly_name(slot_item['Type'])} → **{tag}**")

        lines.append("\n**📦 Inventory:**")
        for item in inv:
            if not isinstance(item, dict) or not item.get("Type"):
                continue
            cid   = _build_price_id(item)
            qty   = int(item.get("Count") or item.get("Quantity") or item.get("Amount") or 1)
            price = price_map.get(cid, 0)
            line  = price * qty
            total += line
            if price:
                tag = f"{format_silver(price)} × {qty} = **{format_silver(line)}**"
            else:
                tag = "❓ no price data"
            lines.append(f"  `{cid}` (×{qty}) → {tag}")

        lines.append(f"\n💰 **Total EMV: {format_silver(total)} silver**")

        chunk = ""
        for line in lines:
            if len(chunk) + len(line) + 1 > 1900:
                await ctx.send(chunk)
                chunk = ""
            chunk += line + "\n"
        if chunk:
            await ctx.send(chunk)


def main():
    init_db()
    if not BOT_TOKEN:
        log.error("No token! Add DISCORD_TOKEN=your_token to your .env file.")
        raise SystemExit(1)
    if not PLAYWRIGHT_AVAILABLE:
        log.warning("Playwright not installed — kill cards will be embed-only.\n"
                    "pip install playwright && python -m playwright install chromium")
    bot.run(BOT_TOKEN)

if __name__ == "__main__":
    main()