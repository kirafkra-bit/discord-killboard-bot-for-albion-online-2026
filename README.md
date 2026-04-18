# ⚔️ Albion Online Killboard Discord Bot

A fully async Discord bot that tracks player and guild kill events from the **Albion Online public API** — no API key required.

---

## 📋 Features

| Command | Description |
|---|---|
| `!player <name>` | Player stats: kills, deaths, fame, K/D ratio |
| `!guild <name>` | Guild stats: recent kills, fame, member count |
| `!kill <event_id>` | Full kill report with gear and loot |
| `!recent <name>` | Player's latest kills & deaths (interleaved) |
| `!track player\|guild <name>` | Enable auto-tracking in the current channel |
| `!untrack player\|guild <name>` | Disable auto-tracking |
| `!tracked` | List everything tracked in this server |
| `!topkills` | Leaderboard from recent global events |
| `!help` | Show all commands |

---

## 🚀 Setup

### 1. Prerequisites

- Python **3.11+**
- A Discord account and a server where you have admin rights

### 2. Create a Discord Bot

1. Go to <https://discord.com/developers/applications>
2. Click **New Application** → give it a name
3. In the left sidebar, click **Bot**
4. Click **Reset Token** and copy it — you'll need it below
5. Enable **MESSAGE CONTENT INTENT** under *Privileged Gateway Intents*
6. Go to **OAuth2 → URL Generator**
   - Scopes: `bot`
   - Bot Permissions: `Send Messages`, `Embed Links`, `Read Message History`
7. Copy the generated URL and open it to invite the bot to your server

### 3. Install Dependencies

```bash
# Create and activate a virtual environment (recommended)
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate

pip install -r requirements.txt
```

### 4. Set Your Bot Token

**Option A – Environment variable (recommended)**

```bash
export DISCORD_TOKEN="your_token_here"   # Linux/macOS
set DISCORD_TOKEN=your_token_here        # Windows CMD
$env:DISCORD_TOKEN="your_token_here"     # Windows PowerShell
```

**Option B – Edit bot.py directly**

Open `bot.py` and change line:

```python
BOT_TOKEN: str = os.getenv("DISCORD_TOKEN", "YOUR_BOT_TOKEN_HERE")
```

to:

```python
BOT_TOKEN: str = "your_actual_token_here"
```

### 5. Run the Bot

```bash
python bot.py
```

You should see:

```
[INFO] Logged in as YourBotName#1234 (ID: ...)
[INFO] Tracking loop started (interval: 60s)
```

---

## 🛠️ Configuration

Edit the constants at the top of `bot.py`:

| Constant | Default | Description |
|---|---|---|
| `TRACKING_INTERVAL` | `60` | Seconds between auto-track polls |
| `MAX_RECENT_EVENTS` | `5` | Events shown per `!recent` call |
| `MAX_TRACKED_PER_GUILD` | `20` | Max tracked entities per Discord server |

---

## 🗄️ Data Storage

The bot uses a local **SQLite** database (`albion_killboard.db`, auto-created) with two tables:

- `tracked_entities` — which players/guilds each server is watching, and which channel to post updates to
- `seen_events` — cache of already-posted event IDs to prevent duplicate posts (pruned after 7 days)

No external database required.

---

## 🌐 APIs Used

| API | Purpose |
|---|---|
| `gameinfo.albiononline.com/api/gameinfo` | Player/guild stats, kill events |
| `render.albiononline.com/v1/item` | Item icons used in embed thumbnails |

Both are **free and public** — no API key needed.

---

## 🔒 Permissions

- `!track` and `!untrack` require the **Manage Channels** Discord permission.
- All other commands are available to everyone.

---

## 🐛 Troubleshooting

| Problem | Fix |
|---|---|
| Bot doesn't respond | Check `MESSAGE CONTENT INTENT` is enabled in the developer portal |
| Player not found | Albion names are case-sensitive in the API; try the exact in-game name |
| Auto-track not posting | Ensure the bot has `Send Messages` + `Embed Links` in the target channel |
| Database errors | Delete `albion_killboard.db` to reset (loses all tracking data) |

---

## 📝 License

MIT — do whatever you like with it.
