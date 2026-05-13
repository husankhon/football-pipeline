# ============================================================
# config/settings.py
# ============================================================

# ── Databricks Secret Scope ───────────────────────────────
# Only needed for the API key now — no storage credentials
SECRET_SCOPE   = "kv-football-scope"
SECRET_API_KEY = "football-api-key"

# ── API ───────────────────────────────────────────────────
API_BASE_URL         = "https://api.football-data.org/v4"
API_RATE_LIMIT_PAUSE = 6    # seconds between calls (free tier = 10 req/min)

COMPETITIONS = {
    "PL":  "Premier League",
    "PD":  "La Liga",
    "SA":  "Serie A",
    "BL1": "Bundesliga",
    "FL1": "Ligue 1",
    "CL":  "Champions League",
}

SEASON             = 2024
MATCH_LOOKBACK_DAYS = 3
