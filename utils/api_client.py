# ============================================================
# utils/api_client.py
# Thin wrapper around football-data.org v4 API.
# Handles auth, rate limiting, retries, and response parsing.
# ============================================================

import time
import json
import logging
import requests
from typing import Any, Dict, List, Optional
from datetime import date, timedelta

from config.settings import (
    API_BASE_URL,
    API_RATE_LIMIT_PAUSE,
    SECRET_SCOPE,
    SECRET_API_KEY,
    COMPETITIONS,
    SEASON,
)

logger = logging.getLogger(__name__)


class FootballApiClient:
    """
    Client for football-data.org v4 API.

    Usage:
        client = FootballApiClient(dbutils)
        matches = client.get_matches("PL", date_from="2026-05-01", date_to="2026-05-13")
    """

    def __init__(self, dbutils, max_retries: int = 3):
        self._api_key   = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_API_KEY)
        self._session   = requests.Session()
        self._session.headers.update({
            "X-Auth-Token": self._api_key,
            "Content-Type": "application/json",
        })
        self.max_retries = max_retries

    # ── Internal ──────────────────────────────────────────

    def _get(self, endpoint: str, params: Optional[Dict] = None) -> Dict[str, Any]:
        """
        Makes a GET request with retry + rate limit handling.
        Raises on non-recoverable errors.
        """
        url = f"{API_BASE_URL}/{endpoint.lstrip('/')}"

        for attempt in range(1, self.max_retries + 1):
            try:
                logger.info(f"[API] GET {url} params={params} (attempt {attempt})")
                resp = self._session.get(url, params=params, timeout=30)

                if resp.status_code == 429:
                    # Rate limited — back off and retry
                    wait = int(resp.headers.get("X-RequestCounter-Reset", 60))
                    logger.warning(f"[API] Rate limited. Waiting {wait}s...")
                    time.sleep(wait)
                    continue

                if resp.status_code == 200:
                    time.sleep(API_RATE_LIMIT_PAUSE)   # polite pause between calls
                    return resp.json()

                resp.raise_for_status()

            except requests.exceptions.ConnectionError as e:
                logger.warning(f"[API] Connection error on attempt {attempt}: {e}")
                if attempt < self.max_retries:
                    time.sleep(5 * attempt)
                else:
                    raise

        raise RuntimeError(f"[API] Failed after {self.max_retries} attempts: {url}")

    # ── Public endpoints ──────────────────────────────────

    def get_competitions(self) -> List[Dict]:
        """Returns list of available competitions."""
        data = self._get("/competitions")
        return data.get("competitions", [])

    def get_matches(
        self,
        competition_code: str,
        date_from: Optional[str] = None,   # "YYYY-MM-DD"
        date_to:   Optional[str] = None,
        season:    int           = SEASON,
        status:    Optional[str] = None,   # "FINISHED", "SCHEDULED", "LIVE"
    ) -> List[Dict]:
        """
        Fetches matches for a competition.

        Example:
            client.get_matches("PL", date_from="2026-05-01", date_to="2026-05-13")
        """
        params: Dict[str, Any] = {"season": season}
        if date_from: params["dateFrom"] = date_from
        if date_to:   params["dateTo"]   = date_to
        if status:    params["status"]   = status

        data = self._get(f"/competitions/{competition_code}/matches", params=params)
        matches = data.get("matches", [])

        # Attach competition metadata so we know the source later
        for m in matches:
            m["_competition_code"] = competition_code
            m["_competition_name"] = COMPETITIONS.get(competition_code, competition_code)

        logger.info(f"[API] Fetched {len(matches)} matches for {competition_code}")
        return matches

    def get_standings(self, competition_code: str, season: int = SEASON) -> List[Dict]:
        """
        Fetches league table / standings.
        Returns list of standing tables (some competitions have multiple groups).
        """
        data = self._get(
            f"/competitions/{competition_code}/standings",
            params={"season": season}
        )
        standings = data.get("standings", [])

        for table in standings:
            for row in table.get("table", []):
                row["_competition_code"] = competition_code
                row["_competition_name"] = COMPETITIONS.get(competition_code, competition_code)
                row["_stage"]            = table.get("stage")
                row["_type"]             = table.get("type")

        logger.info(f"[API] Fetched standings for {competition_code}")
        return standings

    def get_top_scorers(
        self,
        competition_code: str,
        season: int = SEASON,
        limit:  int = 50,
    ) -> List[Dict]:
        """Fetches top goalscorers for a competition."""
        data = self._get(
            f"/competitions/{competition_code}/scorers",
            params={"season": season, "limit": limit}
        )
        scorers = data.get("scorers", [])

        for s in scorers:
            s["_competition_code"] = competition_code
            s["_competition_name"] = COMPETITIONS.get(competition_code, competition_code)

        logger.info(f"[API] Fetched {len(scorers)} scorers for {competition_code}")
        return scorers

    def get_team(self, team_id: int) -> Dict:
        """Fetches full team details including squad."""
        return self._get(f"/teams/{team_id}")

    def get_match(self, match_id: int) -> Dict:
        """Fetches a single match with full detail (lineups, events, etc.)."""
        return self._get(f"/matches/{match_id}")


# ── Convenience: date range helpers ──────────────────────

def today_str()     -> str: return date.today().strftime("%Y-%m-%d")
def yesterday_str() -> str: return (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")

def lookback_date_str(days: int) -> str:
    return (date.today() - timedelta(days=days)).strftime("%Y-%m-%d")
