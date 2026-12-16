import logging
import threading
import time
from typing import Optional, Union

import requests

from src.config import Config

logger = logging.getLogger(__name__)


class HellDivers2Scraper:
    """Scraper for Hell Divers 2 game data via community API (api.helldivers2.dev)

    Rate limiting: 5 requests per 10 seconds (2.0 seconds between requests enforced)
    """

    def __init__(self, timeout: int = 30, base_url: Optional[str] = None):
        self.timeout = timeout
        # Use provided URL or config URL
        self.base_url = base_url or Config.HELLDIVERS_API_BASE

        # Rate limiting: delay between requests (2 seconds for 5 requests in 10 seconds)
        self.request_delay = 2.0
        # Initialize to current time to allow first request immediately
        self.last_request_time = time.time()
        # Thread lock for rate limiting (scraper is safe for concurrent access)
        self._rate_limit_lock = threading.Lock()

        # Get headers from config, use "NA" if not configured
        client_name = (
            Config.HELLDIVERS_API_CLIENT_NAME
            if Config.HELLDIVERS_API_CLIENT_NAME != "NA"
            else "HighCommand"
        )
        contact = (
            Config.HELLDIVERS_API_CONTACT
            if Config.HELLDIVERS_API_CONTACT != "NA"
            else "admin@example.com"
        )

        self.session = requests.Session()
        self.session.headers.update(
            {
                "User-Agent": "High-Command API/1.0",
                "X-Super-Client": client_name,
                "X-Super-Contact": contact,
            }
        )
        logger.info(f"HellDivers2Scraper initialized with base_url: {self.base_url}")

    def _rate_limit(self):
        """Enforce rate limiting between requests (thread-safe)"""
        with self._rate_limit_lock:
            elapsed = time.time() - self.last_request_time
            if elapsed < self.request_delay:
                delay = self.request_delay - elapsed
                logger.debug(f"Rate limiting: sleeping for {delay:.2f}s")
                time.sleep(delay)
            self.last_request_time = time.time()

    def _fetch_with_backoff(
        self, url: str, max_retries: int = 5
    ) -> Optional[Union[dict, list[dict]]]:
        """Fetch URL with exponential backoff on 429 errors

        Rate limiting is applied once before the first request.
        Exponential backoff handles retry delays independently.

        Returns either a dict or list depending on the endpoint.
        """
        # Apply rate limiting once before first request attempt
        self._rate_limit()

        for attempt in range(max_retries):
            try:
                response = self.session.get(url, timeout=self.timeout)
                response.raise_for_status()
                return response.json()
            except requests.HTTPError as e:
                if e.response.status_code == 429:
                    if attempt < max_retries - 1:
                        # Exponential backoff: 5s, 10s, 20s, 40s, 80s
                        # Aligns with API's 10-second rate limit window
                        backoff_delay = (2**attempt) * 5
                        logger.warning(
                            f"Rate limited (429). Attempt {attempt + 1}/{max_retries}. "
                            f"Backing off for {backoff_delay}s before retry..."
                        )
                        time.sleep(backoff_delay)
                    else:
                        logger.error(f"Rate limited after {max_retries} attempts: {e}")
                        return None
                else:
                    logger.error(f"HTTP error {e.response.status_code}: {e}")
                    return None
            except requests.RequestException as e:
                logger.error(f"Request failed: {e}")
                return None
        return None

    def get_war_status(self) -> Optional[dict]:
        """Fetch current war status"""
        result = self._fetch_with_backoff(f"{self.base_url}/war")
        if result is None:
            return None
        if isinstance(result, dict):
            return result
        logger.warning(f"Expected dict from war status endpoint, got {type(result).__name__}")
        return None

    def get_campaign_info(self) -> Optional[list[dict]]:
        """Fetch active campaigns information"""
        result = self._fetch_with_backoff(f"{self.base_url}/campaigns")
        if result is None:
            return None
        if not isinstance(result, list):
            logger.warning(f"Expected list from campaigns endpoint, got {type(result).__name__}")
            return None
        return result

    def get_assignments(self) -> Optional[list[dict]]:
        """Fetch current assignments (Major Orders)"""
        result = self._fetch_with_backoff(f"{self.base_url}/assignments")
        if result is None:
            return None
        if not isinstance(result, list):
            logger.warning(f"Expected list from assignments endpoint, got {type(result).__name__}")
            return None
        return result

    def get_dispatches(self) -> Optional[list[dict]]:
        """Fetch news dispatches and announcements"""
        result = self._fetch_with_backoff(f"{self.base_url}/dispatches")
        if result is None:
            return None
        if not isinstance(result, list):
            logger.warning(f"Expected list from dispatches endpoint, got {type(result).__name__}")
            return None
        return result

    def get_planets(self) -> Optional[list[dict]]:
        """Fetch all planets information"""
        result = self._fetch_with_backoff(f"{self.base_url}/planets")
        if result is None:
            return None
        if not isinstance(result, list):
            logger.warning(f"Expected list from planets endpoint, got {type(result).__name__}")
            return None
        return result

    def get_planet_status(self, planet_index: int) -> Optional[dict]:
        """Fetch status of a specific planet"""
        result = self._fetch_with_backoff(f"{self.base_url}/planets/{planet_index}")
        if result is None:
            return None
        if isinstance(result, dict):
            return result
        logger.warning(f"Expected dict from planet status endpoint, got {type(result).__name__}")
        return None

    def get_statistics(self) -> Optional[dict]:
        """Fetch global game statistics (part of war status)"""
        try:
            # Statistics are included in war status, return the statistics subset
            war_data = self.get_war_status()
            if war_data and isinstance(war_data, dict) and "statistics" in war_data:
                return war_data["statistics"]
            return None
        except requests.RequestException as e:
            logger.error(f"Failed to fetch statistics: {e}")
            return None

    def get_planet_events(self) -> Optional[list[dict]]:
        """Fetch planet events"""
        result = self._fetch_with_backoff(f"{self.base_url}/planet-events")
        if result is None:
            return None
        if not isinstance(result, list):
            logger.warning(
                f"Expected list from planet-events endpoint, got {type(result).__name__}"
            )
            return None
        return result

    def get_factions(self) -> Optional[list[dict]]:
        """Fetch all factions (from war data)"""
        try:
            war_data = self.get_war_status()
            if war_data and "factions" in war_data:
                return war_data["factions"]
            return None
        except requests.RequestException as e:
            logger.error(f"Failed to fetch factions: {e}")
            return None

    def get_biomes(self) -> Optional[list[dict]]:
        """Fetch all biomes from planets data"""
        try:
            planets = self.get_planets()
            if not planets:
                return None
            # Extract unique biomes from planets
            biomes = {}
            for planet in planets:
                if "biome" in planet:
                    biome_name = planet["biome"].get("name")
                    if biome_name and biome_name not in biomes:
                        biomes[biome_name] = planet["biome"]
            return list(biomes.values()) if biomes else None
        except requests.RequestException as e:
            logger.error(f"Failed to fetch biomes: {e}")
            return None

    def close(self):
        """Close the session"""
        self.session.close()
