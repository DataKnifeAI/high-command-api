import os

from dotenv import load_dotenv

load_dotenv()


class Config:
    """Base configuration"""

    DEBUG = False
    TESTING = False

    # Database
    DATABASE_URL = os.getenv("DATABASE_URL", "")

    # API Settings
    API_TIMEOUT = 30
    SCRAPE_INTERVAL = 300  # 5 minutes

    # Hell Divers 2 API Endpoints (Community-maintained at api.helldivers2.dev)
    HELLDIVERS_API_BASE = os.getenv("HELLDIVERS_API_BASE", "NA")
    HELLDIVERS_API_CLIENT_NAME = os.getenv("HELLDIVERS_API_CLIENT_NAME", "NA")
    HELLDIVERS_API_CONTACT = os.getenv("HELLDIVERS_API_CONTACT", "NA")

    # Logging
    LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

    # Claude API (optional - legacy UI Anthropic proxy)
    CLAUDE_API_KEY = os.getenv("CLAUDE_API_KEY", "")

    # OpenRouter / OpenAI-compatible inference (preferred)
    OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY", "")
    OPENAI_BASE_URL = os.getenv("OPENAI_BASE_URL", "https://openrouter.ai/api/v1")
    HIGH_COMMAND_MODEL = os.getenv("HIGH_COMMAND_MODEL", "deepseek/deepseek-v4.1-flash-1214")
    HIGH_COMMAND_FALLBACK_MODEL = os.getenv(
        "HIGH_COMMAND_FALLBACK_MODEL", "qwen/qwen4-35b-a3b"
    )
    MCP_BASE_URL = os.getenv("MCP_BASE_URL", "http://localhost:8000")
    COMMAND_RATE_LIMIT = int(os.getenv("COMMAND_RATE_LIMIT", "8"))
    COMMAND_GLOBAL_RATE_LIMIT = int(os.getenv("COMMAND_GLOBAL_RATE_LIMIT", "40"))
    COMMAND_DAILY_BUDGET = int(os.getenv("COMMAND_DAILY_BUDGET", "400"))
    COMMAND_ALLOWED_ORIGINS = os.getenv(
        "COMMAND_ALLOWED_ORIGINS",
        "https://hc.dataknife.net,https://hc.dataknife.ai,"
        "http://localhost:3000,http://127.0.0.1:3000",
    )


class DevelopmentConfig(Config):
    """Development configuration"""

    DEBUG = True
    SCRAPE_INTERVAL = 60  # 1 minute for testing


class ProductionConfig(Config):
    """Production configuration"""

    DEBUG = False
    SCRAPE_INTERVAL = 300  # 5 minutes


class TestingConfig(Config):
    """Testing configuration"""

    TESTING = True
    DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://test:test@localhost:5432/test_db")
    SCRAPE_INTERVAL = 60


config = {
    "development": DevelopmentConfig,
    "production": ProductionConfig,
    "testing": TestingConfig,
    "default": DevelopmentConfig,
}
