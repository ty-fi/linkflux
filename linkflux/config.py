from __future__ import annotations

import os
from dataclasses import dataclass, field


def _str(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name, "").strip()
    return value or default


def _int(name: str, default: int) -> int:
    value = _str(name)
    return int(value) if value else default


def _bool(name: str, default: bool) -> bool:
    value = _str(name)
    if value is None:
        return default
    return value.lower() in ("1", "true", "yes", "on")


def _list(name: str) -> tuple[str, ...]:
    value = _str(name, "") or ""
    return tuple(item.strip().lower() for item in value.split(",") if item.strip())


@dataclass(frozen=True)
class Settings:
    database_url: str
    miniflux_url: str | None = None
    miniflux_api_key: str | None = None
    webhook_secret: str | None = None
    sweep_interval_minutes: int = 10
    sweep_batch_size: int = 100
    exclude_self_links: bool = True
    include_entry_url: bool = True
    retention_days: int = 30
    fetch_previews: bool = True
    preview_batch_size: int = 50
    preview_concurrency: int = 4
    blocked_domains: tuple[str, ...] = field(default_factory=tuple)
    block_retailers: bool = True
    preview_proxy: str | None = None
    proxy_images: bool = True
    cors_origins: tuple[str, ...] = field(default_factory=tuple)
    host: str = "0.0.0.0"
    port: int = 8000

    @property
    def filter_signature(self) -> str:
        """Changes whenever anything that decides which links are kept changes."""
        from .extract import FILTER_VERSION

        return "|".join(str(x) for x in (
            FILTER_VERSION, ",".join(sorted(self.blocked_domains)), self.block_retailers,
            self.exclude_self_links, self.include_entry_url,
        ))

    @property
    def sweep_enabled(self) -> bool:
        return bool(self.miniflux_url and self.miniflux_api_key)

    @classmethod
    def from_env(cls) -> "Settings":
        database_url = _str("DATABASE_URL")
        if not database_url:
            raise RuntimeError("DATABASE_URL is required")
        return cls(
            database_url=database_url,
            miniflux_url=(_str("MINIFLUX_URL") or "").rstrip("/") or None,
            miniflux_api_key=_str("MINIFLUX_API_KEY"),
            webhook_secret=_str("WEBHOOK_SECRET"),
            sweep_interval_minutes=_int("SWEEP_INTERVAL_MINUTES", 10),
            sweep_batch_size=_int("SWEEP_BATCH_SIZE", 100),
            exclude_self_links=_bool("EXCLUDE_SELF_LINKS", True),
            include_entry_url=_bool("INCLUDE_ENTRY_URL", True),
            retention_days=_int("RETENTION_DAYS", 30),
            fetch_previews=_bool("FETCH_PREVIEWS", True),
            preview_batch_size=_int("PREVIEW_BATCH_SIZE", 50),
            preview_concurrency=_int("PREVIEW_CONCURRENCY", 4),
            blocked_domains=_list("BLOCKED_DOMAINS"),
            block_retailers=_bool("BLOCK_RETAILERS", True),
            preview_proxy=_str("PREVIEW_PROXY"),
            proxy_images=_bool("PROXY_IMAGES", True),
            cors_origins=tuple(o for o in (_str("CORS_ORIGINS", "") or "").split(",") if o.strip()),
            host=_str("HOST", "0.0.0.0") or "0.0.0.0",
            port=_int("PORT", 8000),
        )
