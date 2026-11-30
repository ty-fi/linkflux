"""linkflux command line.

    python -m linkflux serve       run the web service (default)
    python -m linkflux sweep       process entries newer than the cursor, then exit
    python -m linkflux reprocess   re-extract every entry still in Miniflux (after filter changes)
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys

from . import db
from .config import Settings
from .ingest import CURSOR_KEY, apply_filter_changes, sweep
from .miniflux import MinifluxClient


async def _run_sweep(reset: bool) -> dict:
    settings = Settings.from_env()
    if not settings.sweep_enabled:
        raise SystemExit("MINIFLUX_URL and MINIFLUX_API_KEY are required")
    pool = await db.open_pool(settings.database_url)
    client = MinifluxClient(settings.miniflux_url, settings.miniflux_api_key)
    try:
        await db.migrate(pool)
        await apply_filter_changes(pool, settings)
        if reset:
            await db.set_state(pool, CURSOR_KEY, "0")
        result = await sweep(pool, client, settings)
        if reset:
            result["pruned_links"] = await db.prune_orphans(pool)
        result["expired"] = await db.prune_expired(pool, settings.retention_days)
        return result
    finally:
        await client.aclose()
        await pool.close()


def main(argv: list[str]) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    command = argv[0] if argv else "serve"
    if command == "serve":
        import uvicorn

        settings = Settings.from_env()
        uvicorn.run("linkflux.main:create_app", factory=True, host=settings.host, port=settings.port,
                    proxy_headers=True, forwarded_allow_ips="*")
    elif command in ("sweep", "reprocess"):
        print(json.dumps(asyncio.run(_run_sweep(reset=command == "reprocess"))))
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
