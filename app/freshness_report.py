"""CLI wrapper: python -m app.freshness_report."""

from __future__ import annotations

from app.freshness import main

if __name__ == "__main__":
    raise SystemExit(main())
