"""Abstract base interface for database and sync-link collectors."""

from __future__ import annotations

from abc import ABC, abstractmethod

from core.models import Finding, InspectContext


class BaseCollector(ABC):
    """Unified plugin interface so Phase 3 engines (TiDB/Oracle/OGG/DTS) plug in cleanly."""

    @abstractmethod
    def collect(self, context: InspectContext) -> list[Finding]:
        """Collect findings and optionally enrich context state (snapshots, reconciliation)."""
