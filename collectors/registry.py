"""Unified plugin registry dispatching engine collectors and sync-link collectors."""

from __future__ import annotations

from collectors.base import BaseCollector
from collectors.direct_mysql import DirectMySQLCollector, DirectFetcher
from collectors.oracle_collector import OracleCollector
from collectors.prom_mysql import PrometheusClient, PromMySQLCollector
from collectors.rds_mysql_collector import RDSMySQLCollector
from collectors.sync_links_collector import SyncLinksCollector
from collectors.tidb_collector import TiDBCollector
from core.models import InspectContext


def build_collectors(
    context: InspectContext,
    *,
    skip_direct: bool = False,
    prom_client: PrometheusClient | None = None,
    direct_mysql_fetcher: DirectFetcher | None = None,
    include_sync_links: bool = True,
) -> list[BaseCollector]:
    """Instantiate only the collectors needed for the engines present in target_instances."""
    engines = {inst.engine for inst in context.target_instances}
    collectors: list[BaseCollector] = []

    if "mysql" in engines:
        collectors.append(PromMySQLCollector(client=prom_client))
        if not skip_direct:
            collectors.append(DirectMySQLCollector(fetcher=direct_mysql_fetcher))

    if "tidb" in engines:
        collectors.append(TiDBCollector(prom_client=prom_client, skip_direct=skip_direct))

    if "oracle" in engines:
        collectors.append(OracleCollector(prom_client=prom_client, skip_direct=skip_direct))

    if "rds_mysql" in engines:
        collectors.append(
            RDSMySQLCollector(
                prom_client=prom_client,
                fetcher=direct_mysql_fetcher,
                skip_direct=skip_direct,
            )
        )

    if include_sync_links and any(lnk.type != "mysql_repl" for lnk in context.sync_links):
        collectors.append(SyncLinksCollector(prom_client=prom_client))

    return collectors
