"""Runtime configuration - everything comes from environment variables."""
import os

# Primary catalog. In the three-site lab this points at HAProxy, which always
# routes to the current Patroni leader.
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://safenest:safenest@localhost:15432/safenest")

# Optional services. When unset (or unreachable) SafeNest falls back to PostgreSQL.
MONGO_URI = os.getenv("MONGO_URI", "")            # e.g. mongodb://localhost:27017
MONGO_DB = os.getenv("MONGO_DB", "safenest")
NEO4J_URI = os.getenv("NEO4J_URI", "")            # e.g. bolt://localhost:7687
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "safenest-neo4j")

# Direct (non-HAProxy) connections, used by tests/dashboard to look at each site.
# Site codes are the values of storage_node.site: LHR (Lahore), KHI (Karachi), CLD (cloud).
SITES = ("LHR", "KHI", "CLD")
SITE_DSNS = {
    "LHR": os.getenv("SITE_A_DSN", ""),   # Lahore   (Patroni member)
    "KHI": os.getenv("SITE_B_DSN", ""),   # Karachi  (Patroni member)
    "CLD": os.getenv("SITE_C_DSN", ""),   # Cloud    (logical replica)
}
PATRONI_URLS = {
    "LHR": os.getenv("PATRONI_A_URL", ""),   # http://localhost:8008
    "KHI": os.getenv("PATRONI_B_URL", ""),   # http://localhost:8009
}

# "The random seed equals the group number" (section 3.1)
GROUP_NUMBER = int(os.getenv("GROUP_NUMBER", "1"))

# Retention in days (section 9)
RETENTION_DAYS = {"full": 90, "incremental": 30, "log": 14}

# Late-record threshold for telemetry (received_time - event_time)
LATE_SECONDS = int(os.getenv("LATE_SECONDS", "300"))

# Connection pools: restores get their own pool so ingest can never starve them
INGEST_POOL_SIZE = int(os.getenv("INGEST_POOL_SIZE", "16"))
RESTORE_POOL_SIZE = int(os.getenv("RESTORE_POOL_SIZE", "12"))
