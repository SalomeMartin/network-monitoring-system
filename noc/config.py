import os
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def local_path(name, default):
    value = os.getenv(name, default)
    return value if os.path.isabs(value) else os.path.join(BASE_DIR, value)

DATABASE_PATH = local_path("DATABASE_PATH", "outputs/noc.db")
KPI_FILE = local_path("KPI_FILE", "data/raw/kpi_5min.csv")
CELLS_FILE = local_path("CELLS_FILE", "data/raw/cells.csv")
MAINTENANCE_FILE = local_path("MAINTENANCE_FILE", "data/raw/maintenance.csv")
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "20000"))
WORKERS = max(2, int(os.getenv("WORKERS", "4")))
LATE_TOLERANCE_HOURS = int(os.getenv("LATE_TOLERANCE_HOURS", "2"))
SLEEPING_MIN_CONSECUTIVE_INTERVALS = int(os.getenv("SLEEPING_MIN_CONSECUTIVE_INTERVALS", "6"))
