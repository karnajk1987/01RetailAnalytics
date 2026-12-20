from dataclasses import dataclass
from datetime import date
from enum import Enum
import re
from urllib.parse import urlsplit


class LoadType(str, Enum):
    APPEND = "APPEND"
    RELOAD = "RELOAD"


@dataclass(frozen=True)
class Batch:
    id: int
    date: date
    source: str

    @classmethod
    def from_widgets(cls, id, batch_date, source):
        source = source.strip().lower()
        if not re.fullmatch(r"[0-9]+", id) or not 1 <= int(id) < 2**63:
            raise ValueError("ID must be a positive BIGINT")
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", batch_date):
            raise ValueError("Use YYYY-MM-DD for date")
        if not re.fullmatch(r"[a-z][a-z0-9_-]*", source):
            raise ValueError("Use a valid source name, e.g. pos, pdi, edw")
        return cls(int(id), date.fromisoformat(batch_date), source)

    @property
    def run_id(self):
        return f"{self.id}|{self.date.isoformat()}|{self.source}"


def raw_abfss(path):
    """Convert the Azure HTTPS storage URL to the Spark ADLS URI."""
    url = urlsplit(path.strip())
    if url.query or url.fragment:
        raise ValueError("Use a storage path without query or credentials")
    if url.scheme == "https":
        match = re.fullmatch(r"([a-z0-9]+)\.(?:blob|dfs)\.core\.windows\.net",
                             url.netloc)
        parts = url.path.strip("/").split("/", 1)
        if not match or len(parts) != 2 or not re.fullmatch(r"[a-z0-9-]+", parts[0]):
            raise ValueError("Expected an Azure container and Raw folder")
        path = f"abfss://{parts[0]}@{match.group(1)}.dfs.core.windows.net/{parts[1]}"
    elif url.scheme == "abfss":
        if not re.fullmatch(r"[a-z0-9-]+@[a-z0-9]+\.dfs\.core\.windows\.net",
                            url.netloc) or not url.path.strip("/"):
            raise ValueError("Invalid ADLS URI")
        path = path.strip()
    else:
        raise ValueError("Use https:// or abfss://")
    return path.rstrip("/") + "/"


@dataclass(frozen=True)
class Settings:
    file_type: str
    catalog: str
    control_schema: str
    bronze_schema: str
    src_file_path: str

    @classmethod
    def from_widgets(cls, file_type, catalog, control_schema, bronze_schema,
                     src_file_path):
        if file_type.strip().upper() != "CSV":
            raise ValueError("Only CSV is supported")
        for name in (catalog, control_schema, bronze_schema):
            if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                raise ValueError("Invalid catalog or schema name")
        return cls("CSV", catalog, control_schema, bronze_schema,
                   raw_abfss(src_file_path))

    def source_root(self, source):
        return f"{self.src_file_path.rstrip('/')}/{source}/"

    def target(self, table_name):
        return f"{self.catalog}.{self.bronze_schema}.{table_name}"

    def control(self, table_name):
        return f"{self.catalog}.{self.control_schema}.{table_name}"


@dataclass(frozen=True)
class TableConfig:
    id: int
    source: str
    table_name: str
    raw_root: str
    target: str
    loaded: bool

    @property
    def raw_path(self):
        return f"{self.raw_root.rstrip('/')}/{self.table_name}/id={self.id}"


def choose_load(loaded, target_has_rows):
    return LoadType.RELOAD if loaded or target_has_rows else LoadType.APPEND
