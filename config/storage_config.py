import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

CONTAINERS = ("bronze", "silver", "gold", "quarantine")
LOCAL_LAKEHOUSE_DIR = Path(__file__).resolve().parents[1] / "lakehouse_data"


@dataclass(frozen=True)
class StorageConfig:
    backend: str
    account_name: str
    account_key: str
    blob_endpoint: str | None

    @classmethod
    def from_env(cls) -> "StorageConfig":
        backend = os.getenv("STORAGE_BACKEND", "local").strip().lower()
        return cls(
            backend=backend,
            account_name=os.getenv("AZURITE_ACCOUNT_NAME", "devstoreaccount1"),
            account_key=os.getenv(
                "AZURITE_ACCOUNT_KEY",
                "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
            ),
            blob_endpoint=os.getenv(
                "AZURITE_BLOB_ENDPOINT", "http://localhost:10000/devstoreaccount1"
            ),
        )

    @property
    def connection_string(self) -> str:
        return (
            "DefaultEndpointsProtocol=http;"
            f"AccountName={self.account_name};"
            f"AccountKey={self.account_key};"
            f"BlobEndpoint={self.blob_endpoint};"
        )

    def get_table_uri(self, container: str, table_path: str = "") -> str:
        clean_path = table_path.lstrip("/")
        if self.backend == "azure":
            base = f"abfss://{container}@{self.account_name}.dfs.core.windows.net"
            return f"{base}/{clean_path}" if clean_path else base
        target = (
            LOCAL_LAKEHOUSE_DIR / container / clean_path
            if clean_path
            else LOCAL_LAKEHOUSE_DIR / container
        )
        target.mkdir(parents=True, exist_ok=True)
        return str(target)

    def spark_hadoop_conf(self) -> dict[str, str]:
        if self.backend == "azure":
            return {
                f"fs.azure.account.key.{self.account_name}.dfs.core.windows.net": self.account_key,
                "fs.abfss.impl": "org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem",
            }
        return {}
