import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

CONTAINERS = ("bronze", "silver", "gold", "quarantine")


@dataclass(frozen=True)
class StorageConfig:
    backend: str
    account_name: str
    account_key: str
    blob_endpoint: str | None

    @classmethod
    def from_env(cls) -> "StorageConfig":
        backend = os.getenv("STORAGE_BACKEND", "azurite").strip().lower()
        if backend == "azurite":
            return cls(
                backend="azurite",
                account_name=os.getenv("AZURITE_ACCOUNT_NAME", "devstoreaccount1"),
                account_key=os.getenv(
                    "AZURITE_ACCOUNT_KEY",
                    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
                ),
                blob_endpoint=os.getenv(
                    "AZURITE_BLOB_ENDPOINT", "http://localhost:10000/devstoreaccount1"
                ),
            )
        if backend == "azure":
            account_name = os.environ["AZURE_STORAGE_ACCOUNT"]
            account_key = os.environ["AZURE_STORAGE_KEY"]
            return cls(
                backend="azure",
                account_name=account_name,
                account_key=account_key,
                blob_endpoint=f"https://{account_name}.blob.core.windows.net",
            )
        raise ValueError(
            f"Unsupported STORAGE_BACKEND: {backend}. Use 'azurite' or 'azure'."
        )

    @property
    def connection_string(self) -> str:
        if self.backend == "azurite":
            return (
                "DefaultEndpointsProtocol=http;"
                f"AccountName={self.account_name};"
                f"AccountKey={self.account_key};"
                f"BlobEndpoint={self.blob_endpoint};"
            )
        return (
            "DefaultEndpointsProtocol=https;"
            f"AccountName={self.account_name};"
            f"AccountKey={self.account_key};"
            "EndpointSuffix=core.windows.net;"
        )

    def get_table_uri(self, container: str, table_path: str = "") -> str:
        if container not in CONTAINERS:
            raise ValueError(
                f"Unknown container '{container}'. Expected one of {CONTAINERS}."
            )
        clean_path = table_path.lstrip("/")
        if self.backend == "azurite":
            base = f"wasbs://{container}@{self.account_name}.blob.core.windows.net"
        else:
            base = f"abfss://{container}@{self.account_name}.dfs.core.windows.net"
        return f"{base}/{clean_path}" if clean_path else base

    def spark_hadoop_conf(self) -> dict[str, str]:
        if self.backend == "azurite":
            return {
                f"fs.azure.account.key.{self.account_name}.blob.core.windows.net": self.account_key,
                "fs.azure.storage.emulator.account.name": self.account_name,
                "fs.wasbs.impl": "org.apache.hadoop.fs.azure.NativeAzureFileSystem",
            }
        return {
            f"fs.azure.account.key.{self.account_name}.dfs.core.windows.net": self.account_key,
            "fs.abfss.impl": "org.apache.hadoop.fs.azurebfs.SecureAzureBlobFileSystem",
        }
