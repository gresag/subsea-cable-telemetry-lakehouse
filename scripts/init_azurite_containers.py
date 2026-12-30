import sys
import time
from pathlib import Path

from azure.core.exceptions import ResourceExistsError, ServiceRequestError
from azure.storage.blob import BlobServiceClient

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.storage_config import CONTAINERS, StorageConfig  # noqa: E402


def init_containers(max_retries: int = 10, retry_delay_sec: float = 2.0) -> None:
    cfg = StorageConfig.from_env()
    client = BlobServiceClient.from_connection_string(cfg.connection_string)

    for attempt in range(1, max_retries + 1):
        try:
            for container in CONTAINERS:
                try:
                    client.create_container(container)
                    print(f"[OK] Created container: {container}")
                except ResourceExistsError:
                    print(f"[OK] Container already exists: {container}")
            return
        except ServiceRequestError as exc:
            if attempt == max_retries:
                raise RuntimeError(
                    f"Could not connect to storage backend ({cfg.backend}) after {max_retries} attempts."
                ) from exc
            print(
                f"[WAIT] Storage not ready (attempt {attempt}/{max_retries}), retrying in {retry_delay_sec}s..."
            )
            time.sleep(retry_delay_sec)


if __name__ == "__main__":
    init_containers()
