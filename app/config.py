from dataclasses import dataclass
import os


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    person_topic: str = os.getenv("PERSON_TOPIC", "person.events")
    invoice_topic: str = os.getenv("INVOICE_TOPIC", "invoice.events")

    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "de_project")
    postgres_user: str = os.getenv("POSTGRES_USER", "de_user")
    postgres_password: str = os.getenv("POSTGRES_PASSWORD", "de_password")

    minio_endpoint: str = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    minio_access_key: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    minio_secret_key: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    datalake_bucket: str = os.getenv("DATALAKE_BUCKET", "datalake")

    warehouse_path: str = os.getenv("WAREHOUSE_PATH", "/warehouse/analytics.duckdb")

    @property
    def sqlalchemy_url(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


settings = Settings()
