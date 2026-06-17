from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # WebSocket source
    ws_url: str = Field("wss://ws-feed.exchange.coinbase.com", alias="WS_URL")
    # Comma-separated in env: WS_PRODUCTS=BTC-USD,ETH-USD,SOL-USD
    ws_products_raw: str = Field("BTC-USD,ETH-USD,SOL-USD", alias="WS_PRODUCTS")

    # Kafka
    kafka_broker: str = Field("localhost:9092", alias="KAFKA_BROKER")
    kafka_topic_trades: str = Field("trades", alias="KAFKA_TOPIC_TRADES")

    # Observability
    metrics_port: int = Field(8000, alias="METRICS_PORT")

    # Reconnect behaviour
    backoff_initial: float = 1.0
    backoff_max: float = 60.0
    backoff_multiplier: float = 2.0

    @property
    def ws_products(self) -> list[str]:
        return [p.strip() for p in self.ws_products_raw.split(",") if p.strip()]

    @classmethod
    def from_env(cls) -> "Settings":
        return cls()


settings = Settings.from_env()
