from pydantic import BaseModel
from pydantic_settings import BaseSettings, SettingsConfigDict


class Upstream(BaseModel):
    name: str  # 日志、熔断和账本里用来认出这个上游
    base_url: str
    api_key: str
    model: str  # 转发时把请求里的 model 改写成这个


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")

    # 逻辑模型名 → 按顺序尝试的上游，在 .env 里写成 JSON（docs/decisions.md「客户端的 model 怎么对应上游」）
    routes: dict[str, list[Upstream]]
    # 超时（秒），见 docs/decisions.md「超时」：连接要快速失败好换备用；读超时是两块数据之间最长等多久；
    # 总预算到了就不再发起新的尝试，但不掐断已经开始的响应
    connect_timeout: float = 3.0
    read_timeout: float = 60.0
    total_budget: float = 90.0
    # 同一个上游两次尝试之间大约等多久（秒），实际等待在它的 0.5～1.5 倍之间随机
    retry_backoff: float = 0.5
    database_url: str = "postgresql://llm_gate:llm_gate@127.0.0.1:5432/llm_gate"
    redis_url: str = "redis://127.0.0.1:6379/0"
    # Redis 的连接和读写超时（秒）。Redis 挂了时拒绝请求，所以要快速失败（docs/decisions.md）
    redis_timeout: float = 0.2
    # api_keys 里 rpm_limit / tpm_limit 为 NULL 的 key 用这两个默认额度
    default_rpm_limit: int = 60
    default_tpm_limit: int = 100_000


settings = Settings()
