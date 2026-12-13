"""PostgreSQL：网关 key 和每次请求的账。设计见 docs/decisions.md。"""

import hashlib
import secrets
import uuid

import asyncpg

SCHEMA = """
CREATE TABLE IF NOT EXISTS api_keys (
    id         serial PRIMARY KEY,
    name       text NOT NULL,
    key_hash   text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 每个 key 的额度，NULL 时用 Settings 里的默认值（docs/decisions.md「额度存在哪里」）。
-- 单独 ALTER 而不是写进上面的 CREATE：已经建好的表也能补上这两列
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS rpm_limit integer;
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS tpm_limit integer;

CREATE TABLE IF NOT EXISTS usage_records (
    id                uuid PRIMARY KEY,
    api_key_id        integer NOT NULL REFERENCES api_keys(id),
    model             text NOT NULL,
    stream            boolean NOT NULL,
    status            text NOT NULL CHECK (status IN ('pending', 'succeeded', 'cancelled', 'failed')),
    estimated_tokens  integer NOT NULL,
    prompt_tokens     integer,
    completion_tokens integer,
    billed_tokens     integer,
    created_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz
);

-- 实际服务请求的上游（"上游名/模型"，全部失败时为 NULL）和一共试了几次（docs/decisions.md「账本记录重试和备用」）
ALTER TABLE usage_records ADD COLUMN IF NOT EXISTS served_model text;
ALTER TABLE usage_records ADD COLUMN IF NOT EXISTS attempts integer;
"""

pool: asyncpg.Pool | None = None


async def connect(database_url: str):
    global pool
    pool = await asyncpg.create_pool(database_url)
    await pool.execute(SCHEMA)


async def close():
    await pool.close()


def hash_key(key: str) -> str:
    # key 是随机生成的高熵串，用不加盐的 SHA-256 就够，而且能按哈希值直接查
    return hashlib.sha256(key.encode()).hexdigest()


def new_key() -> str:
    return "sk-gate-" + secrets.token_urlsafe(32)


async def find_key(key: str) -> asyncpg.Record | None:
    """按 key 查出 id 和额度（rpm_limit、tpm_limit 可能是 NULL）。鉴权本来就要查这张表，额度顺带取出来。"""
    return await pool.fetchrow(
        "SELECT id, rpm_limit, tpm_limit FROM api_keys WHERE key_hash = $1", hash_key(key)
    )


async def insert_pending(record_id: uuid.UUID, api_key_id: int, model: str, stream: bool, estimated_tokens: int):
    await pool.execute(
        "INSERT INTO usage_records (id, api_key_id, model, stream, status, estimated_tokens)"
        " VALUES ($1, $2, $3, $4, 'pending', $5)",
        record_id, api_key_id, model, stream, estimated_tokens,
    )


async def settle(record_id: uuid.UUID, status: str, billed_tokens: int,
                 prompt_tokens: int | None, completion_tokens: int | None,
                 served_model: str | None, attempts: int):
    await pool.execute(
        "UPDATE usage_records SET status = $2, billed_tokens = $3, prompt_tokens = $4,"
        " completion_tokens = $5, served_model = $6, attempts = $7, finished_at = now() WHERE id = $1",
        record_id, status, billed_tokens, prompt_tokens, completion_tokens, served_model, attempts,
    )
