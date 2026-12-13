"""生成一个网关 key：uv run python -m llm_gate.keys <名字>

明文只在这里打印一次，数据库里只存哈希。
"""

import asyncio
import sys

import asyncpg

from llm_gate import db
from llm_gate.config import settings


async def create(name: str) -> str:
    conn = await asyncpg.connect(settings.database_url)
    try:
        await conn.execute(db.SCHEMA)
        key = db.new_key()
        await conn.execute("INSERT INTO api_keys (name, key_hash) VALUES ($1, $2)", name, db.hash_key(key))
        return key
    finally:
        await conn.close()


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("用法：uv run python -m llm_gate.keys <名字>")
    print(asyncio.run(create(sys.argv[1])))
