"""每个 key 的限流和额度：RPM 用固定窗口，TPM 用令牌桶，两者在一个 Lua 脚本里一起判断、一起扣。

设计见 docs/decisions.md 第 4 步的几条决策。所有读-判-写都放在 Lua 里：Redis 整体原子地执行一个脚本，
并发请求不会在"读到额度"和"扣掉额度"之间插进来，所以不会超发。
"""

from dataclasses import dataclass

from llm_gate import redis_conn

WINDOW = 60  # 秒。RPM 的窗口长度；TPM 的令牌桶每 WINDOW 秒补满一整桶

# 令牌桶存在一个 Hash 里：tokens 是剩余令牌（可以是负数，表示欠账），ts 是上次结算到的时刻。
# 两个脚本都先按"距上次过了多久"补令牌（惰性补充），补满为止，再做各自的加减。

RESERVE = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local rpm_limit = tonumber(ARGV[3])
local capacity = tonumber(ARGV[4])
local cost = tonumber(ARGV[5])
local rate = capacity / window

-- RPM：本窗口再放一个会不会超；超了就要等到窗口结束
local rpm_wait = 0
local used = tonumber(redis.call('GET', KEYS[1]) or '0')
if used + 1 > rpm_limit then
  rpm_wait = window - (now % window)
end

-- TPM：先补令牌，再看够不够扣；不够就要等补到 cost 为止
local bucket = redis.call('HMGET', KEYS[2], 'tokens', 'ts')
local tokens = tonumber(bucket[1]) or capacity  -- 桶不存在（新 key 或闲置过期）就是满的
local last = tonumber(bucket[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - last) * rate)
local tpm_wait = 0
if tokens < cost then
  tpm_wait = (cost - tokens) / rate
end

-- 有一个不够就都不扣；Retry-After 取两个等待时间里较大的，向上取整到秒
if rpm_wait > 0 or tpm_wait > 0 then
  return {0, math.ceil(math.max(rpm_wait, tpm_wait)), rpm_wait > 0 and 1 or 0, tpm_wait > 0 and 1 or 0}
end

-- 两个都够：一起扣
if redis.call('INCR', KEYS[1]) == 1 then
  redis.call('EXPIRE', KEYS[1], window)  -- 只在窗口的第一个请求时设过期
end
tokens = tokens - cost
redis.call('HSET', KEYS[2], 'tokens', tostring(tokens), 'ts', tostring(now))
-- 桶闲置到补满以后就和不存在一样，让它过期；欠着账的桶要等更久才满，过期也相应推迟
redis.call('EXPIRE', KEYS[2], math.ceil((capacity - tokens) / rate) + 1)
return {1, 0, 0, 0}
"""

SETTLE = """
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local refund = tonumber(ARGV[4])  -- 预扣 − 实际收费：正数退回，负数补扣
local rate = capacity / window

local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(bucket[1]) or capacity
local last = tonumber(bucket[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - last) * rate)
-- 退回的令牌截在容量上；补扣不设下限，可以欠账
tokens = math.min(capacity, tokens + refund)
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('EXPIRE', KEYS[1], math.ceil((capacity - tokens) / rate) + 1)
return 1
"""


def rpm_key(key_id: int, now: float) -> str:
    return f"rl:rpm:{key_id}:{int(now // WINDOW)}"


def tpm_key(key_id: int) -> str:
    return f"rl:tpm:{key_id}"


@dataclass(frozen=True)
class Reservation:
    allowed: bool
    cost: int  # 实际预扣的令牌数：预估值截到容量（docs/decisions.md「TPM 预扣与结算」）
    retry_after: int  # 被拒时要等几秒；放行时是 0
    exceeded: list[str]  # 被拒时是哪个限额超了："rpm"、"tpm"，或者两个都有


async def reserve(key_id: int, rpm_limit: int, tpm_limit: int, estimated: int) -> Reservation:
    """RPM 检查加 TPM 预扣。Redis 出错时抛出 RedisError，由调用方决定怎么处理。"""
    if rpm_limit <= 0 or tpm_limit <= 0:
        # 额度为 0 的请求永远过不了，不能返回承诺"等一等就能成功"的 429
        raise ValueError(f"key {key_id} has non-positive limits: rpm={rpm_limit} tpm={tpm_limit}")
    now = redis_conn.now()
    cost = min(estimated, tpm_limit)
    allowed, retry_after, rpm_hit, tpm_hit = await redis_conn.client.eval(
        RESERVE, 2, rpm_key(key_id, now), tpm_key(key_id), now, WINDOW, rpm_limit, tpm_limit, cost
    )
    exceeded = [name for name, hit in (("rpm", rpm_hit), ("tpm", tpm_hit)) if hit]
    return Reservation(bool(allowed), cost, retry_after, exceeded)


async def settle(key_id: int, tpm_limit: int, cost: int, billed: int):
    """请求结束时按实际收费多退少补。Redis 出错时抛出 RedisError。"""
    await redis_conn.client.eval(SETTLE, 1, tpm_key(key_id), redis_conn.now(), WINDOW, tpm_limit, cost - billed)
