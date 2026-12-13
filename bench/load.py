"""闭环压测：concurrency 个 worker 各自循环发流式请求，持续 duration 秒，最后打印一行 JSON 汇总。

直连假上游（对照组）：
  uv run python bench/load.py --url http://127.0.0.1:9000/chat/completions --model fake-bench -c 100
经过网关：
  uv run python bench/load.py --url http://127.0.0.1:8000/v1/chat/completions --model bench --key <网关 key> -c 100 --pid <网关进程号>

传了 --pid 就每 0.5 秒采样这个进程的 CPU、内存和打开的文件描述符数，汇总里报峰值。
"""

import argparse
import asyncio
import json
import subprocess
import time

import httpx


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    values = sorted(values)
    return round(values[min(len(values) - 1, int(len(values) * p))] * 1000, 1)  # 毫秒


async def one_request(client: httpx.AsyncClient, url: str, body: dict, headers: dict) -> dict:
    """发一个流式请求。ttft 是收到第一个内容块的时间；必须读到 [DONE] 才算成功。"""
    start = time.perf_counter()
    ttft = None
    try:
        async with client.stream("POST", url, json=body, headers=headers) as resp:
            if resp.status_code != 200:
                await resp.aread()
                return {"ok": False, "error": f"status {resp.status_code}"}
            async for line in resp.aiter_lines():
                if line == "data: [DONE]":
                    return {"ok": True, "ttft": ttft, "total": time.perf_counter() - start}
                if line.startswith("data: "):
                    chunk = json.loads(line.removeprefix("data: "))
                    if "error" in chunk:
                        return {"ok": False, "error": "error event"}
                    if ttft is None and chunk.get("choices"):
                        ttft = time.perf_counter() - start
        return {"ok": False, "error": "stream ended without [DONE]"}
    except httpx.HTTPError as e:
        return {"ok": False, "error": type(e).__name__}


async def worker(client, url, body, headers, deadline, results):
    while time.perf_counter() < deadline:
        results.append(await one_request(client, url, body, headers))


async def sample(pid: int, stop: asyncio.Event, samples: list):
    """用 ps 和 lsof 采样进程资源。lsof 慢，每 4 次采一次。"""
    n = 0
    while not stop.is_set():
        out = subprocess.run(["ps", "-o", "%cpu=,rss=", "-p", str(pid)], capture_output=True, text=True).stdout.split()
        s = {"cpu": float(out[0]), "rss_mb": int(out[1]) / 1024}
        if n % 4 == 0:
            lsof = subprocess.run(["lsof", "-p", str(pid)], capture_output=True, text=True).stdout
            s["fds"] = lsof.count("\n") - 1
        samples.append(s)
        n += 1
        await asyncio.sleep(0.5)


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--model", required=True)
    ap.add_argument("--key", default="")
    ap.add_argument("-c", "--concurrency", type=int, default=10)
    ap.add_argument("-d", "--duration", type=float, default=15)
    ap.add_argument("--warmup", type=float, default=3, help="预热秒数，期间完成的请求不计入")
    ap.add_argument("--pid", type=int)
    args = ap.parse_args()

    body = {"model": args.model, "stream": True, "max_tokens": 50,
            "messages": [{"role": "user", "content": "hi"}]}
    headers = {"Authorization": f"Bearer {args.key}"} if args.key else {}
    # 压测端自己不能成为瓶颈：连接数不设上限，超时给足
    limits = httpx.Limits(max_connections=None, max_keepalive_connections=None)
    async with httpx.AsyncClient(limits=limits, timeout=60) as client:
        warm: list = []
        deadline = time.perf_counter() + args.warmup
        await asyncio.gather(*(worker(client, args.url, body, headers, deadline, warm) for _ in range(args.concurrency)))

        results: list = []
        samples: list = []
        stop = asyncio.Event()
        sampler = asyncio.create_task(sample(args.pid, stop, samples)) if args.pid else None
        start = time.perf_counter()
        deadline = start + args.duration
        await asyncio.gather(*(worker(client, args.url, body, headers, deadline, results) for _ in range(args.concurrency)))
        elapsed = time.perf_counter() - start
        stop.set()
        if sampler:
            await sampler

    ok = [r for r in results if r["ok"]]
    errors: dict[str, int] = {}
    for r in results:
        if not r["ok"]:
            errors[r["error"]] = errors.get(r["error"], 0) + 1
    summary = {
        "concurrency": args.concurrency,
        "requests": len(results),
        "ok_per_s": round(len(ok) / elapsed, 1),
        "success_rate": round(len(ok) / len(results), 4) if results else None,
        "ttft_ms": {p: percentile([r["ttft"] for r in ok], q) for p, q in (("p50", .5), ("p95", .95), ("p99", .99))},
        "total_ms": {p: percentile([r["total"] for r in ok], q) for p, q in (("p50", .5), ("p95", .95), ("p99", .99))},
        "errors": errors,
    }
    if samples:
        summary["peak"] = {
            "cpu_pct": max(s["cpu"] for s in samples),
            "rss_mb": round(max(s["rss_mb"] for s in samples), 1),
            "fds": max(s.get("fds", 0) for s in samples),
        }
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    asyncio.run(main())
