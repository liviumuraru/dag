# `dag-sdk` (Python SDK)

Thin zero-dependency Python client and async worker loop for `dag serve`.

## Usage

```python
import asyncio, json
from dag_sdk import run_worker, WorkerContext

async def handle(ctx: WorkerContext):
    # ctx.revoked is an asyncio.Event triggered immediately on 409 LeaseRevoked
    if ctx.revoked.is_set():
        return None
    return {
        "artifacts": [
            {"name": "result", "type": "json", "text": json.dumps({"ok": True})}
        ]
    }

asyncio.run(
    run_worker(
        base_url="http://127.0.0.1:7474",
        graph_id="g1",
        capabilities=["research", "code:py"],
        tier="standard",
        model="gemini-2.5-pro",
        handler=handle,
    )
)
```
