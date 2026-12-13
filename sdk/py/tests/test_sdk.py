import asyncio
import socket
import subprocess
import tempfile
import unittest
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "sdk" / "py"))

from dag_sdk import DagClient, WorkerContext, run_worker


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class TestPythonSDK(unittest.TestCase):
    def test_run_worker_revoked_event_and_completion(self) -> None:
        asyncio.run(self._run_async())

    async def _run_async(self) -> None:
        with tempfile.TemporaryDirectory(prefix="dag-py-sdk-") as tmp:
            port = free_port()
            addr = f"127.0.0.1:{port}"
            base_url = f"http://{addr}"
            proc = subprocess.Popen(
                [str(ROOT / "dag"), "serve", "--data-dir", tmp, "--addr", addr, "--ui=false"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            try:
                client = DagClient(base_url=base_url)
                for _ in range(40):
                    try:
                        client.list_graphs()
                        break
                    except Exception:
                        await asyncio.sleep(0.05)

                client.apply_plan(
                    "g-py",
                    {
                        "title": "Py SDK Test",
                        "nodes": [
                            {
                                "id": "py-task",
                                "kind": "generic",
                                "goal": "test asyncio.Event revocation",
                                "outputs": [{"name": "out", "type": "text"}],
                            }
                        ],
                    },
                )

                revoked_triggered = False

                async def handler(ctx: WorkerContext):
                    nonlocal revoked_triggered
                    if ctx.claim["attempt"] == 1:
                        snap = client.get_graph("g-py")
                        contract = dict(ctx.claim["contract"])
                        contract["goal"] = "mutated goal"
                        client.mutate(
                            "g-py",
                            snap["graph"]["version"],
                            [{"op": "EDIT_CONTRACT", "node_id": "py-task", "contract": contract}],
                        )
                        try:
                            await asyncio.wait_for(ctx.revoked.wait(), timeout=4.0)
                            revoked_triggered = True
                        except asyncio.TimeoutError:
                            pass
                        return None
                    return {"artifacts": [{"name": "out", "type": "text", "text": "py-sdk-ok"}]}

                done = await run_worker(
                    base_url=base_url,
                    graph_id="g-py",
                    worker_id="py-test-w1",
                    capabilities=[],
                    tier="standard",
                    model="py-test-model",
                    ttl_sec=3,
                    poll_wait_sec=2,
                    max_tasks=1,
                    handler=handler,
                )
                self.assertTrue(revoked_triggered, "expected asyncio.Event revoked to fire on 409 LeaseRevoked")
                self.assertEqual(done, 1)
                snap = client.get_graph("g-py")
                self.assertEqual(snap["nodes"][0]["state"], "DONE")
            finally:
                proc.terminate()
                proc.wait(timeout=3)


if __name__ == "__main__":
    unittest.main()
