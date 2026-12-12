from __future__ import annotations

import asyncio
import json
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List, Optional


class LeaseRevokedError(Exception):
    def __init__(self, message: str, lease_id: Optional[str] = None) -> None:
        super().__init__(message)
        self.lease_id = lease_id


class ConflictError(Exception):
    def __init__(self, message: str, current_version: int = 0, missing_events: Optional[List[Any]] = None) -> None:
        super().__init__(message)
        self.current_version = current_version
        self.missing_events = missing_events or []


class BlockedBySpecError(Exception):
    pass


class DagClient:
    """Zero-dependency HTTP client for the local dag serve daemon."""

    def __init__(self, base_url: str = "http://127.0.0.1:7474", token: Optional[str] = None) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token

    def _headers(self, content_type: Optional[str] = None) -> Dict[str, str]:
        h: Dict[str, str] = {}
        if content_type:
            h["Content-Type"] = content_type
        if self.token:
            h["Authorization"] = f"Bearer {self.token}"
        return h

    def _request(self, method: str, path: str, body: Any = None, timeout: float = 60.0) -> Any:
        data = None
        ct = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            ct = "application/json"
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=self._headers(ct),
            method=method,
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                if resp.status == 204:
                    return None
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", errors="replace")
            try:
                parsed = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                parsed = {"error": raw}
            msg = parsed.get("error") or parsed.get("message") or f"HTTP {exc.code}"
            if parsed.get("code") == "LEASE_REVOKED":
                raise LeaseRevokedError(msg, parsed.get("lease_id")) from exc
            if exc.code == 409:
                raise ConflictError(msg, parsed.get("current_version", 0), parsed.get("missing_events")) from exc
            raise RuntimeError(msg) from exc

    def list_graphs(self) -> List[Dict[str, Any]]:
        res = self._request("GET", "/v1/graphs")
        return (res or {}).get("graphs", [])

    def get_graph(self, graph_id: str) -> Dict[str, Any]:
        return self._request("GET", f"/v1/graphs/{urllib.parse.quote(graph_id, safe='')}")

    def apply_plan(self, graph_id: str, plan: Dict[str, Any], repo_root: str = "") -> Dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/graphs/{urllib.parse.quote(graph_id, safe='')}/plan",
            {"repo_root": repo_root, "plan": plan},
        )

    def mutate(
        self,
        graph_id: str,
        expected_version: int,
        operations: List[Dict[str, Any]],
        on_active: str = "PREEMPT",
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/graphs/{urllib.parse.quote(graph_id, safe='')}/mutate",
            {
                "expected_version": expected_version,
                "on_active": on_active,
                "operations": operations,
            },
        )

    def register_worker(self, worker: Dict[str, Any]) -> Dict[str, Any]:
        return self._request("POST", "/v1/workers/register", worker)

    def claim(self, payload: Dict[str, Any], wait_sec: int = 0) -> Optional[Dict[str, Any]]:
        qs = f"?wait={wait_sec}s" if wait_sec > 0 else ""
        return self._request("POST", f"/v1/leases/claim{qs}", payload, timeout=max(30.0, wait_sec + 15.0))

    def heartbeat(self, lease_id: str, fencing_token: int, extend_sec: int = 60) -> Dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/leases/{urllib.parse.quote(lease_id, safe='')}/heartbeat",
            {"fencing_token": fencing_token, "extend_sec": extend_sec},
        )

    def submit(
        self,
        lease_id: str,
        fencing_token: int,
        *,
        commit_worktree: bool = False,
        commit_message: str = "",
        artifacts: Optional[List[Dict[str, Any]]] = None,
        input_tokens: int = 0,
        output_tokens: int = 0,
        cost_usd: float = 0.0,
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/leases/{urllib.parse.quote(lease_id, safe='')}/submit",
            {
                "lease_id": lease_id,
                "fencing_token": fencing_token,
                "commit_worktree": commit_worktree,
                "commit_message": commit_message,
                "artifacts": artifacts or [],
                "input_tokens": input_tokens,
                "output_tokens": output_tokens,
                "cost_usd": cost_usd,
            },
        )

    def verify_report(
        self,
        lease_id: str,
        fencing_token: int,
        report: Dict[str, Any],
        cost_usd: float = 0.0,
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            "/v1/nodes/_/verify-report",
            {
                "lease_id": lease_id,
                "fencing_token": fencing_token,
                "report": report,
                "cost_usd": cost_usd,
            },
        )

    def fail(
        self,
        lease_id: str,
        fencing_token: int,
        reason: str,
        detail: str = "",
        failure_class: str = "",
    ) -> Dict[str, Any]:
        return self._request(
            "POST",
            f"/v1/leases/{urllib.parse.quote(lease_id, safe='')}/fail",
            {
                "lease_id": lease_id,
                "fencing_token": fencing_token,
                "class": failure_class,
                "reason": reason,
                "detail": detail,
            },
        )

    def get_artifact_text(self, artifact_id: str) -> str:
        req = urllib.request.Request(
            f"{self.base_url}/v1/artifacts/{urllib.parse.quote(artifact_id, safe='')}",
            headers=self._headers(),
            method="GET",
        )
        with urllib.request.urlopen(req, timeout=30.0) as resp:
            return resp.read().decode("utf-8")


@dataclass
class WorkerContext:
    claim: Dict[str, Any]
    client: DagClient
    revoked: asyncio.Event


async def run_worker(
    *,
    handler: Callable[[WorkerContext], Awaitable[Optional[Dict[str, Any]]]],
    capabilities: List[str],
    tier: str = "standard",
    model: str = "python-worker",
    base_url: str = "http://127.0.0.1:7474",
    token: Optional[str] = None,
    graph_id: Optional[str] = None,
    worker_id: Optional[str] = None,
    role: str = "executor",
    ttl_sec: int = 30,
    poll_wait_sec: int = 5,
    max_tasks: Optional[int] = None,
    stop_event: Optional[asyncio.Event] = None,
) -> int:
    """
    Async worker loop with automatic background heartbeating (TTL/3)
    and immediate asyncio.Event cancellation on 409 LeaseRevoked.
    """
    client = DagClient(base_url=base_url, token=token)
    wid = worker_id or f"py-worker-{uuid.uuid4().hex[:8]}"

    await asyncio.to_thread(
        client.register_worker,
        {
            "worker_id": wid,
            "runtime": "sdk",
            "model": model,
            "tier": tier,
            "capabilities": capabilities,
            "max_conc": 1,
        },
    )

    completed = 0
    hb_interval = max(0.5, ttl_sec / 3.0)

    while not (stop_event and stop_event.is_set()):
        if max_tasks is not None and completed >= max_tasks:
            break

        claim_payload: Dict[str, Any] = {
            "role": role,
            "worker_id": wid,
            "runtime": "sdk",
            "model": model,
            "tier": tier,
            "capabilities": capabilities,
            "ttl_sec": ttl_sec,
        }
        if graph_id:
            claim_payload["graph_id"] = graph_id

        try:
            claim = await asyncio.to_thread(client.claim, claim_payload, poll_wait_sec)
        except Exception:
            await asyncio.sleep(0.5)
            continue

        if not claim:
            continue

        lease_id = claim["lease"]["lease_id"]
        fencing_token = int(claim["lease"]["fencing_token"])
        revoked = asyncio.Event()

        async def _heartbeat_loop() -> None:
            while not revoked.is_set():
                await asyncio.sleep(hb_interval)
                if revoked.is_set():
                    break
                try:
                    await asyncio.to_thread(client.heartbeat, lease_id, fencing_token, ttl_sec)
                except LeaseRevokedError:
                    revoked.set()
                    break
                except Exception:
                    pass

        hb_task = asyncio.create_task(_heartbeat_loop())
        try:
            ctx = WorkerContext(claim=claim, client=client, revoked=revoked)
            result = await handler(ctx)
            if not revoked.is_set():
                result = result or {}
                await asyncio.to_thread(
                    client.submit,
                    lease_id,
                    fencing_token,
                    commit_worktree=bool(result.get("commit_worktree", False)),
                    commit_message=str(result.get("commit_message", "")),
                    artifacts=result.get("artifacts", []),
                    input_tokens=int(result.get("input_tokens", 0)),
                    output_tokens=int(result.get("output_tokens", 0)),
                    cost_usd=float(result.get("cost_usd", 0.0)),
                )
                completed += 1
        except LeaseRevokedError:
            revoked.set()
        except BlockedBySpecError as exc:
            await asyncio.to_thread(
                client.fail, lease_id, fencing_token, "blocked_by_spec", str(exc), "BLOCKED_BY_SPEC"
            )
        except Exception as exc:
            if not revoked.is_set():
                await asyncio.to_thread(
                    client.fail, lease_id, fencing_token, "worker_exception", str(exc), "INFRA_OR_TIMEOUT"
                )
        finally:
            revoked.set()
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

    return completed
