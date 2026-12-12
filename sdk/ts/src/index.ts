export type Tier = 'fast' | 'standard' | 'frontier';
export type LeaseRole = 'executor' | 'verifier';

export class LeaseRevokedError extends Error {
  readonly leaseId?: string;
  constructor(message: string, leaseId?: string) {
    super(message);
    this.name = 'LeaseRevokedError';
    this.leaseId = leaseId;
  }
}

export class ConflictError extends Error {
  readonly currentVersion: number;
  readonly missingEvents: any[];
  constructor(message: string, currentVersion: number, missingEvents: any[] = []) {
    super(message);
    this.name = 'ConflictError';
    this.currentVersion = currentVersion;
    this.missingEvents = missingEvents;
  }
}

export class BlockedBySpecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BlockedBySpecError';
  }
}

export interface ClaimRequest {
  graph_id?: string;
  role?: LeaseRole;
  worker_id?: string;
  runtime?: string;
  model?: string;
  tier?: Tier;
  capabilities?: string[];
  cost_in_mtok?: number;
  cost_out_mtok?: number;
  max_conc?: number;
  ttl_sec?: number;
  node_id?: string;
}

export interface Lease {
  lease_id: string;
  graph_id: string;
  node_id: string;
  role: LeaseRole;
  worker_id: string;
  fencing_token: number;
  worktree_path?: string;
  branch_name?: string;
  claimed_at: number;
  heartbeat_at: number;
  expires_at: number;
  status: string;
}

export interface Artifact {
  artifact_id: string;
  graph_id: string;
  node_id: string;
  attempt: number;
  name: string;
  artifact_type: string;
  storage_uri: string;
  meta: Record<string, any>;
  created_at: number;
}

export interface ClaimResponse {
  lease: Lease;
  graph_id: string;
  node_id: string;
  attempt: number;
  contract: Record<string, any>;
  workspace_dir?: string;
  input_artifacts?: Record<string, Artifact>;
  previous_artifacts?: Artifact[];
  hint_artifacts?: any[];
  last_error?: any;
  candidate_artifacts?: Artifact[];
  diff_patch?: string;
}

export interface SubmitArtifactSpec {
  name: string;
  type?: string;
  text?: string;
  artifact_hash?: string;
  meta?: Record<string, any>;
}

export interface SubmitResult {
  commitWorktree?: boolean;
  commitMessage?: string;
  artifacts?: SubmitArtifactSpec[];
  inputTokens?: number;
  outputTokens?: number;
  costUsd?: number;
}

export interface DagClientOptions {
  baseUrl?: string;
  token?: string;
}

export class DagClient {
  readonly baseUrl: string;
  readonly token?: string;

  constructor(opts: DagClientOptions = {}) {
    this.baseUrl = (opts.baseUrl ?? 'http://127.0.0.1:7474').replace(/\/+$/, '');
    this.token = opts.token;
  }

  private headers(extra: Record<string, string> = {}): Record<string, string> {
    const h: Record<string, string> = { ...extra };
    if (this.token) {
      h['Authorization'] = `Bearer ${this.token}`;
    }
    return h;
  }

  private async request<T>(method: string, path: string, body?: any, signal?: AbortSignal): Promise<T | null> {
    const headers = this.headers(body !== undefined ? { 'Content-Type': 'application/json' } : {});
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      signal,
    });

    if (res.status === 204) {
      return null;
    }

    const raw = await res.text();
    let parsed: any = undefined;
    try {
      parsed = raw ? JSON.parse(raw) : undefined;
    } catch {
      parsed = { error: raw };
    }

    if (!res.ok) {
      const msg = parsed?.error ?? parsed?.message ?? `HTTP ${res.status}`;
      if (parsed?.code === 'LEASE_REVOKED') {
        throw new LeaseRevokedError(msg, parsed?.lease_id);
      }
      if (res.status === 409) {
        throw new ConflictError(msg, parsed?.current_version ?? 0, parsed?.missing_events ?? []);
      }
      throw new Error(msg);
    }

    return parsed as T;
  }

  async listGraphs(): Promise<any[]> {
    const res = await this.request<{ graphs: any[] }>('GET', '/v1/graphs');
    return res?.graphs ?? [];
  }

  async getGraph(graphId: string): Promise<any> {
    return this.request('GET', `/v1/graphs/${encodeURIComponent(graphId)}`);
  }

  async applyPlan(graphId: string, plan: any, repoRoot = ''): Promise<any> {
    return this.request('POST', `/v1/graphs/${encodeURIComponent(graphId)}/plan`, {
      repo_root: repoRoot,
      plan,
    });
  }

  async mutate(graphId: string, expectedVersion: number, operations: any[], onActive = 'PREEMPT'): Promise<any> {
    return this.request('POST', `/v1/graphs/${encodeURIComponent(graphId)}/mutate`, {
      expected_version: expectedVersion,
      on_active: onActive,
      operations,
    });
  }

  async registerWorker(worker: Record<string, any>): Promise<any> {
    return this.request('POST', '/v1/workers/register', worker);
  }

  async claim(req: ClaimRequest, waitSec = 0, signal?: AbortSignal): Promise<ClaimResponse | null> {
    const qs = waitSec > 0 ? `?wait=${waitSec}s` : '';
    return this.request<ClaimResponse>('POST', `/v1/leases/claim${qs}`, req, signal);
  }

  async heartbeat(leaseId: string, fencingToken: number, extendSec = 60): Promise<Lease> {
    const res = await this.request<Lease>('POST', `/v1/leases/${encodeURIComponent(leaseId)}/heartbeat`, {
      fencing_token: fencingToken,
      extend_sec: extendSec,
    });
    if (!res) throw new Error('empty heartbeat response');
    return res;
  }

  async submit(leaseId: string, fencingToken: number, result: SubmitResult): Promise<any> {
    return this.request('POST', `/v1/leases/${encodeURIComponent(leaseId)}/submit`, {
      lease_id: leaseId,
      fencing_token: fencingToken,
      commit_worktree: result.commitWorktree ?? false,
      commit_message: result.commitMessage,
      artifacts: result.artifacts ?? [],
      input_tokens: result.inputTokens ?? 0,
      output_tokens: result.outputTokens ?? 0,
      cost_usd: result.costUsd ?? 0,
    });
  }

  async verifyReport(leaseId: string, fencingToken: number, report: { passed: boolean; summary?: string; findings?: any[] }, costUsd = 0): Promise<any> {
    return this.request('POST', '/v1/nodes/_/verify-report', {
      lease_id: leaseId,
      fencing_token: fencingToken,
      report,
      cost_usd: costUsd,
    });
  }

  async fail(leaseId: string, fencingToken: number, reason: string, detail = '', failureClass?: string): Promise<any> {
    return this.request('POST', `/v1/leases/${encodeURIComponent(leaseId)}/fail`, {
      lease_id: leaseId,
      fencing_token: fencingToken,
      class: failureClass,
      reason,
      detail,
    });
  }

  async getArtifactText(hash: string): Promise<string> {
    const res = await fetch(`${this.baseUrl}/v1/artifacts/${encodeURIComponent(hash)}`, {
      headers: this.headers(),
    });
    if (!res.ok) {
      throw new Error(`getArtifact ${hash} failed: HTTP ${res.status}`);
    }
    return res.text();
  }
}

export interface WorkerContext {
  claim: ClaimResponse;
  client: DagClient;
  signal: AbortSignal;
}

export interface RunWorkerOptions {
  baseUrl?: string;
  token?: string;
  graphId?: string;
  workerId?: string;
  model: string;
  tier: Tier;
  capabilities: string[];
  role?: LeaseRole;
  ttlSec?: number;
  pollWaitSec?: number;
  maxTasks?: number;
  costInMTok?: number;
  costOutMTok?: number;
  signal?: AbortSignal;
  handler: (ctx: WorkerContext) => Promise<SubmitResult | void>;
}

/**
 * Runs a fenced worker loop with automatic background heartbeating (TTL/3)
 * and immediate AbortSignal triggering on 409 LeaseRevoked.
 */
export async function runWorker(opts: RunWorkerOptions): Promise<number> {
  const client = new DagClient({ baseUrl: opts.baseUrl, token: opts.token });
  const ttlSec = opts.ttlSec ?? 30;
  const pollWaitSec = opts.pollWaitSec ?? 5;
  const workerId = opts.workerId ?? `ts-worker-${Math.random().toString(36).slice(2, 8)}`;

  await client.registerWorker({
    worker_id: workerId,
    runtime: 'sdk',
    model: opts.model,
    tier: opts.tier,
    capabilities: opts.capabilities,
    cost_in_mtok: opts.costInMTok ?? 0,
    cost_out_mtok: opts.costOutMTok ?? 0,
    max_conc: 1,
  });

  let completed = 0;

  while (!opts.signal?.aborted) {
    if (opts.maxTasks !== undefined && completed >= opts.maxTasks) {
      break;
    }

    let claim: ClaimResponse | null = null;
    try {
      claim = await client.claim(
        {
          graph_id: opts.graphId,
          role: opts.role ?? 'executor',
          worker_id: workerId,
          runtime: 'sdk',
          model: opts.model,
          tier: opts.tier,
          capabilities: opts.capabilities,
          ttl_sec: ttlSec,
        },
        pollWaitSec,
        opts.signal,
      );
    } catch (err: any) {
      if (opts.signal?.aborted || err?.name === 'AbortError') break;
      await sleep(500);
      continue;
    }

    if (!claim) {
      continue;
    }

    const attemptAbort = new AbortController();
    const onParentAbort = () => attemptAbort.abort(opts.signal?.reason);
    opts.signal?.addEventListener('abort', onParentAbort, { once: true });

    // Background heartbeat loop every TTL/3
    const hbIntervalMs = Math.max(500, Math.floor((ttlSec * 1000) / 3));
    const hbTimer = setInterval(async () => {
      if (attemptAbort.signal.aborted) return;
      try {
        await client.heartbeat(claim!.lease.lease_id, claim!.lease.fencing_token, ttlSec);
      } catch (err) {
        if (err instanceof LeaseRevokedError) {
          attemptAbort.abort(err);
        }
      }
    }, hbIntervalMs);

    try {
      const result = await opts.handler({
        claim,
        client,
        signal: attemptAbort.signal,
      });

      if (!attemptAbort.signal.aborted) {
        await client.submit(claim.lease.lease_id, claim.lease.fencing_token, result ?? {});
        completed++;
      }
    } catch (err) {
      if (err instanceof LeaseRevokedError || attemptAbort.signal.aborted) {
        // Preempted cleanly — do not fail or submit
      } else if (err instanceof BlockedBySpecError) {
        await client
          .fail(claim.lease.lease_id, claim.lease.fencing_token, 'blocked_by_spec', err.message, 'BLOCKED_BY_SPEC')
          .catch(() => {});
      } else {
        await client
          .fail(
            claim.lease.lease_id,
            claim.lease.fencing_token,
            'worker_exception',
            err instanceof Error ? err.message : String(err),
            'INFRA_OR_TIMEOUT',
          )
          .catch(() => {});
      }
    } finally {
      clearInterval(hbTimer);
      opts.signal?.removeEventListener('abort', onParentAbort);
    }
  }

  return completed;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
