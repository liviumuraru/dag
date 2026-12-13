import { Injectable, signal, computed, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { firstValueFrom } from 'rxjs';
import {
  DagConfig,
  DagEvent,
  Graph,
  GraphSnapshot,
  MutateResult,
  NodeOutput,
  OnActivePolicy,
  WSFrame,
} from './models';

@Injectable({ providedIn: 'root' })
export class DagApiService {
  private http = inject(HttpClient);
  private ws: WebSocket | null = null;
  private reconnectTimer: any = null;

  // Base API URL defaults to same origin (embedded in dag serve) or localhost:7474 during ng serve
  readonly baseUrl =
    window.location.port === '4200' ? 'http://127.0.0.1:7474' : window.location.origin;

  readonly graphs = signal<Graph[]>([]);
  readonly config = signal<DagConfig | null>(null);
  readonly selectedGraphId = signal<string>('');
  readonly snapshot = signal<GraphSnapshot | null>(null);
  readonly events = signal<DagEvent[]>([]);
  readonly connected = signal<boolean>(false);
  readonly lastSeq = signal<number>(0);
  readonly statusMessage = signal<string>('');
  readonly errorMessage = signal<string>('');
  readonly nowUnix = signal<number>(Math.floor(Date.now() / 1000));
  readonly liveLogsByNode = signal<Record<string, string[]>>({});

  readonly criticalPathSet = computed(() => {
    const snap = this.snapshot();
    return new Set(snap?.critical_path ?? []);
  });

  readonly activeLeaseByNode = computed(() => {
    const map = new Map<string, any>();
    for (const l of this.snapshot()?.active_leases ?? []) {
      map.set(l.node_id, l);
    }
    return map;
  });

  readonly workerById = computed(() => {
    const map = new Map<string, any>();
    for (const w of this.snapshot()?.workers ?? []) {
      map.set(w.worker_id, w);
    }
    return map;
  });

  constructor() {
    setInterval(() => {
      this.nowUnix.set(Math.floor(Date.now() / 1000));
    }, 1000);
  }

  async loadConfig(): Promise<void> {
    try {
      const cfg = await firstValueFrom(this.http.get<DagConfig>(`${this.baseUrl}/v1/config`));
      if (cfg) {
        this.config.set(cfg);
      }
    } catch {
      // Fall back to default model names in UI if daemon config is unavailable
    }
  }

  async loadGraphs(): Promise<void> {
    try {
      const res = await firstValueFrom(
        this.http.get<{ graphs: Graph[] }>(`${this.baseUrl}/v1/graphs`)
      );
      const list = res.graphs ?? [];
      this.graphs.set(list);
      if (list.length > 0 && !this.selectedGraphId()) {
        this.selectGraph(list[0].graph_id);
      }
    } catch (err: any) {
      this.errorMessage.set(`Failed to load graphs: ${err?.message ?? err}`);
    }
  }

  selectGraph(graphId: string): void {
    if (!graphId) return;
    this.selectedGraphId.set(graphId);
    this.events.set([]);
    this.liveLogsByNode.set({});
    this.lastSeq.set(0);
    this.connectStream(graphId, 0);
  }

  async refreshSnapshot(): Promise<void> {
    const gid = this.selectedGraphId();
    if (!gid) return;
    try {
      const snap = await firstValueFrom(
        this.http.get<GraphSnapshot>(`${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}`)
      );
      this.snapshot.set(snap);
      this.lastSeq.set(snap.last_seq ?? 0);
    } catch (err: any) {
      this.errorMessage.set(err?.error?.error ?? err?.message ?? 'Refresh failed');
    }
  }

  private connectStream(graphId: string, afterSeq: number): void {
    this.disconnectStream();
    const wsProto = this.baseUrl.startsWith('https') ? 'wss' : 'ws';
    const host = this.baseUrl.replace(/^https?:\/\//, '');
    const url = `${wsProto}://${host}/v1/graphs/${encodeURIComponent(graphId)}/stream?after_seq=${afterSeq}`;

    const socket = new WebSocket(url);
    this.ws = socket;

    socket.onopen = () => {
      this.connected.set(true);
      this.errorMessage.set('');
    };

    socket.onmessage = (evt) => {
      try {
        const frame: WSFrame = JSON.parse(evt.data);
        if (frame.type === 'snapshot' && frame.snapshot) {
          this.snapshot.set(frame.snapshot);
          this.lastSeq.set(frame.snapshot.last_seq ?? 0);
        } else if (frame.type === 'event' && frame.event) {
          this.lastSeq.set(Math.max(this.lastSeq(), frame.event.seq));
          this.events.update((prev) => [frame.event!, ...prev].slice(0, 100));
          // Fetch fresh consistent projection snapshot on event delta
          void this.refreshSnapshot();
        } else if (frame.type === 'log' && frame.log) {
          const nid = frame.log.node_id;
          const prefix = frame.log.stream ? `[${frame.log.stream}] ` : '';
          const line = `${prefix}${frame.log.text}`;
          this.liveLogsByNode.update((prev) => ({
            ...prev,
            [nid]: [...(prev[nid] ?? []), line].slice(-2000),
          }));
        }
      } catch {
        // ignore malformed frame
      }
    };

    socket.onclose = () => {
      this.connected.set(false);
      if (this.selectedGraphId() === graphId) {
        this.reconnectTimer = setTimeout(() => {
          this.connectStream(graphId, 0);
        }, 2000);
      }
    };

    socket.onerror = () => {
      this.connected.set(false);
    };
  }

  disconnectStream(): void {
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.ws) {
      this.ws.onclose = null;
      this.ws.close();
      this.ws = null;
    }
  }

  async mutate(operations: any[], onActive: OnActivePolicy = 'PREEMPT'): Promise<MutateResult | null> {
    const snap = this.snapshot();
    if (!snap) return null;
    this.errorMessage.set('');
    try {
      const res = await firstValueFrom(
        this.http.post<MutateResult>(
          `${this.baseUrl}/v1/graphs/${encodeURIComponent(snap.graph.graph_id)}/mutate`,
          {
            expected_version: snap.graph.version,
            on_active: onActive,
            operations,
          },
          { headers: { 'X-Dag-Actor': 'human:ui' } }
        )
      );
      this.statusMessage.set(
        `Mutated to v${res.new_version}` +
          (res.staled_nodes?.length ? ` · STALE: ${res.staled_nodes.join(', ')}` : '') +
          (res.preempted_nodes?.length ? ` · Preempted: ${res.preempted_nodes.join(', ')}` : '')
      );
      await this.refreshSnapshot();
      return res;
    } catch (err: any) {
      const msg = err?.error?.message ?? err?.error?.error ?? err?.message ?? 'Mutation failed';
      this.errorMessage.set(msg);
      if (err?.status === 409) {
        await this.refreshSnapshot();
      }
      return null;
    }
  }

  async fetchNodeDiff(nodeId: string): Promise<{ diff: string; base_sha: string; commit_sha: string }> {
    const gid = this.selectedGraphId();
    if (!gid) return { diff: '', base_sha: '', commit_sha: '' };
    return firstValueFrom(
      this.http.get<{ diff: string; base_sha: string; commit_sha: string }>(
        `${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}/nodes/${encodeURIComponent(nodeId)}/diff`
      )
    );
  }

  async fetchNodeOutputs(nodeId: string): Promise<NodeOutput[]> {
    const gid = this.selectedGraphId();
    if (!gid) return [];
    const res = await firstValueFrom(
      this.http.get<{ outputs: NodeOutput[] }>(
        `${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}/nodes/${encodeURIComponent(nodeId)}/outputs`
      )
    );
    return res.outputs ?? [];
  }

  async fetchArtifactContent(hash: string): Promise<string> {
    return firstValueFrom(
      this.http.get(`${this.baseUrl}/v1/artifacts/${encodeURIComponent(hash)}`, {
        responseType: 'text',
      })
    );
  }

  async applyPlan(graphId: string, plan: Record<string, any>, repoRoot = ''): Promise<MutateResult | null> {
    this.errorMessage.set('');
    try {
      const res = await firstValueFrom(
        this.http.post<MutateResult>(
          `${this.baseUrl}/v1/graphs/${encodeURIComponent(graphId)}/plan`,
          { repo_root: repoRoot, actor_id: 'human:ui', plan }
        )
      );
      this.statusMessage.set(
        `Applied plan to ${res.graph_id} (v${res.new_version})` +
          (res.warnings?.length ? ` · Warnings: ${res.warnings.join('; ')}` : '')
      );
      await this.loadGraphs();
      this.selectGraph(graphId);
      return res;
    } catch (err: any) {
      this.errorMessage.set(err?.error?.error ?? err?.message ?? 'Apply plan failed');
      return null;
    }
  }

  async gitApply(branch?: string): Promise<void> {
    const gid = this.selectedGraphId();
    if (!gid) return;
    this.errorMessage.set('');
    try {
      const res = await firstValueFrom(
        this.http.post<{ branch: string; output: string }>(
          `${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}/git-apply`,
          { branch: branch || '' }
        )
      );
      this.statusMessage.set(`Applied branch ${res.branch}: ${res.output || 'OK'}`);
    } catch (err: any) {
      this.errorMessage.set(err?.error?.error ?? err?.message ?? 'Git apply failed');
    }
  }
}
