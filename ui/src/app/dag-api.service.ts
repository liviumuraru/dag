import { Injectable, signal, computed, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { firstValueFrom } from 'rxjs';
import {
  DagConfig,
  DagEvent,
  Graph,
  GraphSnapshot,
  GraphVersionSummary,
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
  readonly versions = signal<GraphVersionSummary[]>([]);
  readonly selectedVersion = signal<number | null>(null); // null = follow live latest
  readonly latestSnapshot = signal<GraphSnapshot | null>(null);
  readonly historicalSnapshot = signal<GraphSnapshot | null>(null);
  readonly loadingVersion = signal<boolean>(false);

  readonly latestVersion = computed<number | null>(
    () => this.latestSnapshot()?.graph.version ?? null
  );

  readonly isViewingHistorical = computed<boolean>(
    () =>
      this.selectedVersion() !== null &&
      this.latestVersion() !== null &&
      this.selectedVersion() !== this.latestVersion()
  );

  readonly snapshot = computed<GraphSnapshot | null>(() =>
    this.isViewingHistorical() ? this.historicalSnapshot() : this.latestSnapshot()
  );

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
    this.selectedVersion.set(null);
    this.historicalSnapshot.set(null);
    this.latestSnapshot.set(null);
    this.versions.set([]);
    this.events.set([]);
    this.liveLogsByNode.set({});
    this.lastSeq.set(0);
    this.connectStream(graphId, 0);
    void this.loadVersions(graphId);
  }

  async loadVersions(graphId: string): Promise<void> {
    if (!graphId) return;
    try {
      const res = await firstValueFrom(
        this.http.get<{
          graph_id: string;
          current_version: number;
          versions: GraphVersionSummary[];
        }>(`${this.baseUrl}/v1/graphs/${encodeURIComponent(graphId)}/versions`)
      );
      if (this.selectedGraphId() !== graphId) return;
      const list = [...(res.versions ?? [])].sort((a, b) => b.version - a.version);
      this.versions.set(list);
    } catch {
      // Keep existing versions list if the endpoint is unavailable or errors transiently
    }
  }

  async selectVersion(version: number | null): Promise<void> {
    const gid = this.selectedGraphId();
    if (!gid) return;
    const latest = this.latestVersion();
    if (version === null || (latest !== null && version === latest)) {
      this.returnToLatest();
      return;
    }
    this.errorMessage.set('');
    this.loadingVersion.set(true);
    try {
      const snap = await firstValueFrom(
        this.http.get<GraphSnapshot>(
          `${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}/versions/${version}`
        )
      );
      if (this.selectedGraphId() !== gid) return;
      this.historicalSnapshot.set(snap);
      this.selectedVersion.set(version);
    } catch (err: any) {
      this.errorMessage.set(
        err?.error?.message ?? err?.error?.error ?? err?.message ?? `Failed to load v${version}`
      );
    } finally {
      this.loadingVersion.set(false);
    }
  }

  returnToLatest(): void {
    this.selectedVersion.set(null);
    this.historicalSnapshot.set(null);
  }

  async restoreVersion(
    version: number,
    onActive: OnActivePolicy = 'PREEMPT'
  ): Promise<MutateResult | null> {
    const latest = this.latestSnapshot();
    if (!latest) return null;
    const gid = latest.graph.graph_id;
    this.errorMessage.set('');
    try {
      const res = await firstValueFrom(
        this.http.post<MutateResult>(
          `${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}/versions/${version}/restore`,
          {
            expected_version: latest.graph.version,
            on_active: onActive,
          },
          { headers: { 'X-Dag-Actor': 'human:ui' } }
        )
      );
      this.returnToLatest();
      await Promise.all([this.refreshSnapshot(), this.loadVersions(gid)]);
      this.statusMessage.set(
        `Restored v${version} as v${res.new_version}` +
          (res.staled_nodes?.length ? ` · STALE: ${res.staled_nodes.join(', ')}` : '') +
          (res.preempted_nodes?.length ? ` · Preempted: ${res.preempted_nodes.join(', ')}` : '')
      );
      return res;
    } catch (err: any) {
      const msg = err?.error?.message ?? err?.error?.error ?? err?.message ?? 'Restore failed';
      this.errorMessage.set(msg);
      if (err?.status === 409) {
        await Promise.all([this.refreshSnapshot(), this.loadVersions(gid)]);
      }
      return null;
    }
  }

  async refreshSnapshot(): Promise<void> {
    const gid = this.selectedGraphId();
    if (!gid) return;
    try {
      const prevVersion = this.latestSnapshot()?.graph.version ?? null;
      const snap = await firstValueFrom(
        this.http.get<GraphSnapshot>(`${this.baseUrl}/v1/graphs/${encodeURIComponent(gid)}`)
      );
      if (this.selectedGraphId() !== gid) return;
      this.latestSnapshot.set(snap);
      this.lastSeq.set(snap.last_seq ?? 0);
      if (prevVersion !== snap.graph.version || this.versions().length === 0) {
        void this.loadVersions(gid);
      }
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
          const prevVersion = this.latestSnapshot()?.graph.version ?? null;
          this.latestSnapshot.set(frame.snapshot);
          this.lastSeq.set(frame.snapshot.last_seq ?? 0);
          if (prevVersion !== frame.snapshot.graph.version || this.versions().length === 0) {
            void this.loadVersions(graphId);
          }
        } else if (frame.type === 'event' && frame.event) {
          this.lastSeq.set(Math.max(this.lastSeq(), frame.event.seq));
          this.events.update((prev) => [frame.event!, ...prev].slice(0, 100));
          const curVer = this.latestSnapshot()?.graph.version ?? 0;
          if (frame.event.graph_version > curVer) {
            void this.loadVersions(graphId);
          }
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
    if (this.isViewingHistorical()) {
      this.errorMessage.set(
        'Cannot mutate while viewing a historical version. Return to Latest or restore this version first.'
      );
      return null;
    }
    const snap = this.latestSnapshot();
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
      await Promise.all([this.refreshSnapshot(), this.loadVersions(snap.graph.graph_id)]);
      return res;
    } catch (err: any) {
      const msg = err?.error?.message ?? err?.error?.error ?? err?.message ?? 'Mutation failed';
      this.errorMessage.set(msg);
      if (err?.status === 409) {
        await Promise.all([this.refreshSnapshot(), this.loadVersions(snap.graph.graph_id)]);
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
      await this.loadVersions(graphId);
      return res;
    } catch (err: any) {
      this.errorMessage.set(err?.error?.error ?? err?.message ?? 'Apply plan failed');
      return null;
    }
  }

  async gitApply(branch?: string): Promise<void> {
    if (this.isViewingHistorical()) {
      this.errorMessage.set('Return to the latest version before running Git Apply.');
      return;
    }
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
