import {
  Component,
  OnInit,
  OnDestroy,
  inject,
  signal,
  computed,
  effect,
} from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { MatButtonModule } from '@angular/material/button';
import { MatIconModule } from '@angular/material/icon';
import { MatTabsModule } from '@angular/material/tabs';
import { MatTooltipModule } from '@angular/material/tooltip';
import { Vflow, Node as FlowNode, Edge as FlowEdge, Connection, NodePositionChange } from 'ngx-vflow';
import * as yaml from 'js-yaml';

import { DagApiService } from './dag-api.service';
import { LayoutService } from './layout.service';
import {
  Artifact,
  DagEdge,
  DagNode,
  GraphSnapshot,
  GraphVersionSummary,
  NodeKind,
  NodeOutput,
  OnActivePolicy,
  Tier,
} from './models';

export interface FlowNodeData {
  node: DagNode;
  isCritical: boolean;
  activeWorkerModel: string;
  activeWorkerId: string;
  activeLeaseClaimedAt: number;
}

interface InputDraft {
  name: string;
  from_node: string;
  artifact: string;
  type: string;
  required: boolean;
}

interface OutputDraft {
  name: string;
  type: string;
  required: boolean;
}

interface GateDraft {
  id: string;
  type: 'cmd' | 'diff_scope' | 'json_schema' | 'file_exists';
  cmd: string;
  timeout_sec: number;
  allowed_paths: string;
  target_output: string;
  path: string;
}

interface NodeFormDraft {
  id: string;
  title: string;
  kind: NodeKind;
  goal: string;
  priority: number;
  est_weight: number;
  min_tier: Tier;
  effective_min_tier: Tier;
  capabilities: string[];
  max_retries: number;
  timeout_sec: number;
  budget_usd: string;
  reverify_before_rerun: boolean;
  workspace_mode: 'worktree' | 'read_only';
  write_scope: string[];
  inputs: InputDraft[];
  outputs: OutputDraft[];
  deterministic: GateDraft[];
  semantic_required: boolean;
  semantic_min_tier: Tier;
  semantic_forbid_same_worker: boolean;
  semantic_prefer_different_model: boolean;
  semantic_caps: string[];
  semantic_rubric: string;
  human_gate_required: boolean;
  human_gate_prompt: string;
}

interface SubNodeCardDraft {
  id: string;
  title: string;
  kind: NodeKind;
  min_tier: Tier;
  goal: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [
    CommonModule,
    FormsModule,
    MatButtonModule,
    MatIconModule,
    MatTabsModule,
    MatTooltipModule,
    Vflow,
  ],
  templateUrl: './app.component.html',
})
export class AppComponent implements OnInit, OnDestroy {
  readonly api = inject(DagApiService);
  private readonly layout = inject(LayoutService);

  readonly flowNodes = signal<FlowNode<FlowNodeData>[]>([]);
  readonly flowEdges = signal<FlowEdge[]>([]);

  readonly selectedNodeId = signal<string | null>(null);
  readonly selectedNode = computed<DagNode | null>(() => {
    const id = this.selectedNodeId();
    const snap = this.api.snapshot();
    if (!id || !snap) return null;
    return snap.nodes.find((n) => n.node_id === id) ?? null;
  });

  readonly otherNodes = computed<DagNode[]>(() => {
    const id = this.selectedNodeId();
    return (this.api.snapshot()?.nodes ?? []).filter((n) => n.node_id !== id);
  });

  readonly selectedNodeArtifacts = computed<Artifact[]>(() => {
    const id = this.selectedNodeId();
    const snap = this.api.snapshot();
    if (!id || !snap) return [];
    return (snap.artifacts ?? []).filter((a) => a.node_id === id);
  });

  readonly selectedNodeEdges = computed<DagEdge[]>(() => {
    const id = this.selectedNodeId();
    const snap = this.api.snapshot();
    if (!id || !snap) return [];
    return (snap.edges ?? []).filter((e) => e.from_node === id || e.to_node === id);
  });

  readonly activeSwarmWorkers = computed(() => {
    const snap = this.api.latestSnapshot();
    if (!snap) return [];
    const now = this.api.nowUnix();
    const workerMap = this.api.workerById();
    const byWorker = new Map<
      string,
      {
        worker_id: string;
        model: string;
        tier: Tier;
        capabilities: string[];
        nodes: string[];
        roles: string[];
        claimed_at: number;
        expires_at: number;
      }
    >();

    for (const l of snap.active_leases ?? []) {
      if (l.status !== 'ACTIVE') continue;
      if (l.expires_at > 0 && l.expires_at <= now) continue;
      const w = workerMap.get(l.worker_id);
      const existing = byWorker.get(l.worker_id);
      if (existing) {
        if (!existing.nodes.includes(l.node_id)) existing.nodes.push(l.node_id);
        if (!existing.roles.includes(l.role)) existing.roles.push(l.role);
        if (l.claimed_at > 0 && (existing.claimed_at === 0 || l.claimed_at < existing.claimed_at)) {
          existing.claimed_at = l.claimed_at;
        }
        if (l.expires_at > existing.expires_at) {
          existing.expires_at = l.expires_at;
        }
      } else {
        byWorker.set(l.worker_id, {
          worker_id: l.worker_id,
          model: w?.model || l.worker_id,
          tier: (w?.tier || 'standard') as Tier,
          capabilities: w?.capabilities ?? [],
          nodes: [l.node_id],
          roles: [l.role],
          claimed_at: l.claimed_at,
          expires_at: l.expires_at,
        });
      }
    }
    return Array.from(byWorker.values());
  });

  readonly versionOptions = computed<GraphVersionSummary[]>(() => {
    const list = this.api.versions();
    if (list.length > 0) return list;
    const latest = this.api.latestSnapshot();
    if (!latest) return [];
    return [
      {
        graph_id: latest.graph.graph_id,
        version: latest.graph.version,
        title: latest.graph.title,
        node_count: latest.nodes?.length ?? 0,
        edge_count: latest.edges?.length ?? 0,
        created_at: latest.graph.updated_at,
        is_current: true,
      },
    ];
  });

  readonly viewedVersion = computed<number | null>(
    () => this.api.snapshot()?.graph.version ?? this.api.latestVersion()
  );
  // Inspector Editor Mode: Form (default) or Advanced YAML
  editorMode = signal<'form' | 'yaml'>('form');
  draft: NodeFormDraft | null = null;
  contractYaml = '';
  onActivePolicy: OnActivePolicy = 'PREEMPT';

  // Tag chip input helpers
  newCapInput = '';
  newScopeInput = '';
  newSemCapInput = '';
  readonly capPresets = ['code:go', 'code:ts', 'code:py', 'git', 'review:go', 'review:security', 'research'];
  readonly nodeKinds: NodeKind[] = ['code', 'generic', 'merge', 'gate'];
  readonly tiers: Tier[] = ['fast', 'standard', 'frontier'];
  readonly artifactTypes = ['git_tree', 'json', 'text', 'file', 'git_patch'];

  // Diff & artifact inspection
  nodeDiff = signal<string>('');
  nodeDiffMeta = signal<string>('');
  artifactPreview = signal<{ name: string; hash: string; text: string } | null>(null);
  rejectReason = '';

  // Agent Output viewer state
  nodeOutputs = signal<NodeOutput[]>([]);
  selectedOutputId = signal<string>('');
  agentOutputText = signal<string>('');
  agentOutputLoading = signal<boolean>(false);
  agentOutputSearch = signal<string>('');
  agentOutputCopied = signal<boolean>(false);

  readonly selectedNodeOutput = computed<NodeOutput | null>(() => {
    const list = this.nodeOutputs();
    if (list.length === 0) return null;
    const id = this.selectedOutputId();
    return list.find((o) => o.output_id === id) ?? list[0];
  });

  readonly effectiveAgentOutputText = computed<string>(() => {
    const saved = this.agentOutputText();
    if (saved) return saved;
    const nid = this.selectedNodeId();
    if (!nid) return '';
    const live = this.api.liveLogsByNode()[nid];
    return live && live.length > 0 ? live.join('\n') : '';
  });

  readonly agentOutputTotalLines = computed<number>(() => {
    const txt = this.effectiveAgentOutputText();
    return txt ? txt.split('\n').length : 0;
  });

  readonly filteredAgentOutputLines = computed<Array<{ num: number; text: string }>>(() => {
    const txt = this.effectiveAgentOutputText();
    if (!txt) return [];
    const q = this.agentOutputSearch().trim().toLowerCase();
    const lines = txt.split('\n');
    const res: Array<{ num: number; text: string }> = [];
    for (let i = 0; i < lines.length; i++) {
      if (!q || lines[i].toLowerCase().includes(q)) {
        res.push({ num: i + 1, text: lines[i] });
      }
    }
    return res;
  });

  // Modals
  showLegendModal = signal<boolean>(false);

  showSplitModal = signal<boolean>(false);
  splitMode = signal<'form' | 'yaml'>('form');
  splitCards: SubNodeCardDraft[] = [];
  splitSubNodesYaml = '';

  showAddNodeModal = signal<boolean>(false);
  addNodeMode = signal<'form' | 'yaml'>('form');
  addNodeDraft: NodeFormDraft = this.emptyDraft('new-node');
  addNodeCapInput = '';
  addNodeScopeInput = '';
  addNodeYaml = '';

  showAddEdgeModal = signal<boolean>(false);
  newEdgeFrom = '';
  newEdgeTo = '';
  newEdgeKind: 'ORDER' | 'DATA' = 'ORDER';
  newEdgeFromArtifact = '';
  newEdgeToInput = '';

  showMergeModal = signal<boolean>(false);
  mergeSelection = new Set<string>();
  mergeNewId = 'merged-node';
  mergeNewTitle = 'Merged Task';
  mergeNewKind: NodeKind = 'generic';
  mergeNewTier: Tier = 'standard';
  mergeNewGoal = '';

  showGraphSettingsModal = signal<boolean>(false);
  graphTitleDraft = '';
  graphBudgetDraft = '';

  showImportPlanModal = signal<boolean>(false);
  importGraphId = 'g1';
  importRepoRoot = '';
  importPlanYaml = '';

  showRestoreModal = signal<boolean>(false);
  restoreOnActivePolicy: OnActivePolicy = 'PREEMPT';
  restoreInProgress = signal<boolean>(false);

  // Resizable Inspector Drawer state
  readonly inspectorWidth = signal<number>(510);
  readonly isResizingInspector = signal<boolean>(false);
  private resizeStartX = 0;
  private resizeStartWidth = 510;

  private cachedPositions = new Map<string, { x: number; y: number }>();
  private lastTopologyKey = '';

  constructor() {
    // Only react to snapshot updates; never read selectedNodeId() here so clicking a node never resets layout!
    effect(() => {
      const snap = this.api.snapshot();
      if (!snap) {
        this.flowNodes.set([]);
        this.flowEdges.set([]);
        return;
      }
      void this.syncCanvas(snap.nodes ?? [], snap.edges ?? []);
    });
  }

  ngOnInit(): void {
    void this.api.loadConfig();
    void this.api.loadGraphs();
  }

  ngOnDestroy(): void {
    this.stopResizeListeners();
    this.api.disconnectStream();
  }

  private readonly onWindowMouseMove = (evt: MouseEvent): void => {
    if (!this.isResizingInspector()) return;
    const delta = this.resizeStartX - evt.clientX;
    const next = Math.min(960, Math.max(360, this.resizeStartWidth + delta));
    this.inspectorWidth.set(next);
  };

  private readonly onWindowMouseUp = (): void => {
    if (!this.isResizingInspector()) return;
    this.isResizingInspector.set(false);
    this.stopResizeListeners();
  };

  private stopResizeListeners(): void {
    window.removeEventListener('mousemove', this.onWindowMouseMove);
    window.removeEventListener('mouseup', this.onWindowMouseUp);
  }

  startResizeInspector(evt: MouseEvent): void {
    evt.preventDefault();
    this.isResizingInspector.set(true);
    this.resizeStartX = evt.clientX;
    this.resizeStartWidth = this.inspectorWidth();
    window.addEventListener('mousemove', this.onWindowMouseMove);
    window.addEventListener('mouseup', this.onWindowMouseUp);
  }

  onNodesPositionChange(changes: NodePositionChange[]): void {
    for (const ch of changes) {
      if (ch.point) {
        this.cachedPositions.set(ch.id, { x: ch.point.x, y: ch.point.y });
      }
    }
  }

  private async syncCanvas(nodes: DagNode[], edges: DagEdge[]): Promise<void> {
    const topoKey =
      nodes.map((n) => n.node_id).sort().join(',') +
      '|' +
      edges.map((e) => `${e.from_node}->${e.to_node}`).sort().join(',');

    if (topoKey !== this.lastTopologyKey) {
      this.cachedPositions = await this.layout.computeLayout(nodes, edges);
      this.lastTopologyKey = topoKey;
    }

    const cpSet = this.api.criticalPathSet();
    const leaseMap = this.api.activeLeaseByNode();
    const workerMap = this.api.workerById();

    const mappedNodes: FlowNode<FlowNodeData>[] = nodes.map((n, idx) => {
      const pt = this.cachedPositions.get(n.node_id) ?? { x: 60 + idx * 300, y: 80 };
      const lease = leaseMap.get(n.node_id);
      const worker = lease ? workerMap.get(lease.worker_id) : null;
      return {
        id: n.node_id,
        type: 'html-template',
        point: pt,
        width: 268,
        height: 118,
        data: {
          node: n,
          isCritical: cpSet.has(n.node_id),
          activeWorkerId: lease?.worker_id ?? '',
          activeWorkerModel: worker?.model ?? lease?.worker_id ?? '',
          activeLeaseClaimedAt: lease?.claimed_at ?? 0,
        },
      };
    });

    const mappedEdges: FlowEdge[] = edges.map((e, i) => {
      const isCrit = cpSet.has(e.from_node) && cpSet.has(e.to_node);
      const labelText =
        e.edge_kind === 'DATA' ? `${e.from_artifact ?? ''} → ${e.to_input ?? ''}` : 'ORDER';
      return {
        id: `edge-${i}-${e.from_node}-${e.to_node}-${e.from_artifact ?? ''}`,
        source: e.from_node,
        target: e.to_node,
        curve: 'bezier',
        markers: {
          end: {
            type: 'arrow-closed',
            color: isCrit ? '#f59e0b' : e.edge_kind === 'DATA' ? '#38bdf8' : '#64748b',
          },
        },
        edgeLabels: {
          center: {
            type: 'default',
            text: labelText,
            style: {
              background: '#0f172a',
              color: isCrit ? '#fbbf24' : '#94a3b8',
              borderRadius: '4px',
              padding: '2px 6px',
              fontSize: '10px',
            },
          },
        },
      };
    });

    this.flowNodes.set(mappedNodes);
    this.flowEdges.set(mappedEdges);
  }

  async onCanvasConnect(conn: Connection): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    if (!conn.source || !conn.target || conn.source === conn.target) return;
    await this.api.mutate([
      {
        op: 'ADD_EDGE',
        edge: { from: conn.source, to: conn.target, kind: 'ORDER' },
      },
    ]);
  }

  // --- Graph & Version Selector ---

  onGraphChange(graphId: string): void {
    this.showRestoreModal.set(false);
    this.closeInspector();
    this.api.selectGraph(graphId);
  }

  async onVersionChange(val: number | string | null): Promise<void> {
    const ver = val === null || val === '' ? null : Number(val);
    if (ver !== null && Number.isNaN(ver)) return;
    await this.api.selectVersion(ver);
    this.syncInspectorWithSnapshot();
  }

  returnToLatestVersion(): void {
    this.showRestoreModal.set(false);
    this.api.returnToLatest();
    this.syncInspectorWithSnapshot();
  }

  openRestoreModal(): void {
    if (!this.api.isViewingHistorical()) return;
    this.restoreOnActivePolicy = 'PREEMPT';
    this.showRestoreModal.set(true);
  }

  async confirmRestoreVersion(): Promise<void> {
    const ver = this.api.selectedVersion();
    if (ver === null || !this.api.isViewingHistorical()) return;
    this.restoreInProgress.set(true);
    try {
      const res = await this.api.restoreVersion(ver, this.restoreOnActivePolicy);
      if (res) {
        this.showRestoreModal.set(false);
        this.syncInspectorWithSnapshot();
      }
    } finally {
      this.restoreInProgress.set(false);
    }
  }

  private syncInspectorWithSnapshot(): void {
    const selId = this.selectedNodeId();
    if (!selId) return;
    const node = this.api.snapshot()?.nodes.find((n) => n.node_id === selId) ?? null;
    if (!node) {
      this.closeInspector();
      return;
    }
    void this.selectNode(node);
  }

  formatVersionOption(v: GraphVersionSummary): string {
    const latestVer = this.api.latestVersion();
    const isLatest = v.is_current || (latestVer !== null && v.version === latestVer);
    if (isLatest) {
      return `v${v.version} (latest)`;
    }
    const summary = (v.summary ?? '').trim();
    if (!summary) return `v${v.version}`;
    const shortSummary = summary.length > 40 ? summary.slice(0, 39) + '…' : summary;
    return `v${v.version} — ${shortSummary}`;
  }

  async relayout(): Promise<void> {
    const snap = this.api.snapshot();
    if (!snap) return;
    this.lastTopologyKey = '';
    await this.syncCanvas(snap.nodes ?? [], snap.edges ?? []);
  }

  // --- Draft <-> Contract Mapping ---

  private emptyDraft(id: string): NodeFormDraft {
    return {
      id,
      title: 'New Task',
      kind: 'code',
      goal: '',
      priority: 10,
      est_weight: 1.0,
      min_tier: 'standard',
      effective_min_tier: 'standard',
      capabilities: ['code:go', 'git'],
      max_retries: 3,
      timeout_sec: 600,
      budget_usd: '',
      reverify_before_rerun: true,
      workspace_mode: 'worktree',
      write_scope: [],
      inputs: [],
      outputs: [{ name: 'impl_tree', type: 'git_tree', required: true }],
      deterministic: [],
      semantic_required: false,
      semantic_min_tier: 'standard',
      semantic_forbid_same_worker: true,
      semantic_prefer_different_model: true,
      semantic_caps: [],
      semantic_rubric: '',
      human_gate_required: false,
      human_gate_prompt: '',
    };
  }

  private contractToDraft(c: Record<string, any>, effectiveTier: Tier): NodeFormDraft {
    const exec = c['execution'] ?? {};
    const cw = c['code_workspace'] ?? {};
    const ver = c['verification'] ?? {};
    const sem = ver['semantic'] ?? {};
    const hg = ver['human_gate'] ?? {};

    return {
      id: c['id'] ?? '',
      title: c['title'] ?? c['id'] ?? '',
      kind: (c['kind'] ?? 'generic') as NodeKind,
      goal: c['goal'] ?? '',
      priority: Number(c['priority'] ?? 0),
      est_weight: Number(exec['est_weight'] ?? 1.0),
      min_tier: (exec['min_tier'] ?? 'fast') as Tier,
      effective_min_tier: effectiveTier || ((exec['min_tier'] ?? 'fast') as Tier),
      capabilities: [...(exec['required_capabilities'] ?? [])],
      max_retries: Number(exec['max_retries'] ?? 3),
      timeout_sec: Number(exec['timeout_sec'] ?? 600),
      budget_usd: exec['budget_usd'] != null ? String(exec['budget_usd']) : '',
      reverify_before_rerun: Boolean(exec['reverify_before_rerun']),
      workspace_mode: (cw['mode'] ?? 'worktree') as 'worktree' | 'read_only',
      write_scope: [...(cw['write_scope'] ?? [])],
      inputs: (c['inputs'] ?? []).map((i: any) => ({
        name: i.name ?? '',
        from_node: i.from_node ?? '',
        artifact: i.artifact ?? '',
        type: i.type ?? 'text',
        required: i.required !== false,
      })),
      outputs: (c['outputs'] ?? []).map((o: any) => ({
        name: o.name ?? '',
        type: o.type ?? 'text',
        required: o.required !== false,
      })),
      deterministic: (ver['deterministic'] ?? []).map((g: any) => ({
        id: g.id ?? 'gate',
        type: g.type ?? 'cmd',
        cmd: g.cmd ?? '',
        timeout_sec: Number(g.timeout_sec ?? 120),
        allowed_paths: (g.allowed_paths ?? []).join(', '),
        target_output: g.target_output ?? '',
        path: g.path ?? '',
      })),
      semantic_required: Boolean(sem['required']),
      semantic_min_tier: (sem['min_tier'] ?? 'standard') as Tier,
      semantic_forbid_same_worker: sem['forbid_same_worker'] !== false,
      semantic_prefer_different_model: sem['prefer_different_model'] !== false,
      semantic_caps: [...(sem['verifier_capabilities'] ?? [])],
      semantic_rubric: sem['rubric'] ?? '',
      human_gate_required: Boolean(hg['required']),
      human_gate_prompt: hg['prompt'] ?? '',
    };
  }

  private draftToContract(d: NodeFormDraft, baseContract?: Record<string, any>): Record<string, any> {
    const out: Record<string, any> = {
      id: d.id.trim(),
      title: d.title.trim() || d.id.trim(),
      kind: d.kind,
      priority: Number(d.priority) || 0,
      goal: d.goal,
    };

    const inputs = d.inputs
      .filter((i) => i.name.trim())
      .map((i) => {
        const entry: Record<string, any> = {
          name: i.name.trim(),
          type: i.type || 'text',
          required: i.required,
        };
        if (i.from_node.trim()) entry['from_node'] = i.from_node.trim();
        if (i.artifact.trim()) entry['artifact'] = i.artifact.trim();
        return entry;
      });
    if (inputs.length) out['inputs'] = inputs;

    // Preserve any existing json_schema on outputs with matching name
    const existingSchemas = new Map<string, any>();
    for (const o of baseContract?.['outputs'] ?? []) {
      if (o?.name && o?.json_schema) existingSchemas.set(o.name, o.json_schema);
    }
    const outputs = d.outputs
      .filter((o) => o.name.trim())
      .map((o) => {
        const entry: Record<string, any> = {
          name: o.name.trim(),
          type: o.type || 'text',
          required: o.required,
        };
        if (existingSchemas.has(o.name.trim())) {
          entry['json_schema'] = existingSchemas.get(o.name.trim());
        }
        return entry;
      });
    if (outputs.length) out['outputs'] = outputs;

    if (d.kind === 'code') {
      out['code_workspace'] = {
        mode: d.workspace_mode || 'worktree',
        ...(d.write_scope.length ? { write_scope: d.write_scope } : {}),
      };
    }

    const execution: Record<string, any> = {
      min_tier: d.min_tier,
      max_retries: Number(d.max_retries) || 3,
      timeout_sec: Number(d.timeout_sec) || 600,
      reverify_before_rerun: d.reverify_before_rerun,
    };
    if (d.capabilities.length) execution['required_capabilities'] = d.capabilities;
    if (d.est_weight && d.est_weight > 0) execution['est_weight'] = Number(d.est_weight);
    const bVal = parseFloat(d.budget_usd);
    if (!Number.isNaN(bVal) && bVal > 0) execution['budget_usd'] = bVal;
    out['execution'] = execution;

    const verification: Record<string, any> = {};
    const det = d.deterministic
      .filter((g) => g.id.trim())
      .map((g) => {
        const gate: Record<string, any> = { id: g.id.trim(), type: g.type };
        if (g.type === 'cmd') {
          gate['cmd'] = g.cmd;
          if (g.timeout_sec > 0) gate['timeout_sec'] = Number(g.timeout_sec);
        } else if (g.type === 'diff_scope') {
          const paths = g.allowed_paths
            .split(',')
            .map((p) => p.trim())
            .filter(Boolean);
          if (paths.length) gate['allowed_paths'] = paths;
        } else if (g.type === 'json_schema') {
          gate['target_output'] = g.target_output.trim();
        } else if (g.type === 'file_exists') {
          gate['path'] = g.path.trim();
        }
        return gate;
      });
    if (det.length) verification['deterministic'] = det;

    if (d.semantic_required) {
      verification['semantic'] = {
        required: true,
        forbid_same_worker: d.semantic_forbid_same_worker,
        prefer_different_model: d.semantic_prefer_different_model,
        min_tier: d.semantic_min_tier,
        ...(d.semantic_caps.length ? { verifier_capabilities: d.semantic_caps } : {}),
        rubric: d.semantic_rubric,
      };
    }

    if (d.human_gate_required) {
      verification['human_gate'] = {
        required: true,
        ...(d.human_gate_prompt.trim() ? { prompt: d.human_gate_prompt.trim() } : {}),
      };
    }

    if (Object.keys(verification).length) out['verification'] = verification;
    return out;
  }

  switchEditorMode(mode: 'form' | 'yaml'): void {
    const n = this.selectedNode();
    if (!n || this.editorMode() === mode) return;
    if (mode === 'yaml' && this.draft) {
      const c = this.draftToContract(this.draft, n.contract);
      this.contractYaml = yaml.dump(c, { lineWidth: 100 });
    } else if (mode === 'form') {
      try {
        const parsed = yaml.load(this.contractYaml) as Record<string, any>;
        if (parsed && typeof parsed === 'object') {
          this.draft = this.contractToDraft(parsed, n.effective_min_tier);
        }
      } catch (err: any) {
        this.api.errorMessage.set(`YAML parse error: ${err?.message ?? err}`);
        return;
      }
    }
    this.editorMode.set(mode);
  }

  async selectNode(node: DagNode): Promise<void> {
    this.selectedNodeId.set(node.node_id);
    this.draft = this.contractToDraft(node.contract, node.effective_min_tier);
    this.contractYaml = yaml.dump(node.contract, { lineWidth: 100 });
    this.artifactPreview.set(null);
    this.nodeDiff.set('');
    this.nodeDiffMeta.set('');
    this.agentOutputSearch.set('');
    this.agentOutputCopied.set(false);
    void this.loadNodeOutputs(node.node_id);
    try {
      const res = await this.api.fetchNodeDiff(node.node_id);
      this.nodeDiff.set(res.diff ?? '');
      if (res.base_sha || res.commit_sha) {
        this.nodeDiffMeta.set(
          `${(res.base_sha ?? '').slice(0, 8)}..${(res.commit_sha ?? '').slice(0, 8)}`
        );
      }
    } catch {
      // ignore diff fetch error on non-git graphs
    }
  }

  closeInspector(): void {
    this.selectedNodeId.set(null);
    this.draft = null;
    this.nodeOutputs.set([]);
    this.selectedOutputId.set('');
    this.agentOutputText.set('');
    this.agentOutputSearch.set('');
  }

  // Form array helpers
  addChip(list: string[], value: string): void {
    const v = value.trim();
    if (v && !list.includes(v)) list.push(v);
  }

  removeChip(list: string[], idx: number): void {
    list.splice(idx, 1);
  }

  addInputRow(target: NodeFormDraft): void {
    target.inputs.push({ name: '', from_node: '', artifact: '', type: 'git_tree', required: true });
  }

  addOutputRow(target: NodeFormDraft): void {
    target.outputs.push({ name: '', type: 'json', required: true });
  }

  addGateRow(target: NodeFormDraft): void {
    target.deterministic.push({
      id: `gate-${target.deterministic.length + 1}`,
      type: 'cmd',
      cmd: '',
      timeout_sec: 120,
      allowed_paths: '',
      target_output: '',
      path: '',
    });
  }

  outputsForNode(nodeId: string): string[] {
    const n = (this.api.snapshot()?.nodes ?? []).find((x) => x.node_id === nodeId);
    return (n?.contract?.['outputs'] ?? []).map((o: any) => o.name).filter(Boolean);
  }

  async saveContract(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const n = this.selectedNode();
    if (!n) return;
    let contractObj: Record<string, any>;
    let targetTier: Tier | undefined;

    if (this.editorMode() === 'form' && this.draft) {
      contractObj = this.draftToContract(this.draft, n.contract);
      targetTier = this.draft.effective_min_tier;
      this.contractYaml = yaml.dump(contractObj, { lineWidth: 100 });
    } else {
      try {
        const parsed = yaml.load(this.contractYaml) as Record<string, any>;
        if (!parsed || typeof parsed !== 'object') {
          this.api.errorMessage.set('Contract YAML must parse to an object.');
          return;
        }
        contractObj = parsed;
      } catch (err: any) {
        this.api.errorMessage.set(`YAML parse error: ${err?.message ?? err}`);
        return;
      }
    }

    const res = await this.api.mutate(
      [
        {
          op: 'EDIT_CONTRACT',
          node_id: n.node_id,
          contract: contractObj,
          ...(targetTier ? { target_tier: targetTier } : {}),
        },
      ],
      this.onActivePolicy
    );
    if (res) {
      const updated = this.selectedNode();
      if (updated) {
        this.draft = this.contractToDraft(updated.contract, updated.effective_min_tier);
        this.contractYaml = yaml.dump(updated.contract, { lineWidth: 100 });
      }
    }
  }

  // --- Quick Surgery Actions ---

  async toggleGraphPause(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const snap = this.api.snapshot();
    if (!snap) return;
    const op = snap.graph.paused ? 'RESUME_SUBGRAPH' : 'PAUSE_SUBGRAPH';
    await this.api.mutate([{ op, all: true }]);
  }

  async toggleNodePause(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const op = n.paused ? 'RESUME_SUBGRAPH' : 'PAUSE_SUBGRAPH';
    await this.api.mutate([{ op, node_id: n.node_id }]);
  }

  async forceInvalidate(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate(
      [{ op: 'FORCE_INVALIDATE', node_id: n.node_id, reason: 'Manual UI invalidation' }],
      this.onActivePolicy
    );
  }

  async escalateTier(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate([{ op: 'ESCALATE_TIER', node_id: n.node_id }]);
    const updated = this.selectedNode();
    if (updated && this.draft) {
      this.draft.effective_min_tier = updated.effective_min_tier;
    }
  }

  async changeNodeTier(n: DagNode, tier: Tier): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    if (!tier || tier === n.effective_min_tier) return;
    await this.api.mutate([{ op: 'ESCALATE_TIER', node_id: n.node_id, target_tier: tier }]);
    const updated = this.selectedNode();
    if (updated && updated.node_id === n.node_id && this.draft) {
      this.draft.effective_min_tier = updated.effective_min_tier;
    }
  }

  tierModelName(tier: Tier): string {
    const cfgModel = this.api.config()?.tier_agents?.[tier]?.model;
    if (cfgModel) return cfgModel;
    switch (tier) {
      case 'frontier':
        return 'gemini-4-neon-high';
      case 'standard':
        return 'gemini-4-neon';
      default:
        return 'gemini-4-hydrogen';
    }
  }

  tierOptionLabel(tier: Tier): string {
    return `${tier} · ${this.tierModelName(tier)}`;
  }

  async cancelNode(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate([{ op: 'CANCEL_NODE', node_id: n.node_id }]);
  }

  async deleteNode(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const res = await this.api.mutate([{ op: 'REMOVE_NODE', node_id: n.node_id }], this.onActivePolicy);
    if (res) this.closeInspector();
  }

  async approveGate(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate([{ op: 'APPROVE_GATE', node_id: n.node_id }]);
  }

  async rejectGate(n: DagNode): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate([
      { op: 'REJECT_GATE', node_id: n.node_id, reason: this.rejectReason || 'Rejected from UI' },
    ]);
    this.rejectReason = '';
  }

  async removeEdge(e: DagEdge): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    await this.api.mutate([
      {
        op: 'REMOVE_EDGE',
        edge: {
          from: e.from_node,
          to: e.to_node,
          kind: e.edge_kind,
          from_artifact: e.from_artifact,
          to_input: e.to_input,
        },
      },
    ]);
  }

  // --- Split Node Modal (Form + YAML) ---

  openSplitModal(n: DagNode): void {
    if (this.api.isViewingHistorical()) return;
    this.splitCards = [
      {
        id: `${n.node_id}-part1`,
        title: `${n.contract['title'] ?? n.node_id} (Part 1)`,
        kind: n.kind,
        min_tier: n.effective_min_tier,
        goal: `First half of: ${n.contract['goal'] ?? ''}`,
      },
      {
        id: `${n.node_id}-part2`,
        title: `${n.contract['title'] ?? n.node_id} (Part 2)`,
        kind: n.kind,
        min_tier: n.effective_min_tier,
        goal: `Second half of: ${n.contract['goal'] ?? ''}`,
      },
    ];
    this.syncSplitCardsToYaml(n);
    this.splitMode.set('form');
    this.showSplitModal.set(true);
  }

  addSplitCard(): void {
    const n = this.selectedNode();
    const idx = this.splitCards.length + 1;
    this.splitCards.push({
      id: `${n?.node_id ?? 'node'}-part${idx}`,
      title: `Part ${idx}`,
      kind: n?.kind ?? 'generic',
      min_tier: n?.effective_min_tier ?? 'standard',
      goal: '',
    });
  }

  private buildSplitPayloadFromCards(n: DagNode): any {
    const subNodes = this.splitCards.map((c, idx) => ({
      id: c.id.trim(),
      title: c.title.trim() || c.id.trim(),
      kind: c.kind,
      goal: c.goal,
      outputs: idx === this.splitCards.length - 1 ? n.contract['outputs'] ?? [] : [],
      execution: { ...(n.contract['execution'] ?? {}), min_tier: c.min_tier },
      ...(c.kind === 'code' && n.contract['code_workspace']
        ? { code_workspace: n.contract['code_workspace'] }
        : {}),
    }));
    const internalEdges: any[] = [];
    for (let i = 0; i < subNodes.length - 1; i++) {
      internalEdges.push({ from: subNodes[i].id, to: subNodes[i + 1].id, kind: 'ORDER' });
    }
    return { sub_nodes: subNodes, internal_edges: internalEdges };
  }

  private syncSplitCardsToYaml(n: DagNode): void {
    this.splitSubNodesYaml = yaml.dump(this.buildSplitPayloadFromCards(n), { lineWidth: 100 });
  }

  switchSplitMode(mode: 'form' | 'yaml'): void {
    const n = this.selectedNode();
    if (!n) return;
    if (mode === 'yaml') {
      this.syncSplitCardsToYaml(n);
    }
    this.splitMode.set(mode);
  }

  async confirmSplit(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const n = this.selectedNode();
    if (!n) return;
    try {
      const parsed =
        this.splitMode() === 'form'
          ? this.buildSplitPayloadFromCards(n)
          : (yaml.load(this.splitSubNodesYaml) as any);
      const res = await this.api.mutate(
        [
          {
            op: 'SPLIT_NODE',
            node_id: n.node_id,
            sub_nodes: parsed.sub_nodes ?? [],
            internal_edges: parsed.internal_edges ?? [],
            in_map: parsed.in_map ?? {},
            out_map: parsed.out_map ?? {},
          },
        ],
        'PREEMPT'
      );
      if (res) {
        this.showSplitModal.set(false);
        this.closeInspector();
      }
    } catch (err: any) {
      this.api.errorMessage.set(`Split error: ${err?.message ?? err}`);
    }
  }

  // --- Add Node Modal (Form + YAML) ---

  openAddNodeModal(): void {
    if (this.api.isViewingHistorical()) return;
    this.addNodeDraft = this.emptyDraft(`node-${Math.random().toString(36).slice(2, 6)}`);
    this.addNodeCapInput = '';
    this.addNodeScopeInput = '';
    this.addNodeYaml = yaml.dump(this.draftToContract(this.addNodeDraft), { lineWidth: 100 });
    this.addNodeMode.set('form');
    this.showAddNodeModal.set(true);
  }

  switchAddNodeMode(mode: 'form' | 'yaml'): void {
    if (mode === 'yaml') {
      this.addNodeYaml = yaml.dump(this.draftToContract(this.addNodeDraft), { lineWidth: 100 });
    } else {
      try {
        const parsed = yaml.load(this.addNodeYaml) as Record<string, any>;
        if (parsed && typeof parsed === 'object') {
          this.addNodeDraft = this.contractToDraft(parsed, (parsed['execution']?.['min_tier'] ?? 'standard') as Tier);
        }
      } catch (err: any) {
        this.api.errorMessage.set(`YAML parse error: ${err?.message ?? err}`);
        return;
      }
    }
    this.addNodeMode.set(mode);
  }

  async confirmAddNode(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    try {
      const contract =
        this.addNodeMode() === 'form'
          ? this.draftToContract(this.addNodeDraft)
          : (yaml.load(this.addNodeYaml) as Record<string, any>);
      const res = await this.api.mutate([{ op: 'ADD_NODE', contract }]);
      if (res) this.showAddNodeModal.set(false);
    } catch (err: any) {
      this.api.errorMessage.set(`Add Node error: ${err?.message ?? err}`);
    }
  }

  // --- Add Edge Modal ---

  openAddEdgeModal(): void {
    if (this.api.isViewingHistorical()) return;
    const nodes = this.api.snapshot()?.nodes ?? [];
    this.newEdgeFrom = nodes[0]?.node_id ?? '';
    this.newEdgeTo = nodes[1]?.node_id ?? '';
    this.newEdgeKind = 'ORDER';
    this.newEdgeFromArtifact = '';
    this.newEdgeToInput = '';
    this.showAddEdgeModal.set(true);
  }

  async confirmAddEdge(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const res = await this.api.mutate([
      {
        op: 'ADD_EDGE',
        edge: {
          from: this.newEdgeFrom,
          to: this.newEdgeTo,
          kind: this.newEdgeKind,
          from_artifact: this.newEdgeKind === 'DATA' ? this.newEdgeFromArtifact : '',
          to_input: this.newEdgeKind === 'DATA' ? this.newEdgeToInput : '',
        },
      },
    ]);
    if (res) this.showAddEdgeModal.set(false);
  }

  // --- Merge Nodes Modal ---

  openMergeModal(): void {
    if (this.api.isViewingHistorical()) return;
    this.mergeSelection = new Set<string>();
    const sel = this.selectedNodeId();
    if (sel) this.mergeSelection.add(sel);
    this.mergeNewId = `merged-${Math.random().toString(36).slice(2, 5)}`;
    this.mergeNewTitle = 'Merged Task';
    this.mergeNewKind = 'generic';
    this.mergeNewTier = 'standard';
    this.mergeNewGoal = '';
    this.showMergeModal.set(true);
  }

  toggleMergeTarget(nodeId: string): void {
    if (this.mergeSelection.has(nodeId)) this.mergeSelection.delete(nodeId);
    else this.mergeSelection.add(nodeId);
  }

  async confirmMergeNodes(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const targetIds = Array.from(this.mergeSelection);
    if (targetIds.length < 2) {
      this.api.errorMessage.set('Select at least 2 nodes to merge.');
      return;
    }
    const res = await this.api.mutate(
      [
        {
          op: 'MERGE_NODES',
          target_ids: targetIds,
          merged_node: {
            id: this.mergeNewId.trim(),
            title: this.mergeNewTitle.trim() || this.mergeNewId.trim(),
            kind: this.mergeNewKind,
            goal: this.mergeNewGoal,
            execution: { min_tier: this.mergeNewTier, max_retries: 3 },
          },
        },
      ],
      this.onActivePolicy
    );
    if (res) {
      this.showMergeModal.set(false);
      this.closeInspector();
    }
  }

  // --- Graph Settings & Import Plan Modals ---

  openGraphSettingsModal(): void {
    const g = this.api.snapshot()?.graph;
    if (!g) return;
    this.graphTitleDraft = g.title;
    this.graphBudgetDraft = g.budget_usd != null ? String(g.budget_usd) : '';
    this.showGraphSettingsModal.set(true);
  }

  async saveGraphSettings(): Promise<void> {
    if (this.api.isViewingHistorical()) return;
    const bVal = parseFloat(this.graphBudgetDraft);
    const op: Record<string, any> = {
      op: 'EDIT_GRAPH',
      title: this.graphTitleDraft.trim(),
    };
    if (this.graphBudgetDraft.trim() === '') {
      op['clear_budget'] = true;
    } else if (!Number.isNaN(bVal) && bVal >= 0) {
      op['budget_usd'] = bVal;
    }
    const res = await this.api.mutate([op]);
    if (res) this.showGraphSettingsModal.set(false);
  }

  openImportPlanModal(): void {
    this.importGraphId = `g${(this.api.graphs().length || 0) + 1}`;
    this.importRepoRoot = this.api.snapshot()?.graph.repo_root ?? '';
    this.importPlanYaml = yaml.dump(
      {
        title: 'New Agent Swarm Plan',
        budget_usd: 3.0,
        nodes: [
          {
            id: 'define-interface',
            title: 'Define Interface',
            kind: 'code',
            goal: 'Define shared interfaces and types.',
            outputs: [{ name: 'iface_tree', type: 'git_tree' }],
            code_workspace: { mode: 'worktree', write_scope: ['internal/contracts/**'] },
            execution: { min_tier: 'standard', required_capabilities: ['code:go', 'git'] },
          },
          {
            id: 'implement-feature',
            title: 'Implement Feature',
            kind: 'code',
            goal: 'Implement feature against shared interface.',
            inputs: [{ name: 'iface', from_node: 'define-interface', artifact: 'iface_tree', type: 'git_tree' }],
            outputs: [{ name: 'impl_tree', type: 'git_tree' }],
            code_workspace: { mode: 'worktree', write_scope: ['internal/feature/**'] },
            execution: { min_tier: 'fast', required_capabilities: ['code:go', 'git'] },
          },
        ],
      },
      { lineWidth: 100 }
    );
    this.showImportPlanModal.set(true);
  }

  onPlanFileSelected(event: Event): void {
    const input = event.target as HTMLInputElement;
    const file = input.files?.[0];
    if (!file) return;
    const reader = new FileReader();
    reader.onload = () => {
      if (typeof reader.result === 'string') this.importPlanYaml = reader.result;
    };
    reader.readAsText(file);
  }

  async confirmImportPlan(): Promise<void> {
    try {
      const parsed = yaml.load(this.importPlanYaml) as Record<string, any>;
      if (!parsed || typeof parsed !== 'object') {
        this.api.errorMessage.set('Plan YAML must parse to an object.');
        return;
      }
      const res = await this.api.applyPlan(this.importGraphId.trim() || 'g1', parsed, this.importRepoRoot.trim());
      if (res) this.showImportPlanModal.set(false);
    } catch (err: any) {
      this.api.errorMessage.set(`Plan YAML parse error: ${err?.message ?? err}`);
    }
  }

  async previewArtifact(a: Artifact): Promise<void> {
    try {
      const text = await this.api.fetchArtifactContent(a.artifact_id);
      this.artifactPreview.set({ name: a.name, hash: a.artifact_id, text });
    } catch {
      this.artifactPreview.set({
        name: a.name,
        hash: a.artifact_id,
        text: JSON.stringify(a.meta ?? {}, null, 2),
      });
    }
  }

  // --- Agent Output Inspection ---

  async loadNodeOutputs(nodeId: string): Promise<void> {
    this.agentOutputLoading.set(true);
    try {
      let list: NodeOutput[];
      if (this.api.isViewingHistorical()) {
        list = (this.api.snapshot()?.outputs ?? []).filter((o) => o.node_id === nodeId);
      } else {
        list = await this.api.fetchNodeOutputs(nodeId);
        if (list.length === 0) {
          list = (this.api.snapshot()?.outputs ?? []).filter((o) => o.node_id === nodeId);
        }
      }
      if (this.selectedNodeId() !== nodeId) return;
      this.nodeOutputs.set(list);
      if (list.length === 0) {
        this.selectedOutputId.set('');
        this.agentOutputText.set('');
        return;
      }
      const currentId = this.selectedOutputId();
      const target = list.find((o) => o.output_id === currentId) ?? list[0];
      this.selectedOutputId.set(target.output_id);
      await this.fetchSelectedOutputContent(target);
    } catch {
      if (this.selectedNodeId() === nodeId) {
        const fallback = (this.api.snapshot()?.outputs ?? []).filter((o) => o.node_id === nodeId);
        this.nodeOutputs.set(fallback);
        if (fallback.length > 0) {
          this.selectedOutputId.set(fallback[0].output_id);
          await this.fetchSelectedOutputContent(fallback[0]);
        } else {
          this.selectedOutputId.set('');
          this.agentOutputText.set('');
        }
      }
    } finally {
      if (this.selectedNodeId() === nodeId) {
        this.agentOutputLoading.set(false);
      }
    }
  }

  async selectNodeOutput(outputId: string): Promise<void> {
    this.selectedOutputId.set(outputId);
    const target = this.nodeOutputs().find((o) => o.output_id === outputId);
    if (!target) {
      this.agentOutputText.set('');
      return;
    }
    this.agentOutputLoading.set(true);
    try {
      await this.fetchSelectedOutputContent(target);
    } finally {
      this.agentOutputLoading.set(false);
    }
  }

  private async fetchSelectedOutputContent(out: NodeOutput): Promise<void> {
    try {
      const text = await this.api.fetchArtifactContent(out.artifact_id);
      if (this.selectedOutputId() === out.output_id) {
        this.agentOutputText.set(text);
      }
    } catch {
      if (this.selectedOutputId() === out.output_id) {
        this.agentOutputText.set('');
      }
    }
  }

  async refreshSelectedNodeOutputs(): Promise<void> {
    const nid = this.selectedNodeId();
    if (!nid) return;
    await this.loadNodeOutputs(nid);
  }

  async copyAgentOutput(): Promise<void> {
    const txt = this.effectiveAgentOutputText();
    if (!txt) return;
    try {
      await navigator.clipboard.writeText(txt);
      this.agentOutputCopied.set(true);
      setTimeout(() => this.agentOutputCopied.set(false), 1800);
    } catch {
      this.api.errorMessage.set('Clipboard copy blocked by browser.');
    }
  }

  downloadAgentOutput(): void {
    const txt = this.effectiveAgentOutputText();
    const nid = this.selectedNodeId() ?? 'node';
    if (!txt) return;
    const out = this.selectedNodeOutput();
    const suffix = out ? `a${out.attempt}-${out.role}` : 'live';
    const blob = new Blob([txt], { type: 'text/plain;charset=utf-8' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `${nid}-${suffix}.log`;
    a.click();
    URL.revokeObjectURL(url);
  }

  formatBytes(bytes: number | undefined): string {
    const b = Math.max(0, bytes ?? 0);
    if (b < 1024) return `${b} B`;
    if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
    return `${(b / (1024 * 1024)).toFixed(2)} MB`;
  }

  // --- Formatting & Style Helpers ---

  formatDuration(sec: number | undefined): string {
    const s = Math.max(0, Math.floor(sec ?? 0));
    if (s < 60) return `${s}s`;
    const m = Math.floor(s / 60);
    const rem = s % 60;
    if (m < 60) return `${m}m ${String(rem).padStart(2, '0')}s`;
    const h = Math.floor(m / 60);
    return `${h}h ${m % 60}m`;
  }

  utilizationTooltip(snap: GraphSnapshot): string {
    const u = snap.utilization;
    if (!u) {
      return `Actual spend: $${snap.graph.spent_usd.toFixed(4)} · Click for Graph Settings`;
    }
    const tiers = ['fast', 'standard', 'frontier']
      .filter((t) => (u.attempts_by_tier?.[t] ?? 0) > 0 || (u.shadow_usd_by_tier?.[t] ?? 0) > 0)
      .map((t) => `${t}: ${u.attempts_by_tier?.[t] ?? 0} (~$${(u.shadow_usd_by_tier?.[t] ?? 0).toFixed(3)})`)
      .join(', ');
    const parts = [
      `Mode: ${u.billing_mode}`,
      `Runs: ${u.total_attempts} (${u.completed_attempts}/${snap.nodes.length} done)`,
      `Compute: ${this.formatDuration(u.total_compute_sec)}`,
      `Actual: $${u.actual_spent_usd.toFixed(4)} | Shadow est: ~$${u.shadow_spent_usd.toFixed(4)}`,
    ];
    if (tiers) parts.push(`By tier: ${tiers}`);
    if (u.zero_token_merges > 0 || u.early_cutoff_hits > 0) {
      parts.push(`Saved: ${u.zero_token_merges} zero-token merges, ${u.early_cutoff_hits} early cutoffs`);
    }
    parts.push('Click to edit Graph Settings & see breakdown');
    return parts.join(' · ');
  }

  formatElapsed(claimedAt: number): string {
    if (!claimedAt) return '';
    const diff = Math.max(0, this.api.nowUnix() - claimedAt);
    const m = Math.floor(diff / 60);
    const s = diff % 60;
    return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
  }

  formatAgo(ts: number): string {
    if (!ts) return 'never';
    const d = Math.max(0, this.api.nowUnix() - ts);
    if (d < 60) return `${d}s ago`;
    return `${Math.floor(d / 60)}m ago`;
  }

  stateTooltip(state: string): string {
    const map: Record<string, string> = {
      DRAFT: 'Created before dependency states are evaluated',
      BLOCKED: 'Waiting on upstream parent nodes to reach DONE',
      READY: 'Eligible to be claimed by a matching worker',
      LEASED: 'Claimed by a worker with a fencing token',
      RUNNING: 'Actively executing in a worker',
      VERIFYING: 'Waiting for independent semantic verifier review',
      AWAITING_HUMAN: 'Waiting for human Approve/Reject in Inspector',
      DONE: 'Completed and verified',
      STALE: 'Upstream changed; checking Early Cutoff / fast re-verify before re-running',
      FAILED: 'Execution or gate verification failed',
      NEEDS_REPLAN: 'Stuck (max_retries, blocked_by_spec, or merge conflict) — needs surgery',
      CANCELLED: 'Manually cancelled; active leases revoked',
    };
    return map[state] ?? state;
  }

  stateBadgeClass(state: string): string {
    switch (state) {
      case 'DONE':
        return 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40';
      case 'RUNNING':
      case 'LEASED':
        return 'bg-sky-500/20 text-sky-300 border-sky-400/50';
      case 'READY':
        return 'bg-indigo-500/20 text-indigo-300 border-indigo-400/40';
      case 'VERIFYING':
        return 'bg-violet-500/20 text-violet-300 border-violet-400/50';
      case 'AWAITING_HUMAN':
        return 'bg-amber-500/20 text-amber-200 border-amber-400/60';
      case 'STALE':
        return 'bg-amber-500/30 text-amber-200 border-amber-400';
      case 'FAILED':
      case 'NEEDS_REPLAN':
        return 'bg-rose-500/20 text-rose-300 border-rose-500/50';
      default:
        return 'bg-slate-700/50 text-slate-300 border-slate-600';
    }
  }

  nodeBorderClass(d: FlowNodeData): string {
    const classes: string[] = [];
    if (d.node.state === 'STALE') classes.push('stale-hatch border-amber-400');
    else if (d.node.state === 'RUNNING' || d.node.state === 'LEASED') classes.push('running-glow border-sky-400 bg-slate-900');
    else if (d.node.state === 'DONE') classes.push('border-emerald-500/60 bg-slate-900');
    else if (d.node.state === 'NEEDS_REPLAN' || d.node.state === 'FAILED') classes.push('border-rose-500 bg-slate-900');
    else if (d.node.state === 'AWAITING_HUMAN') classes.push('border-amber-400 bg-slate-900');
    else classes.push('border-slate-700 bg-slate-900/95');

    if (d.isCritical) classes.push('critical-ring');
    return classes.join(' ');
  }

  tierClass(tier: string): string {
    switch (tier) {
      case 'frontier':
        return 'bg-fuchsia-500/20 text-fuchsia-300';
      case 'standard':
        return 'bg-cyan-500/20 text-cyan-300';
      default:
        return 'bg-teal-500/20 text-teal-300';
    }
  }

  diffLines(diff: string): string[] {
    return diff ? diff.split('\n') : [];
  }
}
