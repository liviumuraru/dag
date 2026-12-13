export type NodeKind = 'generic' | 'code' | 'merge' | 'gate';
export type NodeState =
  | 'DRAFT'
  | 'BLOCKED'
  | 'READY'
  | 'LEASED'
  | 'RUNNING'
  | 'VERIFYING'
  | 'AWAITING_HUMAN'
  | 'DONE'
  | 'FAILED'
  | 'STALE'
  | 'CANCELLED'
  | 'NEEDS_REPLAN';

export type Tier = 'fast' | 'standard' | 'frontier';
export type OnActivePolicy = 'PREEMPT' | 'DRAIN_THEN_RECONCILE' | 'REJECT';

export interface TierAgent {
  runtime: string;
  model: string;
  shadow_usd_per_run: number;
}

export interface DagConfig {
  tier_agents: Record<Tier, TierAgent>;
}

export interface UtilizationSummary {
  total_attempts: number;
  completed_attempts: number;
  active_leases: number;
  total_compute_sec: number;
  total_input_tokens: number;
  total_output_tokens: number;
  actual_spent_usd: number;
  shadow_spent_usd: number;
  zero_token_merges: number;
  early_cutoff_hits: number;
  attempts_by_tier?: Record<string, number>;
  shadow_usd_by_tier?: Record<string, number>;
  billing_mode: string;
}

export interface Graph {
  graph_id: string;
  title: string;
  repo_root?: string;
  base_commit?: string;
  version: number;
  paused: boolean;
  budget_usd?: number;
  spent_usd: number;
  shadow_spent_usd?: number;
  compute_sec?: number;
  input_tokens?: number;
  output_tokens?: number;
  created_at: number;
  updated_at: number;
}

export interface GateResult {
  gate_id: string;
  type: string;
  passed: boolean;
  exit_code?: number;
  stdout_tail?: string;
  stderr_tail?: string;
  error?: string;
  violations?: string[];
  duration_ms: number;
}

export interface RubricFinding {
  criterion?: string;
  severity?: string;
  file?: string;
  line?: number;
  field?: string;
  message: string;
}

export interface VerifyReport {
  passed: boolean;
  summary?: string;
  findings?: RubricFinding[];
}

export interface FailureReport {
  class: string;
  reason?: string;
  detail?: string;
  gate_results?: GateResult[];
  verify_report?: VerifyReport;
  conflict_files?: string[];
  reverify_failure_diff?: string;
  timestamp: number;
}

export interface DagNode {
  graph_id: string;
  node_id: string;
  kind: NodeKind;
  state: NodeState;
  paused: boolean;
  priority: number;
  critical_path_weight: number;
  contract: Record<string, any>;
  spec_hash: string;
  last_verified_in_hash?: string;
  attempt: number;
  fencing_token: number;
  effective_min_tier: Tier;
  last_executor_id?: string;
  last_executor_model?: string;
  last_error?: FailureReport;
  ready_since?: number;
  spent_usd?: number;
  shadow_spent_usd?: number;
  compute_sec?: number;
  input_tokens?: number;
  output_tokens?: number;
  draining?: boolean;
}

export interface DagEdge {
  graph_id: string;
  from_node: string;
  to_node: string;
  edge_kind: 'DATA' | 'ORDER';
  from_artifact?: string;
  to_input?: string;
}

export interface Lease {
  lease_id: string;
  graph_id: string;
  node_id: string;
  role: 'executor' | 'verifier';
  worker_id: string;
  fencing_token: number;
  worktree_path?: string;
  branch_name?: string;
  base_commit?: string;
  claimed_at: number;
  heartbeat_at: number;
  expires_at: number;
  status: string;
}

export interface Artifact {
  record_id?: string;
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

export interface NodeOutput {
  output_id: string;
  graph_id: string;
  node_id: string;
  attempt: number;
  role: 'executor' | 'verifier';
  worker_id?: string;
  artifact_id: string;
  byte_size: number;
  summary?: string;
  created_at: number;
}

export interface Worker {
  worker_id: string;
  runtime: string;
  model: string;
  tier: Tier;
  capabilities: string[];
  cost_in_mtok: number;
  cost_out_mtok: number;
  max_conc: number;
  last_seen_at: number;
}

export interface DagEvent {
  seq: number;
  graph_id: string;
  graph_version: number;
  event_type: string;
  actor_id: string;
  payload: any;
  created_at: number;
}

export interface GraphSnapshot {
  graph: Graph;
  nodes: DagNode[];
  edges: DagEdge[];
  active_leases: Lease[];
  artifacts: Artifact[];
  outputs?: NodeOutput[];
  workers: Worker[];
  last_seq: number;
  critical_path: string[];
  utilization?: UtilizationSummary;
}

export interface GraphVersionSummary {
  graph_id: string;
  version: number;
  title: string;
  actor_id?: string;
  summary?: string;
  node_count: number;
  edge_count: number;
  created_at: number;
  is_current?: boolean;
}

export interface WSFrame {
  type: 'snapshot' | 'event' | 'log';
  snapshot?: GraphSnapshot;
  event?: DagEvent;
  log?: {
    graph_id: string;
    node_id: string;
    lease_id?: string;
    stream?: string;
    text: string;
    timestamp: number;
  };
}

export interface MutateResult {
  graph_id: string;
  new_version: number;
  events_emitted: number;
  warnings?: string[];
  staled_nodes?: string[];
  preempted_nodes?: string[];
}
