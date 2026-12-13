package store

import (
	"context"

	"github.com/liviumuraru/dag/internal/model"
)

// Store is the persistence abstraction backed by SQLite WAL (default) and structured
// for a clean drop-in PostgreSQL backend without touching engine, router, UI, CLI, or skills.
type Store interface {
	WithTx(ctx context.Context, fn func(Tx) error) error
	WithRead(ctx context.Context, fn func(ReadTx) error) error
	Close() error
}

// ReadTx provides consistent read access to graphs, nodes, edges, leases, artifacts, workers, and events.
type ReadTx interface {
	GetGraph(ctx context.Context, graphID string) (*model.Graph, error)
	ListGraphs(ctx context.Context) ([]model.Graph, error)
	ListGraphVersions(ctx context.Context, graphID string) ([]model.GraphVersionSummary, error)
	GetGraphVersion(ctx context.Context, graphID string, version int64) (*model.GraphVersionRecord, error)

	GetNode(ctx context.Context, graphID, nodeID string) (*model.Node, error)
	ListNodes(ctx context.Context, graphID string) ([]model.Node, error)

	ListEdges(ctx context.Context, graphID string) ([]model.Edge, error)

	GetLease(ctx context.Context, leaseID string) (*model.Lease, error)
	ListActiveLeases(ctx context.Context, graphID string) ([]model.Lease, error)
	ListNodeLeases(ctx context.Context, graphID, nodeID string) ([]model.Lease, error)
	ListExpiredLeases(ctx context.Context, nowUnix int64) ([]model.Lease, error)

	GetArtifactByHash(ctx context.Context, hash string) (*model.Artifact, error)
	GetLatestArtifact(ctx context.Context, graphID, nodeID, name string) (*model.Artifact, error)
	ListArtifacts(ctx context.Context, graphID string) ([]model.Artifact, error)
	ListNodeArtifacts(ctx context.Context, graphID, nodeID string) ([]model.Artifact, error)

	ListNodeOutputs(ctx context.Context, graphID, nodeID string) ([]model.NodeOutput, error)
	ListGraphOutputs(ctx context.Context, graphID string) ([]model.NodeOutput, error)

	GetWorker(ctx context.Context, workerID string) (*model.Worker, error)
	ListWorkers(ctx context.Context) ([]model.Worker, error)

	ListEventsAfter(ctx context.Context, graphID string, afterSeq int64) ([]model.Event, error)
	GetLatestEventSeq(ctx context.Context, graphID string) (int64, error)
}

// Tx provides atomic read-write transactional persistence (BEGIN IMMEDIATE on SQLite).
type Tx interface {
	ReadTx

	CreateGraph(ctx context.Context, g model.Graph) error
	UpdateGraph(ctx context.Context, g model.Graph) error
	SaveGraphVersion(ctx context.Context, rec model.GraphVersionRecord) error

	UpsertNode(ctx context.Context, n model.Node) error
	DeleteNode(ctx context.Context, graphID, nodeID string) error

	UpsertEdge(ctx context.Context, e model.Edge) error
	DeleteEdge(ctx context.Context, e model.Edge) error
	DeleteNodeEdges(ctx context.Context, graphID, nodeID string) error

	CreateLease(ctx context.Context, l model.Lease) error
	UpdateLease(ctx context.Context, l model.Lease) error

	UpsertArtifact(ctx context.Context, a model.Artifact) error
	UpsertNodeOutput(ctx context.Context, o model.NodeOutput) error

	UpsertWorker(ctx context.Context, w model.Worker) error

	AppendEvent(ctx context.Context, ev model.Event) (int64, error)
}
