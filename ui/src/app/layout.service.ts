import { Injectable } from '@angular/core';
import ELK from 'elkjs/lib/elk.bundled.js';
import { DagEdge, DagNode } from './models';

export interface Point {
  x: number;
  y: number;
}

@Injectable({ providedIn: 'root' })
export class LayoutService {
  private elk = new ELK();

  async computeLayout(nodes: DagNode[], edges: DagEdge[]): Promise<Map<string, Point>> {
    const positions = new Map<string, Point>();
    if (nodes.length === 0) {
      return positions;
    }

    const elkGraph = {
      id: 'root',
      layoutOptions: {
        'elk.algorithm': 'layered',
        'elk.direction': 'RIGHT',
        'elk.spacing.nodeNode': '48',
        'elk.layered.spacing.nodeNodeBetweenLayers': '96',
        'elk.layered.nodePlacement.strategy': 'NETWORK_SIMPLEX',
      },
      children: nodes.map((n) => ({
        id: n.node_id,
        width: 268,
        height: 118,
      })),
      edges: edges.map((e, idx) => ({
        id: `e-${idx}-${e.from_node}-${e.to_node}`,
        sources: [e.from_node],
        targets: [e.to_node],
      })),
    };

    try {
      const laidOut = await this.elk.layout(elkGraph);
      for (const child of laidOut.children ?? []) {
        positions.set(child.id, {
          x: Math.round(child.x ?? 0) + 40,
          y: Math.round(child.y ?? 0) + 40,
        });
      }
    } catch {
      // Fallback simple grid layout
      nodes.forEach((n, i) => {
        positions.set(n.node_id, {
          x: 40 + (i % 4) * 320,
          y: 40 + Math.floor(i / 4) * 170,
        });
      });
    }
    return positions;
  }
}
