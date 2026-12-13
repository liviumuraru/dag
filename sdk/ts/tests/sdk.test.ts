import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { DagClient, runWorker } from '../src/index.ts';

function getFreePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      srv.close(() => resolve(typeof addr === 'object' && addr ? addr.port : 0));
    });
    srv.on('error', reject);
  });
}

describe('TypeScript SDK (runWorker + AbortSignal on LeaseRevoked)', () => {
  it('completes a task and aborts immediately when preempted mid-flight', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dag-ts-sdk-'));
    const port = await getFreePort();
    const addr = `127.0.0.1:${port}`;
    const baseUrl = `http://${addr}`;
    const dagBin = path.resolve(import.meta.dirname, '../../../dag');

    const daemon = spawn(dagBin, ['serve', '--data-dir', tmpDir, '--addr', addr, '--ui=false'], {
      stdio: 'ignore',
    });

    try {
      const client = new DagClient({ baseUrl });
      for (let i = 0; i < 40; i++) {
        try {
          await client.listGraphs();
          break;
        } catch {
          await new Promise((r) => setTimeout(r, 50));
        }
      }

      await client.applyPlan('g-ts', {
        title: 'TS SDK Abort Test',
        nodes: [
          {
            id: 'long-task',
            kind: 'generic',
            goal: 'wait until preempted or complete',
            outputs: [{ name: 'out', type: 'text' }],
          },
        ],
      });

      let abortedOnFirstAttempt = false;
      const stopCtrl = new AbortController();

      const workerPromise = runWorker({
        baseUrl,
        graphId: 'g-ts',
        workerId: 'ts-test-w1',
        capabilities: [],
        tier: 'standard',
        model: 'ts-test-model',
        ttlSec: 3, // heartbeat fires every 1s
        pollWaitSec: 2,
        maxTasks: 1,
        signal: stopCtrl.signal,
        async handler({ claim, signal }) {
          if (claim.attempt === 1) {
            // Trigger live PREEMPT mutation while running!
            const snap = await client.getGraph('g-ts');
            const updatedContract = { ...claim.contract, goal: 'updated goal triggers preempt' };
            await client.mutate('g-ts', snap.graph.version, [
              { op: 'EDIT_CONTRACT', node_id: 'long-task', contract: updatedContract },
            ]);
            // Wait for background heartbeat to detect 409 LeaseRevoked and fire AbortSignal
            await new Promise<void>((resolve) => {
              if (signal.aborted) {
                abortedOnFirstAttempt = true;
                resolve();
                return;
              }
              const timer = setTimeout(resolve, 4000);
              signal.addEventListener('abort', () => {
                abortedOnFirstAttempt = true;
                clearTimeout(timer);
                resolve();
              });
            });
            return {};
          }
          // Attempt 2 completes cleanly
          return {
            artifacts: [{ name: 'out', type: 'text', text: 'ts-sdk-ok' }],
          };
        },
      });

      const count = await workerPromise;
      assert.equal(abortedOnFirstAttempt, true, 'expected AbortSignal to fire on 409 LeaseRevoked');
      assert.equal(count, 1, 'expected attempt 2 to complete cleanly');

      const finalSnap = await client.getGraph('g-ts');
      assert.equal(finalSnap.nodes[0].state, 'DONE');
    } finally {
      daemon.kill('SIGTERM');
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });
});
