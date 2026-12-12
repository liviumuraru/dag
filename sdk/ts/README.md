# `@liviumuraru/dag-sdk` (TypeScript SDK)

Thin zero-dependency TypeScript/Node.js worker & client SDK for `dag serve`.

## Usage

```ts
import { runWorker } from '@liviumuraru/dag-sdk';

await runWorker({
  baseUrl: 'http://127.0.0.1:7474',
  graphId: 'g1',
  capabilities: ['research', 'code:ts'],
  tier: 'standard',
  model: 'claude-sonnet',
  async handler({ claim, client, signal }) {
    // signal aborts immediately if lease is revoked (409 LeaseRevoked)
    return {
      artifacts: [
        { name: 'result', type: 'json', text: JSON.stringify({ ok: true }) },
      ],
    };
  },
});
```
