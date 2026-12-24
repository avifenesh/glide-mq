/**
 * Integration tests for cost-based token bucket rate limiting.
 *
 * Tests ordering.tokenBucket: { capacity, refillRate } with per-job cost.
 *
 * Run: npx vitest run tests/token-bucket.test.ts
 */
import { it, expect, beforeAll, afterAll } from 'vitest';

const { Queue } = require('../dist/queue') as typeof import('../src/queue');
const { Worker } = require('../dist/worker') as typeof import('../src/worker');
const { FlowProducer } = require('../dist/flow-producer') as typeof import('../src/flow-producer');
const { buildKeys } = require('../dist/utils') as typeof import('../src/utils');
const { completeAndFetchNext, moveToActive, promoteRateLimited } =
  require('../dist/functions/index') as typeof import('../src/functions/index');

import { describeEachMode, createCleanupClient, flushQueue, waitFor } from './helpers/fixture';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describeEachMode('Token bucket', (CONNECTION) => {
  const Q = 'test-tokenbucket-' + Date.now();
  let queue: InstanceType<typeof Queue>;
  let cleanupClient: any;

  function uq(suffix: string): string {
    return Q + suffix;
  }

  beforeAll(async () => {
    cleanupClient = await createCleanupClient(CONNECTION);
    queue = new Queue(Q, { connection: CONNECTION });
  });

  afterAll(async () => {
    await queue.close();
    await flushQueue(cleanupClient, Q);
    cleanupClient.close();
  });

  // --- Basic token bucket enforcement ---

  it('enforces cost-based throughput limit', async () => {
    const QN = uq('-basic');
    const q = new Queue(QN, { connection: CONNECTION });
    const completed: number[] = [];
    const start = Date.now();

    // Bucket: capacity=5 tokens, refill=5 tokens/sec
    // 3 jobs each costing 2 tokens = 6 tokens total. Bucket starts with 5.
    // First 2 jobs (cost 4) fit. Third (cost 2) must wait for refill.
    for (let i = 0; i < 3; i++) {
      await q.add(
        'tb-job',
        { i },
        {
          ordering: { key: 'tbGrp', concurrency: 10, tokenBucket: { capacity: 5, refillRate: 5 } },
          cost: 2,
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        completed.push(Date.now() - start);
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 15000;
    while (completed.length < 3 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(completed.length).toBe(3);
    completed.sort((a, b) => a - b);
    // First 2 should complete quickly, third after refill (~200ms for 1 token at 5/sec)
    expect(completed[1]).toBeLessThan(2000);
  }, 20000);

  // --- Different costs per job ---

  it('handles different costs per job within same group', async () => {
    const QN = uq('-diffcost');
    const q = new Queue(QN, { connection: CONNECTION });
    let completed = 0;

    // Bucket: capacity=10 tokens, refill=10/sec
    // Jobs: cost 1, cost 3, cost 5, cost 1 = total 10, exactly fits in bucket
    await q.add(
      'cheap',
      { cost: 1 },
      { ordering: { key: 'dcGrp', concurrency: 10, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    await q.add(
      'medium',
      { cost: 3 },
      { ordering: { key: 'dcGrp', concurrency: 10, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 3 },
    );
    await q.add(
      'expensive',
      { cost: 5 },
      { ordering: { key: 'dcGrp', concurrency: 10, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
    );
    await q.add(
      'cheap2',
      { cost: 1 },
      { ordering: { key: 'dcGrp', concurrency: 10, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );

    const worker = new Worker(
      QN,
      async () => {
        completed++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 10000;
    while (completed < 4 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(completed).toBe(4);
  }, 15000);

  // --- Cost > capacity rejected at enqueue ---

  it('rejects job with cost > capacity at enqueue', async () => {
    const QN = uq('-costexceed');
    const q = new Queue(QN, { connection: CONNECTION });

    await expect(
      q.add(
        'too-expensive',
        {},
        {
          ordering: { key: 'ceGrp', concurrency: 5, tokenBucket: { capacity: 3, refillRate: 1 } },
          cost: 5, // 5 > capacity 3
        },
      ),
    ).rejects.toThrow('cost exceeds token bucket capacity');

    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 10000);

  it('continues ordered work after an accepted job exceeds a reduced bucket capacity during activation', async () => {
    const QN = uq('-activation-hole');
    const q = new Queue(QN, { connection: CONNECTION });
    const keys = buildKeys(QN);
    const groupKey = 'activation-hole';
    const processed: number[] = [];

    const oversized = await q.add(
      'oversized',
      { seq: 1 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
    );
    const successor = await q.add(
      'successor',
      { seq: 2 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    expect(oversized).not.toBeNull();
    expect(successor).not.toBeNull();

    await cleanupClient.hset(keys.group(groupKey), {
      tbCapacity: '1000',
      tbTokens: '1000',
      tbRefillRate: '1000',
      tbLastRefill: String(Date.now()),
    });

    const worker = new Worker(
      QN,
      async (job: any) => {
        processed.push(job.data.seq);
      },
      { connection: CONNECTION, concurrency: 1, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await waitFor(() => processed.includes(2), 8000);
    expect(String(await cleanupClient.hget(keys.job(oversized!.id), 'state'))).toBe('failed');

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 15000);

  it('continues ordered work after completeAndFetchNext rejects an oversized stream job', async () => {
    const QN = uq('-fetch-hole');
    const q = new Queue(QN, { connection: CONNECTION });
    const keys = buildKeys(QN);
    const groupKey = 'fetch-hole';
    const processed: string[] = [];

    await q.add('current', { seq: 0 });
    const oversized = await q.add(
      'oversized',
      { seq: 1 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
    );
    const successor = await q.add(
      'successor',
      { seq: 2 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    expect(oversized).not.toBeNull();
    expect(successor).not.toBeNull();

    await cleanupClient.hset(keys.group(groupKey), {
      tbCapacity: '1000',
      tbTokens: '1000',
      tbRefillRate: '1000',
      tbLastRefill: String(Date.now()),
    });

    const worker = new Worker(
      QN,
      async (job: any) => {
        processed.push(job.id);
      },
      { connection: CONNECTION, concurrency: 1, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await waitFor(() => processed.includes(successor!.id), 8000);
    expect(String(await cleanupClient.hget(keys.job(oversized!.id), 'state'))).toBe('failed');

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 15000);

  it('continues ordered work when completion finds an oversized job in groupq', async () => {
    const QN = uq('-release-hole');
    const q = new Queue(QN, { connection: CONNECTION });
    const keys = buildKeys(QN);
    const groupKey = 'release-hole';
    const processed: number[] = [];
    let releaseCurrent!: () => void;
    const currentCanFinish = new Promise<void>((resolve) => {
      releaseCurrent = resolve;
    });
    let currentStarted!: () => void;
    const currentStartedPromise = new Promise<void>((resolve) => {
      currentStarted = resolve;
    });

    await q.add(
      'current',
      { seq: 1 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    const oversized = await q.add(
      'oversized',
      { seq: 2 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
    );
    const successor = await q.add(
      'successor',
      { seq: 3 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    expect(oversized).not.toBeNull();
    expect(successor).not.toBeNull();

    const worker = new Worker(
      QN,
      async (job: any) => {
        if (job.data.seq === 1) {
          currentStarted();
          await currentCanFinish;
        }
        processed.push(job.data.seq);
      },
      { connection: CONNECTION, concurrency: 1, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await currentStartedPromise;
    await cleanupClient.hset(keys.group(groupKey), {
      tbCapacity: '1000',
      tbTokens: '1000',
      tbRefillRate: '1000',
      tbLastRefill: String(Date.now()),
    });
    releaseCurrent();

    await waitFor(() => processed.includes(3), 8000);
    expect(String(await cleanupClient.hget(keys.job(oversized!.id), 'state'))).toBe('failed');

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 15000);

  it('continues ordered work when rate-limit promotion finds an oversized groupq job', async () => {
    const QN = uq('-promote-hole');
    const q = new Queue(QN, { connection: CONNECTION });
    const keys = buildKeys(QN);
    const groupKey = 'promote-hole';

    const oversized = await q.add(
      'oversized',
      { seq: 1 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
    );
    const successor = await q.add(
      'successor',
      { seq: 2 },
      { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 1 },
    );
    expect(oversized).not.toBeNull();
    expect(successor).not.toBeNull();

    const now = Date.now();
    await cleanupClient.hset(keys.job(oversized!.id), { state: 'group-waiting' });
    await cleanupClient.zadd(keys.groupq(groupKey), [{ element: oversized!.id, score: 1 }]);
    await cleanupClient.hset(keys.group(groupKey), {
      nextSeq: '1',
      tbCapacity: '1000',
      tbTokens: '1000',
      tbRefillRate: '1000',
      tbLastRefill: String(now),
    });
    await cleanupClient.zadd(keys.ratelimited, [{ element: groupKey, score: now }]);

    await cleanupClient.fcall('glidemq_promoteRateLimited', [keys.ratelimited, keys.stream], [String(now)]);

    // The sweep cannot report a failure for the DLQ copy, so the job's own claim fails it.
    expect(String(await cleanupClient.hget(keys.job(oversized!.id), 'state'))).toBe('waiting');
    expect(await moveToActive(cleanupClient, keys, oversized!.id, now, keys.stream, '', 'workers')).toBe(
      'ERR:COST_EXCEEDS_CAPACITY',
    );
    expect(String(await cleanupClient.hget(keys.job(oversized!.id), 'state'))).toBe('failed');
    expect(String(await cleanupClient.hget(keys.job(successor!.id), 'state'))).toBe('waiting');

    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 10000);

  it('rejects an oversized add before consuming the job ID or ordering sequence', async () => {
    const QN = uq('-cost-atomic-add');
    const q = new Queue(QN, { connection: CONNECTION });
    const k = buildKeys(QN);
    const ordering = { key: 'atomic-add', tokenBucket: { capacity: 3, refillRate: 1 } };

    await expect(q.add('invalid', {}, { ordering, cost: 5 })).rejects.toThrow('cost exceeds token bucket capacity');
    expect(await cleanupClient.get(k.id)).toBeNull();
    expect(await cleanupClient.hget(k.ordering, ordering.key)).toBeNull();

    const valid = await q.add('valid', {}, { ordering, cost: 1 });
    expect(valid!.id).toBe('1');
    expect(String(await cleanupClient.hget(k.job(valid!.id), 'orderingSeq'))).toBe('1');

    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 10000);

  it('rejects an oversized debounce replacement without deleting or advancing the existing job', async () => {
    const QN = uq('-cost-atomic-dedup');
    const q = new Queue(QN, { connection: CONNECTION });
    const k = buildKeys(QN);
    const ordering = { key: 'atomic-dedup', tokenBucket: { capacity: 3, refillRate: 1 } };
    const deduplication = { id: 'replace', mode: 'debounce' as const };
    const existing = await q.add('existing', {}, { delay: 60000, ordering, cost: 1, deduplication });

    await expect(q.add('invalid', {}, { delay: 60000, ordering, cost: 5, deduplication })).rejects.toThrow(
      'cost exceeds token bucket capacity',
    );
    expect(String(await cleanupClient.hget(k.job(existing!.id), 'state'))).toBe('delayed');
    expect(String(await cleanupClient.get(k.id))).toBe('1');
    expect(String(await cleanupClient.hget(k.ordering, ordering.key))).toBe('1');

    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 10000);

  it('rejects oversized flow jobs before allocating parent or child IDs', async () => {
    const parentQueue = uq('-cost-atomic-flow');
    const childQueue = parentQueue;
    const flow = new FlowProducer({ connection: CONNECTION });
    const parentKeys = buildKeys(parentQueue);
    const childKeys = buildKeys(childQueue);

    await expect(
      flow.add({
        name: 'parent',
        queueName: parentQueue,
        data: {},
        opts: { ordering: { key: 'parent', tokenBucket: { capacity: 3, refillRate: 1 } }, cost: 5 },
        children: [{ name: 'child', queueName: childQueue, data: {} }],
      }),
    ).rejects.toThrow('cost exceeds token bucket capacity');
    expect(await cleanupClient.get(parentKeys.id)).toBeNull();
    expect(await cleanupClient.get(childKeys.id)).toBeNull();
    expect(await cleanupClient.hget(parentKeys.ordering, 'parent')).toBeNull();

    await expect(
      flow.add({
        name: 'parent',
        queueName: parentQueue,
        data: {},
        children: [
          {
            name: 'child',
            queueName: childQueue,
            data: {},
            opts: { ordering: { key: 'child', tokenBucket: { capacity: 3, refillRate: 1 } }, cost: 5 },
          },
        ],
      }),
    ).rejects.toThrow('cost exceeds token bucket capacity');
    expect(await cleanupClient.get(parentKeys.id)).toBeNull();
    expect(await cleanupClient.get(childKeys.id)).toBeNull();
    expect(await cleanupClient.hget(childKeys.ordering, 'child')).toBeNull();

    await flow.close();
    await flushQueue(cleanupClient, parentQueue);
  }, 10000);

  it('bounds oversized ordered-head cleanup without recursive Lua overflow', async () => {
    const QN = uq('-oversized-bounded');
    const q = new Queue(QN, { connection: CONNECTION });
    const k = buildKeys(QN);
    const groupKey = 'oversized-bounded';
    const jobCount = 220;
    const now = Date.now();
    const jobs = await q.addBulk(
      Array.from({ length: jobCount }, (_, index) => ({
        name: 'oversized',
        data: { index },
        opts: { ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 10, refillRate: 10 } }, cost: 5 },
      })),
    );

    for (const job of jobs) {
      await cleanupClient.hset(k.job(job!.id), { state: 'group-waiting' });
    }
    const running = jobs.shift()!;
    await cleanupClient.hset(k.job(running.id), { state: 'active' });
    await cleanupClient.zadd(
      k.groupq(groupKey),
      jobs.map((job, index) => ({ element: job!.id, score: index + 2 })),
    );
    await cleanupClient.hset(k.group(groupKey), {
      active: '1',
      nextSeq: '2',
      tbCapacity: '1',
      tbTokens: '1',
      tbRefillRate: '1',
      tbLastRefill: String(now),
    });
    // A chain call fails and reports oversized heads in place, at most 10 per call.
    await cleanupClient.xgroupCreate(k.stream, 'workers', '$', { mkStream: true });
    const hints = { orderingKey: groupKey, orderingSeq: 1, groupKey };
    const chain = await completeAndFetchNext(
      cleanupClient,
      k,
      running.id,
      '',
      'null',
      now,
      'workers',
      'c',
      undefined,
      undefined,
      hints,
    );
    expect(chain.failedActivations).toHaveLength(10);
    expect(Number(await cleanupClient.zcard(k.failed))).toBe(10);

    // The sweep continues with the next head and leaves it to its own claim.
    expect(await promoteRateLimited(cleanupClient, k, now)).toBe(1);
    expect(await moveToActive(cleanupClient, k, jobs[10]!.id, now, k.stream, '', 'workers')).toBe(
      'ERR:COST_EXCEEDS_CAPACITY',
    );
    expect(Number(await cleanupClient.zcard(k.failed))).toBe(11);
    expect(String(await cleanupClient.hget(k.job(jobs[11]!.id), 'state'))).toBe('waiting');

    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 15000);

  // --- Default cost (1 token) ---

  it('default cost is 1 token when not specified', async () => {
    const QN = uq('-defaultcost');
    const q = new Queue(QN, { connection: CONNECTION });
    let completed = 0;

    // Bucket: capacity=3, refill=3/sec. 3 jobs with default cost=1 each.
    // All 3 fit in initial bucket.
    for (let i = 0; i < 3; i++) {
      await q.add(
        'dc-job',
        { i },
        {
          ordering: { key: 'defGrp', concurrency: 10, tokenBucket: { capacity: 3, refillRate: 3 } },
          // no cost specified -> default 1
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        completed++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 10000;
    while (completed < 3 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(completed).toBe(3);
  }, 15000);

  // --- Token bucket + concurrency interaction ---

  it('token bucket composes with concurrency limit', async () => {
    const QN = uq('-tbconc');
    const q = new Queue(QN, { connection: CONNECTION });
    let peakConcurrent = 0;
    let currentConcurrent = 0;
    let completed = 0;

    // concurrency=2, bucket capacity=10, refill=10/sec, cost=1
    // Concurrency should limit to 2 parallel even though bucket allows more
    for (let i = 0; i < 6; i++) {
      await q.add(
        'conc-job',
        { i },
        {
          ordering: { key: 'tbcGrp', concurrency: 2, tokenBucket: { capacity: 10, refillRate: 10 } },
          cost: 1,
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        currentConcurrent++;
        peakConcurrent = Math.max(peakConcurrent, currentConcurrent);
        await sleep(50);
        currentConcurrent--;
        completed++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 10000;
    while (completed < 6 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(peakConcurrent).toBeLessThanOrEqual(2);
    expect(completed).toBe(6);
  }, 15000);

  // --- Token bucket + sliding window interaction ---

  it('token bucket composes with sliding window rate limit', async () => {
    const QN = uq('-tbrl');
    const q = new Queue(QN, { connection: CONNECTION });
    let completed = 0;

    // Token bucket: capacity=10, refill=10/sec (generous)
    // Sliding window: max=2 per 800ms (restrictive)
    // Sliding window should be the bottleneck
    for (let i = 0; i < 4; i++) {
      await q.add(
        'tbrl-job',
        { i },
        {
          ordering: {
            key: 'tbrlGrp',
            concurrency: 10,
            tokenBucket: { capacity: 10, refillRate: 10 },
            rateLimit: { max: 2, duration: 800 },
          },
          cost: 1,
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        completed++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 15000;
    while (completed < 4 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(completed).toBe(4);
  }, 20000);

  // --- Bucket refills over time ---

  it('jobs are promoted after bucket refills', async () => {
    const QN = uq('-refill');
    const q = new Queue(QN, { connection: CONNECTION });
    const completionTimes: number[] = [];
    const start = Date.now();

    // Bucket: capacity=2, refill=2/sec, cost=1 per job
    // First 2 fit. Third waits for refill (~500ms for 1 token at 2/sec)
    for (let i = 0; i < 3; i++) {
      await q.add(
        'refill-job',
        { i },
        {
          ordering: { key: 'refGrp', concurrency: 10, tokenBucket: { capacity: 2, refillRate: 2 } },
          cost: 1,
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        completionTimes.push(Date.now() - start);
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 15000;
    while (completionTimes.length < 3 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(completionTimes.length).toBe(3);
    completionTimes.sort((a, b) => a - b);
    // Third job should be delayed by refill time
    expect(completionTimes[2] - completionTimes[1]).toBeGreaterThan(200);
  }, 20000);

  // --- Mixed token-bucket and non-token-bucket groups ---

  it('mixed token-bucket and non-token-bucket jobs on same queue', async () => {
    const QN = uq('-mixed');
    const q = new Queue(QN, { connection: CONNECTION });
    let tbCompleted = 0;
    let normalCompleted = 0;

    // Token bucket group
    for (let i = 0; i < 3; i++) {
      await q.add(
        'tb-job',
        { tb: true },
        {
          ordering: { key: 'mixTbGrp', concurrency: 10, tokenBucket: { capacity: 10, refillRate: 10 } },
          cost: 1,
        },
      );
    }
    // Normal jobs (no ordering)
    for (let i = 0; i < 3; i++) {
      await q.add('normal-job', { tb: false });
    }

    const worker = new Worker(
      QN,
      async (job: any) => {
        if (job.data.tb) tbCompleted++;
        else normalCompleted++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 10000;
    while ((tbCompleted < 3 || normalCompleted < 3) && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(tbCompleted).toBe(3);
    expect(normalCompleted).toBe(3);
  }, 15000);

  // --- Token bucket without explicit concurrency defaults to sequential ---

  it('tokenBucket without concurrency defaults to sequential (concurrency=1)', async () => {
    const QN = uq('-tbseq');
    const q = new Queue(QN, { connection: CONNECTION });
    let peakConcurrent = 0;
    let currentConcurrent = 0;
    let completed = 0;

    for (let i = 0; i < 4; i++) {
      await q.add(
        'seq-job',
        { i },
        {
          ordering: { key: 'tbSeqGrp', tokenBucket: { capacity: 10, refillRate: 10 } },
          cost: 1,
        },
      );
    }

    const worker = new Worker(
      QN,
      async () => {
        currentConcurrent++;
        peakConcurrent = Math.max(peakConcurrent, currentConcurrent);
        await sleep(20);
        currentConcurrent--;
        completed++;
      },
      { connection: CONNECTION, concurrency: 10 },
    );

    const deadline = Date.now() + 10000;
    while (completed < 4 && Date.now() < deadline) await sleep(50);

    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);

    expect(peakConcurrent).toBe(1);
    expect(completed).toBe(4);
  }, 15000);

  // --- Group hash fields verification ---

  it('stores token bucket fields on group hash', async () => {
    const QN = uq('-fields');
    const q = new Queue(QN, { connection: CONNECTION });

    await q.add(
      'field-job',
      {},
      {
        ordering: { key: 'fieldGrp', concurrency: 3, tokenBucket: { capacity: 50, refillRate: 10 } },
        cost: 5,
      },
    );

    // Check group hash
    const keys = buildKeys(QN);
    const grpFields = await cleanupClient.hgetall(keys.group('fieldGrp'));
    const grp: Record<string, string> = {};
    if (grpFields) {
      for (const f of grpFields) grp[String(f.field)] = String(f.value);
    }

    expect(Number(grp.tbCapacity)).toBe(50000); // 50 * 1000 millitokens
    expect(Number(grp.tbRefillRate)).toBe(10000); // 10 * 1000 millitokens/sec
    expect(Number(grp.tbTokens)).toBeLessThanOrEqual(50000);
    expect(Number(grp.maxConcurrency)).toBe(3);

    // Check job hash has cost
    const jobId = '1';
    const jobCost = await cleanupClient.hget(keys.job(jobId), 'cost');
    expect(Number(String(jobCost))).toBe(5000); // 5 * 1000 millitokens

    // Cleanup
    const worker = new Worker(QN, async () => {}, { connection: CONNECTION });
    await sleep(500);
    await worker.close();
    await q.close();
    await flushQueue(cleanupClient, QN);
  }, 10000);

  // --- Obliterate cleans up ---

  it('obliterate cleans up group hash with token bucket fields', async () => {
    const QN = uq('-obl');
    const q = new Queue(QN, { connection: CONNECTION });

    await q.add(
      'obl-job',
      {},
      {
        ordering: { key: 'oblGrp', concurrency: 5, tokenBucket: { capacity: 20, refillRate: 5 } },
        cost: 2,
      },
    );

    const worker = new Worker(QN, async () => {}, { connection: CONNECTION });
    await sleep(500);
    await worker.close();

    await q.obliterate({ force: true });

    const keys = buildKeys(QN);
    const exists = await cleanupClient.exists([keys.group('oblGrp')]);
    expect(Number(exists)).toBe(0);

    await q.close();
  }, 10000);
});
