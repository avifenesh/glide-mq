/**
 * Integration tests for per-key ordering.
 *
 * Run: npx vitest run tests/ordering.test.ts
 */
import { it, expect, beforeAll, afterAll } from 'vitest';

const { Queue } = require('../dist/queue') as typeof import('../src/queue');
const { Worker } = require('../dist/worker') as typeof import('../src/worker');
const { buildKeys, keyPrefix } = require('../dist/utils') as typeof import('../src/utils');

import { describeEachMode, createCleanupClient, flushQueue, waitFor } from './helpers/fixture';

function createRng(seed = 0x1234abcd) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 0x100000000;
  };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

describeEachMode('Per-key ordering', (CONNECTION) => {
  const Q = 'test-ordering-' + Date.now();
  let queue: InstanceType<typeof Queue>;
  let cleanupClient: any;

  beforeAll(async () => {
    cleanupClient = await createCleanupClient(CONNECTION);
    queue = new Queue(Q, { connection: CONNECTION });
  });

  afterAll(async () => {
    await queue.close();
    await flushQueue(cleanupClient, Q);
    cleanupClient.close();
  });

  it('processes jobs sequentially for each ordering key under concurrency', async () => {
    const rng = createRng(0x44aa99);
    const accountCount = 10;
    const totalJobs = 240;
    const createdByAccount = new Map<string, number>();
    const events: { accountId: string; expectedSeq: number; payload: number }[] = [];

    for (let i = 0; i < totalJobs; i += 1) {
      const accountId = `acct-${Math.floor(rng() * accountCount)}`;
      const next = (createdByAccount.get(accountId) || 0) + 1;
      createdByAccount.set(accountId, next);
      events.push({ accountId, expectedSeq: next, payload: i });
    }

    await queue.addBulk(
      events.map((e) => ({
        name: 'ordered',
        data: e,
        opts: {
          ordering: { key: e.accountId },
          // Add heterogeneity to amplify out-of-order risk without ordering controls.
          priority: Math.floor(rng() * 6),
        },
      })),
    );

    const seenByAccount = new Map<string, number>();
    let violations = 0;
    let processed = 0;
    let worker: InstanceType<typeof Worker> | null = null;

    const done = new Promise<void>((resolve, reject) => {
      const timeout = setTimeout(() => reject(new Error('timeout')), 20000);
      worker = new Worker(
        Q,
        async (job: any) => {
          const accountId = String(job.data.accountId);
          const expectedSeq = Number(job.data.expectedSeq);
          const last = seenByAccount.get(accountId) || 0;
          if (expectedSeq !== last + 1) {
            violations += 1;
          }
          seenByAccount.set(accountId, Math.max(last, expectedSeq));
          processed += 1;
          if (processed >= totalJobs) {
            clearTimeout(timeout);
            resolve();
          }
          await sleep(2 + Math.floor(rng() * 9));
          return { ok: true };
        },
        { connection: CONNECTION, concurrency: 10, blockTimeout: 250, promotionInterval: 75 },
      );
      worker.on('error', () => {});
    });

    await done;
    if (worker) await worker.close(true);

    expect(violations).toBe(0);
    for (const [accountId, expectedFinal] of createdByAccount.entries()) {
      expect(seenByAccount.get(accountId)).toBe(expectedFinal);
    }
  }, 25000);

  it('deferActive does not recreate removed job hashes', async () => {
    const localQueueName = `test-ordering-defer-${Date.now()}`;
    const k = buildKeys(localQueueName);
    const missingJobId = '99999';
    const entryId = await cleanupClient.xadd(k.stream, ['jobId', missingJobId]);

    const result = await cleanupClient.fcall(
      'glidemq_deferActive',
      [k.stream, k.job(missingJobId), k.listActive],
      [missingJobId, String(entryId), 'workers'],
    );

    expect(Number(result)).toBe(0);

    const hash = await cleanupClient.hgetall(k.job(missingJobId));
    expect(hash).toEqual([]);

    const streamLen = await cleanupClient.xlen(k.stream);
    expect(Number(streamLen)).toBe(0);
  });

  it('remove of an unrun ordered job wakes a successor parked in groupq', async () => {
    const Q2 = 'test-order-remove-hole-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'remove-hole';
    const processed: string[] = [];

    const job1 = await q.add('task', { seq: 1 }, { delay: 60000, ordering: { key: groupKey } });
    const job2 = await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });
    expect(job1).not.toBeNull();
    expect(job2).not.toBeNull();

    const worker = new Worker(
      Q2,
      async (job: any) => {
        processed.push(job.id);
        return 'ok';
      },
      { connection: CONNECTION, concurrency: 1, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await waitFor(async () => String(await cleanupClient.hget(k.job(job2!.id), 'state')) === 'group-waiting', 5000);
    await job1!.remove();
    await waitFor(() => processed.includes(job2!.id), 8000);

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 20000);

  it('revoke of an unrun ordered job wakes a successor parked in groupq', async () => {
    const Q2 = 'test-order-revoke-hole-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'revoke-hole';
    const processed: string[] = [];

    const job1 = await q.add('task', { seq: 1 }, { delay: 60000, ordering: { key: groupKey } });
    const job2 = await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });
    expect(job1).not.toBeNull();
    expect(job2).not.toBeNull();

    const worker = new Worker(
      Q2,
      async (job: any) => {
        processed.push(job.id);
        return 'ok';
      },
      { connection: CONNECTION, concurrency: 1, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await waitFor(async () => String(await cleanupClient.hget(k.job(job2!.id), 'state')) === 'group-waiting', 5000);
    expect(await q.revoke(job1!.id)).toBe('revoked');
    expect(String(await cleanupClient.hget(k.meta, `orderdone:${groupKey}`))).toBe('1');
    await waitFor(() => processed.includes(job2!.id), 8000);

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 20000);

  it('revoke of a group-waiting ordered job advances the worker ordering gate', async () => {
    const Q2 = 'test-order-revoke-group-waiting-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'revoke-group-waiting';
    const processed: string[] = [];
    let releaseFirst!: () => void;
    const firstCanFinish = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    let firstStarted!: () => void;
    const firstStartedPromise = new Promise<void>((resolve) => {
      firstStarted = resolve;
    });

    const first = await q.add('task', { seq: 1 }, { ordering: { key: groupKey } });
    const revoked = await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });
    const successor = await q.add('task', { seq: 3 }, { ordering: { key: groupKey } });
    expect(first).not.toBeNull();
    expect(revoked).not.toBeNull();
    expect(successor).not.toBeNull();

    const worker = new Worker(
      Q2,
      async (job: any) => {
        if (job.id === first!.id) {
          firstStarted();
          await firstCanFinish;
        }
        processed.push(job.id);
      },
      { connection: CONNECTION, concurrency: 2, blockTimeout: 100, stalledInterval: 60000 },
    );
    worker.on('error', () => {});

    await firstStartedPromise;
    await waitFor(async () => String(await cleanupClient.hget(k.job(revoked!.id), 'state')) === 'group-waiting', 5000);
    expect(await q.revoke(revoked!.id)).toBe('revoked');
    releaseFirst();

    await waitFor(() => processed.includes(successor!.id), 8000);

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 20000);

  it.each([
    {
      name: 'delayed retry',
      transition: async (k: any, jobId: string, now: number) => {
        await cleanupClient.fcall(
          'glidemq_fail',
          [k.stream, k.failed, k.scheduled, k.events, k.job(jobId), k.metricsFailed],
          [jobId, '', 'retry', String(now), '3', '0', 'workers', '0', '0', '0', '0'],
        );
      },
    },
    {
      name: 'suspended job',
      transition: async (k: any, jobId: string, now: number) => {
        await cleanupClient.fcall(
          'glidemq_suspend',
          [k.job(jobId), k.stream, k.events, k.suspended],
          [jobId, '', 'workers', String(now), 'approval', '0', '0'],
        );
      },
    },
    {
      name: 'waiting-children job',
      transition: async (k: any, jobId: string, now: number) => {
        await cleanupClient.fcall(
          'glidemq_moveToWaitingChildren',
          [k.job(jobId), k.stream, k.events],
          [jobId, '', 'workers', String(now), '0'],
        );
      },
    },
  ])(
    'removing an ordered $name releases its held group slot',
    async ({ transition }) => {
      const Q2 = `test-order-held-slot-remove-${Date.now()}`;
      const q = new Queue(Q2, { connection: CONNECTION });
      const k = buildKeys(Q2);
      const groupKey = 'held-slot-remove';
      const now = Date.now();

      const held = await q.add('held', { seq: 1 }, { ordering: { key: groupKey, concurrency: 1 } });
      const successor = await q.add('successor', { seq: 2 }, { ordering: { key: groupKey, concurrency: 1 } });
      expect(held).not.toBeNull();
      expect(successor).not.toBeNull();

      await cleanupClient.hset(k.job(held!.id), {
        state: 'active',
        groupKey,
        orderingKey: groupKey,
        orderingSeq: '1',
        processedOn: String(now),
      });
      await cleanupClient.hset(k.job(successor!.id), {
        state: 'group-waiting',
        groupKey,
        orderingKey: groupKey,
        orderingSeq: '2',
      });
      await cleanupClient.hset(k.group(groupKey), {
        active: '1',
        maxConcurrency: '1',
        nextSeq: '2',
      });
      await cleanupClient.zadd(k.groupq(groupKey), [{ element: successor!.id, score: 2 }]);

      await transition(k, held!.id, now);
      await cleanupClient.fcall(
        'glidemq_removeJob',
        [k.job(held!.id), k.stream, k.scheduled, k.completed, k.failed, k.events, k.log(held!.id)],
        [held!.id],
      );

      expect(String(await cleanupClient.hget(k.group(groupKey), 'active'))).toBe('0');
      expect(String(await cleanupClient.hget(k.job(successor!.id), 'state'))).toBe('waiting');

      await q.close();
      await flushQueue(cleanupClient, Q2);
    },
    15000,
  );

  it('TTL of an unrun ordered job wakes a successor parked in groupq', async () => {
    const Q2 = 'test-order-ttl-hole-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'ttl-hole';
    const processed: string[] = [];

    const job1 = await q.add('task', { seq: 1 }, { delay: 400, ttl: 50, ordering: { key: groupKey } });
    const job2 = await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });
    expect(job1).not.toBeNull();
    expect(job2).not.toBeNull();

    const worker = new Worker(
      Q2,
      async (job: any) => {
        processed.push(job.id);
        return 'ok';
      },
      {
        connection: CONNECTION,
        concurrency: 1,
        blockTimeout: 100,
        stalledInterval: 60000,
        promotionInterval: 200,
      },
    );
    worker.on('error', () => {});

    await waitFor(async () => String(await cleanupClient.hget(k.job(job2!.id), 'state')) === 'group-waiting', 5000);
    await waitFor(() => processed.includes(job2!.id), 8000);

    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 20000);

  it('rateLimitGroup requeue keeps the ordered slot so the next seq cannot run in parallel', async () => {
    const Q2 = 'test-order-rlg-slot-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const groupKey = 'rlg-slot';
    let concurrent = 0;
    let maxConcurrent = 0;
    let done = 0;
    const firstSeen = new Set<string>();

    await q.add('task', { seq: 1 }, { ordering: { key: groupKey } });
    await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });

    const worker = new Worker(
      Q2,
      async (job: any) => {
        if (job.data.seq === 1 && !firstSeen.has(job.id)) {
          firstSeen.add(job.id);
          await job.rateLimitGroup(200);
        }
        concurrent += 1;
        maxConcurrent = Math.max(maxConcurrent, concurrent);
        await sleep(150);
        concurrent -= 1;
        done += 1;
        return 'ok';
      },
      {
        connection: CONNECTION,
        concurrency: 2,
        blockTimeout: 100,
        stalledInterval: 60000,
        promotionInterval: 100,
      },
    );
    worker.on('error', () => {});

    await waitFor(() => done >= 2, 8000);
    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
    expect(maxConcurrent).toBe(1);
  }, 20000);

  it('keeps retained-return slots separate from user ordering-key hashes', async () => {
    const Q2 = 'test-order-return-key-namespace-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const now = Date.now();

    try {
      const conflicting = await q.add('conflicting', {}, { ordering: { key: 'return:X' } });
      const returning = await q.add('returning', {}, { ordering: { key: 'X' } });
      expect(conflicting).not.toBeNull();
      expect(returning).not.toBeNull();

      await cleanupClient.hset(k.job(returning!.id), { state: 'active', processedOn: String(now) });

      await expect(
        cleanupClient.fcall(
          'glidemq_rateLimitGroup',
          [k.job(returning!.id), k.stream],
          [returning!.id, '', 'workers', '1000', String(now), '0', 'requeue', 'back', 'max'],
        ),
      ).resolves.toBe(String(now + 1000));
      expect(await cleanupClient.hget(k.group('return:X'), 'maxConcurrency')).toBe('1');
    } finally {
      await q.close();
      await flushQueue(cleanupClient, Q2);
    }
  }, 10000);

  it('migrates and resumes a v115 retained-return slot', async () => {
    const Q2 = 'test-order-return-key-legacy-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const now = Date.now();
    const groupKey = 'legacy-returner';
    const legacyReturningKey = `${keyPrefix('glide', Q2)}:group:return:${groupKey}`;

    try {
      const returning = await q.add('returning', {}, { ordering: { key: groupKey } });
      expect(returning).not.toBeNull();
      await cleanupClient.hset(k.job(returning!.id), { state: 'group-waiting' });
      await cleanupClient.zadd(k.groupq(groupKey), [{ element: returning!.id, score: 1 }]);
      await cleanupClient.zadd(legacyReturningKey, [{ element: returning!.id, score: 1 }]);
      await cleanupClient.hset(k.group(groupKey), { active: '1' });
      await cleanupClient.zadd(k.ratelimited, [{ element: groupKey, score: now }]);

      await expect(
        cleanupClient.fcall('glidemq_promoteRateLimited', [k.ratelimited, k.stream], [String(now)]),
      ).resolves.toBe(1);
      expect(String(await cleanupClient.hget(k.job(returning!.id), 'state'))).toBe('waiting');
      expect(await cleanupClient.type(legacyReturningKey)).toBe('none');
    } finally {
      await q.close();
      await flushQueue(cleanupClient, Q2);
    }
  }, 10000);

  it('completeAndFetchNext parks a priority group job when the group rate window is full', async () => {
    const Q2 = 'test-caf-pri-rate-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const now = Date.now();

    const current = await q.add('current', { n: 1 });
    const pri = await q.add(
      'priority',
      { seq: 1 },
      {
        ordering: { key: 'pri-rate', rateLimit: { max: 1, duration: 10000 } },
      },
    );
    expect(current).not.toBeNull();
    expect(pri).not.toBeNull();

    await cleanupClient.lpush(k.priority, [pri!.id]);

    await cleanupClient.xgroupCreate(k.stream, 'workers', '0', { mkStream: true });
    await cleanupClient.hset(k.job(current!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.group('pri-rate'), {
      rateMax: '1',
      rateDuration: '10000',
      rateWindowStart: String(now),
      rateCount: '1',
    });

    const result = await cleanupClient.fcall(
      'glidemq_completeAndFetchNext',
      [k.stream, k.completed, k.events, k.job(current!.id), k.metricsCompleted],
      [
        current!.id,
        '',
        'ok',
        String(now),
        'workers',
        'c1',
        '0',
        '0',
        '0',
        '',
        '',
        '__',
        '',
        '__',
        '0',
        '',
        '0',
        '1',
        '1',
      ],
    );
    const tag = Array.isArray(result) ? String(result[0]) : String(result);
    expect(tag).toBe('NEXT_NONE');
    expect(String(await cleanupClient.hget(k.job(pri!.id), 'state'))).toBe('group-waiting');

    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 15000);

  it('rateLimitGroup fail keeps successors parked until the pause expires', async () => {
    const Q2 = 'test-order-rlg-fail-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const groupKey = 'rlg-fail';
    const pauseMs = 400;
    let seq2StartedAt = 0;
    let seq1LimitedAt = 0;
    let seq1Id = '';
    let seq2Done = 0;
    const firstSeen = new Set<string>();

    await q.add('task', { seq: 1 }, { ordering: { key: groupKey } });
    await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });

    const worker = new Worker(
      Q2,
      async (job: any) => {
        if (job.data.seq === 1 && !firstSeen.has(job.id)) {
          firstSeen.add(job.id);
          seq1Id = job.id;
          seq1LimitedAt = Date.now();
          await job.rateLimitGroup(pauseMs, { currentJob: 'fail' });
        }
        if (job.data.seq === 2) seq2StartedAt = Date.now();
        return 'ok';
      },
      {
        connection: CONNECTION,
        concurrency: 2,
        blockTimeout: 100,
        stalledInterval: 60000,
        promotionInterval: 100,
      },
    );
    worker.on('error', () => {});
    worker.on('completed', (job: any) => {
      if (job?.data?.seq === 2) seq2Done += 1;
    });

    await waitFor(() => seq2Done >= 1, 8000);
    await worker.close(true);
    const seq1State = String(await cleanupClient.hget(buildKeys(Q2).job(seq1Id), 'state'));
    await q.close();
    await flushQueue(cleanupClient, Q2);
    expect(seq1State).toBe('failed');
    expect(seq2StartedAt).toBeGreaterThan(0);
    expect(seq2StartedAt - seq1LimitedAt).toBeGreaterThanOrEqual(pauseMs - 80);
  }, 20000);

  it('rateLimitGroup requeue at back still resumes the returning ordered job', async () => {
    const Q2 = 'test-order-rlg-back-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const groupKey = 'rlg-back';
    let concurrent = 0;
    let maxConcurrent = 0;
    let done = 0;
    const firstSeen = new Set<string>();

    await q.add('task', { seq: 1 }, { ordering: { key: groupKey } });
    await q.add('task', { seq: 2 }, { ordering: { key: groupKey } });

    const worker = new Worker(
      Q2,
      async (job: any) => {
        if (job.data.seq === 1 && !firstSeen.has(job.id)) {
          firstSeen.add(job.id);
          await job.rateLimitGroup(200, { requeuePosition: 'back' });
        }
        concurrent += 1;
        maxConcurrent = Math.max(maxConcurrent, concurrent);
        await sleep(150);
        concurrent -= 1;
        done += 1;
        return 'ok';
      },
      {
        connection: CONNECTION,
        concurrency: 2,
        blockTimeout: 100,
        stalledInterval: 60000,
        promotionInterval: 100,
      },
    );
    worker.on('error', () => {});

    await waitFor(() => done >= 2, 8000);
    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
    expect(maxConcurrent).toBe(1);
    expect(done).toBe(2);
  }, 20000);

  it('keeps an over-cost back returner parked until its token bucket refills', async () => {
    const Q2 = 'test-order-rlg-back-token-bucket-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'rlg-back-token-bucket';
    const now = Date.now();

    const returning = await q.add(
      'returning',
      { seq: 1 },
      {
        ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 5, refillRate: 1 } },
        cost: 4.5,
      },
    );
    const successor = await q.add(
      'successor',
      { seq: 2 },
      {
        ordering: { key: groupKey, concurrency: 1, tokenBucket: { capacity: 5, refillRate: 1 } },
        cost: 0.1,
      },
    );
    expect(returning).not.toBeNull();
    expect(successor).not.toBeNull();

    await cleanupClient.hset(k.job(returning!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.job(successor!.id), { state: 'group-waiting' });
    await cleanupClient.zadd(k.groupq(groupKey), [{ element: successor!.id, score: 2 }]);
    await cleanupClient.hset(k.group(groupKey), {
      active: '1',
      nextSeq: '2',
      tbCapacity: '5000',
      tbTokens: '500',
      tbRefillRate: '1000',
      tbLastRefill: String(now),
      tbRefillRemainder: '0',
    });

    await cleanupClient.fcall(
      'glidemq_rateLimitGroup',
      [k.job(returning!.id), k.stream],
      [returning!.id, '', 'workers', '1000', String(now), '0', 'requeue', 'back', 'max'],
    );
    const resumeAt = now + 1000;
    await cleanupClient.fcall('glidemq_promoteRateLimited', [k.ratelimited, k.stream], [String(resumeAt)]);

    // This is how the worker will activate a returner only after promotion.
    if (String(await cleanupClient.hget(k.job(returning!.id), 'state')) === 'waiting') {
      await cleanupClient.fcall(
        'glidemq_moveToActive',
        [k.job(returning!.id), k.stream],
        [String(resumeAt), '', 'workers', returning!.id],
      );
    }

    expect(Number(await cleanupClient.hget(k.group(groupKey), 'tbTokens'))).toBeGreaterThanOrEqual(0);
    expect(String(await cleanupClient.hget(k.job(returning!.id), 'state'))).toBe('group-waiting');
    expect(Number(await cleanupClient.zscore(k.ratelimited, groupKey))).toBeGreaterThan(resumeAt);

    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 10000);

  it('rateLimitGroup back resumes a returning job beyond the promotion scan window', async () => {
    const Q2 = 'test-order-rlg-back-deep-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'rlg-back-deep';
    const totalJobs = 260;
    let firstSeen = false;
    let resumed = false;
    let done = 0;
    let firstJobId = '';
    let resolveLimited!: () => void;
    const limited = new Promise<void>((resolve) => {
      resolveLimited = resolve;
    });

    await q.addBulk(
      Array.from({ length: totalJobs }, (_, i) => ({
        name: 'task',
        data: { seq: i + 1 },
        opts: { ordering: { key: groupKey, concurrency: 1 } },
      })),
    );

    const worker = new Worker(
      Q2,
      async (job: any) => {
        if (job.data.seq === 1 && !firstSeen) {
          firstSeen = true;
          firstJobId = job.id;
          await waitFor(async () => Number(await cleanupClient.zcard(k.groupq(groupKey))) >= totalJobs - 1, 10000);
          try {
            await job.rateLimitGroup(10000, { requeuePosition: 'back' });
          } finally {
            resolveLimited();
          }
        }
        if (job.data.seq === 1) resumed = true;
        done += 1;
        return 'ok';
      },
      {
        connection: CONNECTION,
        concurrency: 4,
        blockTimeout: 100,
        stalledInterval: 60000,
        promotionInterval: 100,
      },
    );
    worker.on('error', () => {});

    await limited;
    const firstWindow = await cleanupClient.zrange(k.groupq(groupKey), { start: 0, end: 128 });
    expect(firstWindow.map(String)).not.toContain(firstJobId);
    await cleanupClient.fcall('glidemq_promoteRateLimited', [k.ratelimited, k.stream], [String(Date.now() + 10001)]);
    await waitFor(() => done === totalJobs, 15000);
    await worker.close(true);
    await q.close();
    await flushQueue(cleanupClient, Q2);
    expect(firstSeen).toBe(true);
    expect(resumed).toBe(true);
  }, 20000);

  it('releases a retained ordered slot when a parked returner is revoked', async () => {
    const Q2 = 'test-order-retained-revoke-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'retained-revoke';
    const now = Date.now();

    const returning = await q.add('returning', { seq: 1 }, { ordering: { key: groupKey, concurrency: 1 } });
    const successor = await q.add('successor', { seq: 2 }, { ordering: { key: groupKey, concurrency: 1 } });
    expect(returning).not.toBeNull();
    expect(successor).not.toBeNull();

    await cleanupClient.hset(k.job(returning!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.job(successor!.id), { state: 'group-waiting' });
    await cleanupClient.zadd(k.groupq(groupKey), [{ element: successor!.id, score: 2 }]);
    await cleanupClient.hset(k.group(groupKey), { active: '1', nextSeq: '2' });
    await cleanupClient.fcall(
      'glidemq_rateLimitGroup',
      [k.job(returning!.id), k.stream],
      [returning!.id, '', 'workers', '1000', String(now), '0', 'requeue', 'back', 'max'],
    );

    expect(await q.revoke(returning!.id)).toBe('revoked');
    expect(String(await cleanupClient.hget(k.group(groupKey), 'active'))).toBe('0');
    await cleanupClient.fcall('glidemq_promoteRateLimited', [k.ratelimited, k.stream], [String(now + 1001)]);
    expect(String(await cleanupClient.hget(k.job(successor!.id), 'state'))).toBe('waiting');

    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 10000);

  it('resumes every concurrent retained ordered returner before successors', async () => {
    const Q2 = 'test-order-retained-multiple-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const groupKey = 'retained-multiple';
    const now = Date.now();

    const first = await q.add('first', { seq: 1 }, { ordering: { key: groupKey, concurrency: 2 } });
    const second = await q.add('second', { seq: 2 }, { ordering: { key: groupKey, concurrency: 2 } });
    const successor = await q.add('successor', { seq: 3 }, { ordering: { key: groupKey, concurrency: 2 } });
    expect(first).not.toBeNull();
    expect(second).not.toBeNull();
    expect(successor).not.toBeNull();

    await cleanupClient.hset(k.job(first!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.job(second!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.job(successor!.id), { state: 'group-waiting' });
    await cleanupClient.zadd(k.groupq(groupKey), [{ element: successor!.id, score: 3 }]);
    await cleanupClient.hset(k.group(groupKey), { active: '2', nextSeq: '3' });

    for (const job of [first, second]) {
      await cleanupClient.fcall(
        'glidemq_rateLimitGroup',
        [k.job(job!.id), k.stream],
        [job!.id, '', 'workers', '1000', String(now), '0', 'requeue', 'back', 'max'],
      );
    }

    await cleanupClient.fcall('glidemq_promoteRateLimited', [k.ratelimited, k.stream], [String(now + 1001)]);
    expect(String(await cleanupClient.hget(k.job(first!.id), 'state'))).toBe('waiting');
    expect(String(await cleanupClient.hget(k.job(second!.id), 'state'))).toBe('waiting');
    expect(String(await cleanupClient.hget(k.job(successor!.id), 'state'))).toBe('group-waiting');

    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 10000);

  it('completeAndFetchNext closes the ordering hole when a priority job exceeds token-bucket capacity', async () => {
    const Q2 = 'test-caf-pri-tb-hole-' + Date.now();
    const q = new Queue(Q2, { connection: CONNECTION });
    const k = buildKeys(Q2);
    const now = Date.now();

    const current = await q.add('current', { n: 1 });
    const pri = await q.add(
      'priority',
      { seq: 1 },
      {
        ordering: { key: 'pri-tb', tokenBucket: { capacity: 10, refillRate: 10 } },
        cost: 5,
      },
    );
    const next = await q.add(
      'priority',
      { seq: 2 },
      {
        ordering: { key: 'pri-tb', tokenBucket: { capacity: 10, refillRate: 10 } },
        cost: 1,
      },
    );
    expect(current).not.toBeNull();
    expect(pri).not.toBeNull();
    expect(next).not.toBeNull();

    await cleanupClient.lpush(k.priority, [pri!.id]);
    await cleanupClient.xgroupCreate(k.stream, 'workers', '0', { mkStream: true });
    // Claim the fixture's stream entries elsewhere so this call exercises only
    // the priority-list path (the completed current job must not be re-read).
    await cleanupClient.xreadgroup('workers', 'other', { [k.stream]: '>' }, { count: 3 });
    await cleanupClient.hset(k.job(current!.id), { state: 'active', processedOn: String(now) });
    await cleanupClient.hset(k.group('pri-tb'), { tbCapacity: '1', tbTokens: '1', tbRefillRate: '1' });

    const result = await cleanupClient.fcall(
      'glidemq_completeAndFetchNext',
      [k.stream, k.completed, k.events, k.job(current!.id), k.metricsCompleted],
      [
        current!.id,
        '',
        'ok',
        String(now),
        'workers',
        'c1',
        '0',
        '0',
        '0',
        '',
        '',
        '__',
        '',
        '__',
        '0',
        '',
        '0',
        '0',
        '0',
      ],
    );
    const tag = Array.isArray(result) ? String(result[0]) : String(result);
    expect(['NEXT_NONE', 'NEXT_HASH']).toContain(tag);
    expect(String(await cleanupClient.hget(k.job(pri!.id), 'state'))).toBe('failed');
    expect(String(await cleanupClient.hget(k.meta, 'orderdone:pri-tb'))).toBe('1');
    const failedMetrics = await cleanupClient.hgetall(k.metricsFailed);
    const failedCountFields: Record<string, string> = {};
    if (failedMetrics) {
      for (const f of failedMetrics) failedCountFields[String(f.field)] = String(f.value);
    }
    expect(Object.entries(failedCountFields).some(([field, value]) => field.endsWith(':c') && Number(value) > 0)).toBe(
      true,
    );
    const nextState = String(await cleanupClient.hget(k.job(next!.id), 'state'));
    expect(['waiting', 'active', 'completed', 'group-waiting']).toContain(nextState);
    if (nextState === 'group-waiting') {
      const nextSeq = Number(await cleanupClient.hget(k.group('pri-tb'), 'nextSeq'));
      expect(nextSeq).toBeGreaterThan(1);
    }

    await q.close();
    await flushQueue(cleanupClient, Q2);
  }, 15000);

  // B (seq 2) reaches a worker before A (seq 1) and parks. Once A starts, B is next in
  // line and must not wait for A to finish while the group has free slots.
  it('runs a parked successor beside its predecessor when the group has free slots', async () => {
    const Q2 = `${Q}-wake-beside`;
    const k = buildKeys(Q2);
    const q = new Queue(Q2, { connection: CONNECTION });
    const ordering = { key: 'g', concurrency: 2 };
    let bRan = false;
    let bRanBesideA = false;
    let worker: InstanceType<typeof Worker> | undefined;
    try {
      const a = await q.add('A', {}, { delay: 60_000, ordering });
      const b = await q.add('B', {}, { ordering });
      worker = new Worker(
        Q2,
        async (job: any) => {
          if (job.name === 'B') {
            bRan = true;
            return;
          }
          await waitFor(() => bRan, 3000, 25);
          bRanBesideA = true;
        },
        { connection: CONNECTION, concurrency: 2, blockTimeout: 100, promotionInterval: 100 },
      );
      worker.on('error', () => {});
      await waitFor(async () => String(await cleanupClient.hget(k.job(b!.id), 'state')) === 'group-waiting', 5000, 25);
      await a!.promote();
      await waitFor(() => bRanBesideA, 5000, 25);
    } finally {
      await worker?.close(true);
      await q.close();
      await flushQueue(cleanupClient, Q2);
    }
  }, 15000);

  it.each([
    ['a worker claim', false, 0],
    ['fetch-next from the stream', true, 0],
    ['fetch-next from the priority list', true, 5],
  ])(
    'runs a parked successor after its predecessor suspends, activated by %s',
    async (_path, viaFetchNext, priority) => {
      const Q2 = `${Q}-wake-suspend-${viaFetchNext}-${priority}`;
      const k = buildKeys(Q2);
      const q = new Queue(Q2, { connection: CONNECTION });
      const ordering = { key: 'g', concurrency: 2 };
      const processed: string[] = [];
      let worker: InstanceType<typeof Worker> | undefined;
      try {
        const a = await q.add('A', {}, { delay: 60_000, priority, ordering });
        const b = await q.add('B', {}, { ordering });
        worker = new Worker(
          Q2,
          async (job: any) => {
            processed.push(job.name);
            // Completing this job fetches A in the same call.
            if (job.name === 'trigger') await a!.promote();
            if (job.name === 'A') await job.suspend();
          },
          { connection: CONNECTION, concurrency: 1, blockTimeout: 100, promotionInterval: 100 },
        );
        worker.on('error', () => {});
        await waitFor(
          async () => String(await cleanupClient.hget(k.job(b!.id), 'state')) === 'group-waiting',
          5000,
          25,
        );
        if (viaFetchNext) await q.add('trigger', {});
        else await a!.promote();
        await waitFor(() => processed.includes('B'), 5000, 25);
        expect(processed).toEqual(viaFetchNext ? ['trigger', 'A', 'B'] : ['A', 'B']);
        expect(String(await cleanupClient.hget(k.job(a!.id), 'state'))).toBe('suspended');
      } finally {
        await worker?.close(true);
        await q.close();
        await flushQueue(cleanupClient, Q2);
      }
    },
    15000,
  );

  it('removing ordered jobs leaves no skip marker that nextSeq has already passed', async () => {
    const Q2 = `${Q}-stale-skips`;
    const k = buildKeys(Q2);
    const q = new Queue(Q2, { connection: CONNECTION });
    const ordering = { key: 'g', concurrency: 1 };
    const processed: string[] = [];
    const skipMarkers = async () =>
      (await cleanupClient.hgetall(k.group('g')))
        .map((f: any) => String(f.field))
        .filter((f: string) => f.startsWith('skip:'));
    let worker: InstanceType<typeof Worker> | undefined;
    try {
      const finished = [await q.add('a', {}, { ordering }), await q.add('b', {}, { ordering })];
      const neverRuns = await q.add('c', {}, { delay: 60_000, ordering });
      worker = new Worker(Q2, async (job: any) => void processed.push(job.name), {
        connection: CONNECTION,
        blockTimeout: 100,
      });
      worker.on('error', () => {});
      await waitFor(
        async () => String(await cleanupClient.hget(k.job(finished[1]!.id), 'state')) === 'completed',
        5000,
        25,
      );

      for (const job of finished) await job!.remove();
      expect(await skipMarkers()).toEqual([]);

      // A job that never ran still needs its marker, or its successor would never start.
      await neverRuns!.remove();
      expect(await skipMarkers()).toEqual(['skip:3']);
      await q.add('d', {}, { ordering });
      await waitFor(() => processed.includes('d'), 5000, 25);
      expect(await skipMarkers()).toEqual([]);
    } finally {
      await worker?.close(true);
      await q.close();
      await flushQueue(cleanupClient, Q2);
    }
  }, 15000);
});

// A worker that claims a job while it pauses or closes hands the job back (deferActive with
// undoGroupClaim). Waking a parked successor at the claim must not change what that undo restores.
describeEachMode('Ordered activation wakes a successor without side effects', (CONNECTION) => {
  const fns = require('../dist/functions/index') as typeof import('../src/functions/index');
  const ordering = { key: 'g', concurrency: 2 };
  let client: any;

  beforeAll(async () => {
    client = await createCleanupClient(CONNECTION);
  });

  afterAll(() => client.close());

  async function claimNext(k: ReturnType<typeof buildKeys>): Promise<{ id: string; entryId: string; result: any }> {
    const entries = await client.xreadgroup(fns.CONSUMER_GROUP, 'c', { [k.stream]: '>' }, { count: 1 });
    const [entryId, fields] = Object.entries(entries[0].value)[0] as [string, [any, any][]];
    const id = String(fields.find(([field]) => String(field) === 'jobId')![1]);
    const result = await fns.moveToActive(client, k, id, Date.now(), k.stream, entryId, fns.CONSUMER_GROUP);
    return { id, entryId, result };
  }

  // A (seq 1) is claimed by a chain call and handed back while C (seq 3) is parked behind the
  // skip marker of a removed job (seq 2).
  async function handBackBeforeSkip(
    q: InstanceType<typeof Queue>,
    k: ReturnType<typeof buildKeys>,
    beforeHandBack?: () => Promise<void>,
  ) {
    await client.xgroupCreate(k.stream, fns.CONSUMER_GROUP, '0', { mkStream: true });
    const a = await q.add('A', {}, { ordering, delay: 60_000 });
    const gap = await q.add('gap', {}, { ordering, delay: 60_000 });
    const c = await q.add('C', {}, { ordering });
    expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
    await gap!.remove();
    await q.add('trigger', {});
    const trigger = await claimNext(k);
    await a!.promote();
    const group = fns.CONSUMER_GROUP;
    const chain = await fns.completeAndFetchNext(
      client,
      k,
      trigger.id,
      trigger.entryId,
      'null',
      Date.now(),
      group,
      'c',
    );
    expect(chain.nextJobId).toBe(a!.id);
    await beforeHandBack?.();
    await fns.deferActive(client, k, a!.id, chain.nextEntryId!, group, undefined, {
      pausedRestore: true,
      undoGroupClaim: true,
    });
    return { a: a!, c: c! };
  }

  it('keeps a handed-back job ahead of the successor its claim woke', async () => {
    const Q = 'test-order-handback-' + Date.now();
    const k = buildKeys(Q);
    const q = new Queue(Q, { connection: CONNECTION });
    try {
      const { a, c } = await handBackBeforeSkip(q, k);
      const started: string[] = [];
      while (started.length < 2) {
        const { id, entryId, result } = await claimNext(k);
        if (typeof result !== 'object') continue;
        started.push(id);
        await fns.completeJob(client, k, id, entryId, 'null', Date.now(), fns.CONSUMER_GROUP);
      }
      expect(started).toEqual([a.id, c.id]);
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }, 15000);

  it('keeps a handed-back job first when another gate consumed the skip markers behind it', async () => {
    const Q = 'test-order-handback-gate-' + Date.now();
    const k = buildKeys(Q);
    const q = new Queue(Q, { connection: CONNECTION });
    try {
      let dId = '';
      // D (seq 4) reaches the gate before C is claimed, as a list job does.
      const { a, c } = await handBackBeforeSkip(q, k, async () => {
        const d = await q.add('D', {}, { ordering, delay: 60_000 });
        dId = d!.id;
        await client.hset(k.job(dId), { state: 'waiting' });
        expect(await fns.moveToActive(client, k, dId, Date.now(), k.stream, '', fns.CONSUMER_GROUP)).toBe(
          'GROUP_ORDERED',
        );
        expect(String(await client.hget(k.group('g'), 'nextSeq'))).toBe('3');
      });
      expect(String(await client.hget(k.group('g'), 'nextSeq'))).toBe('1');
      expect(String(await client.hget(k.group('g'), 'active'))).toBe('0');
      const started: string[] = [];
      while (started.length < 3) {
        const { id, entryId, result } = await claimNext(k);
        if (typeof result !== 'object') continue;
        started.push(id);
        await fns.completeJob(client, k, id, entryId, 'null', Date.now(), fns.CONSUMER_GROUP);
      }
      expect(started).toEqual([a.id, c.id, dId]);
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }, 15000);

  it('frees the group slot when a handed-back job behind nextSeq is removed', async () => {
    const Q = 'test-order-handback-slot-' + Date.now();
    const k = buildKeys(Q);
    const q = new Queue(Q, { connection: CONNECTION });
    try {
      await client.xgroupCreate(k.stream, fns.CONSUMER_GROUP, '0', { mkStream: true });
      const a = await q.add('A', {}, { ordering });
      await q.add('B', {}, { ordering });
      const claimA = await claimNext(k);
      // B starts beside A before A is handed back.
      const claimB = await claimNext(k);
      await fns.deferActive(client, k, claimA.id, claimA.entryId, fns.CONSUMER_GROUP, undefined, {
        pausedRestore: true,
        undoGroupClaim: true,
      });
      await a!.remove();
      await fns.completeJob(client, k, claimB.id, claimB.entryId, 'null', Date.now(), fns.CONSUMER_GROUP);
      expect(String(await client.hget(k.group('g'), 'active'))).toBe('0');
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }, 15000);

  const bucket = (capacity: number) => ({ key: 'g', concurrency: 3, tokenBucket: { capacity, refillRate: 1000 } });

  it.each([false, true])(
    'copies a parked successor that no longer fits the token bucket to the DLQ (another job parks: %s)',
    async (laterJob) => {
      const Q = `test-order-wake-dlq-${laterJob}-${Date.now()}`;
      const DLQ = `${Q}-dlq`;
      const k = buildKeys(Q);
      const q = new Queue(Q, { connection: CONNECTION });
      const dlq = new Queue(DLQ, { connection: CONNECTION });
      const stateOf = async (id: string) => String(await client.hget(k.job(id), 'state'));
      let worker: InstanceType<typeof Worker> | undefined;
      try {
        const a = await q.add('A', {}, { ordering: bucket(100), cost: 1, delay: 60_000 });
        const b = await q.add('B', {}, { ordering: bucket(100), cost: 50 });
        worker = new Worker(
          Q,
          async (job: any) => {
            // A job that parks while A runs wakes the group too.
            if (job.name === 'A' && laterJob) {
              await q.add('D', {}, { ordering: bucket(10), cost: 1 });
              await waitFor(async () => (await stateOf(b!.id)) === 'failed', 3000, 25);
            }
          },
          { connection: CONNECTION, concurrency: 2, blockTimeout: 100, deadLetterQueue: { name: DLQ } },
        );
        worker.on('error', () => {});
        await waitFor(async () => (await stateOf(b!.id)) === 'group-waiting', 5000, 25);
        // A smaller bucket makes the parked B unrunnable.
        await q.add('later', {}, { ordering: bucket(10), cost: 1, delay: 60_000 });
        await a!.promote();
        await waitFor(async () => (await stateOf(b!.id)) === 'failed', 5000, 25);
        await waitFor(async () => (await dlq.getJobCounts()).waiting === 1, 3000, 25);
      } finally {
        await worker?.close(true);
        await q.close();
        await dlq.close();
        await flushQueue(client, Q);
        await flushQueue(client, DLQ);
      }
    },
    15000,
  );

  it.each([false, true])(
    'wakes a job parked behind one that no longer fits the token bucket (predecessor claimed by a chain call: %s)',
    async (viaChain) => {
      const Q = `test-order-wake-behind-${viaChain}-${Date.now()}`;
      const k = buildKeys(Q);
      const q = new Queue(Q, { connection: CONNECTION });
      const group = fns.CONSUMER_GROUP;
      try {
        await client.xgroupCreate(k.stream, group, '0', { mkStream: true });
        const a = await q.add('A', {}, { ordering: bucket(100), cost: 1, delay: 60_000 });
        const b = await q.add('B', {}, { ordering: bucket(100), cost: 50 });
        const c = await q.add('C', {}, { ordering: bucket(10), cost: 1 });
        expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
        expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
        if (viaChain) {
          await q.add('trigger', {});
          const t = await claimNext(k);
          await a!.promote();
          const chain = await fns.completeAndFetchNext(client, k, t.id, t.entryId, 'null', Date.now(), group, 'c');
          expect(chain.nextJobId).toBe(a!.id);
          expect(chain.failedActivations.map((f) => f.jobId)).toEqual([b!.id]);
        } else {
          await a!.promote();
          const claimA = await claimNext(k);
          await fns.suspendJob(client, k, claimA.id, claimA.entryId, group, Date.now());
          expect(await claimNext(k)).toMatchObject({ id: b!.id, result: 'ERR:COST_EXCEEDS_CAPACITY' });
        }
        const failures = (await q.getMetrics('failed')).data;
        expect(failures.reduce((sum, point) => sum + point.count, 0)).toBe(1);
        let claimC = await claimNext(k);
        // C reached the stream with B and parked at the gate before B failed.
        if (claimC.result === 'GROUP_ORDERED') claimC = await claimNext(k);
        expect(claimC.id).toBe(c!.id);
        expect(claimC.result).toMatchObject({ name: 'C' });
      } finally {
        await q.close();
        await flushQueue(client, Q);
      }
    },
    15000,
  );

  it('leaves a returning job that no longer fits the token bucket to its own claim', async () => {
    const Q = 'test-order-sweep-returner-' + Date.now();
    const k = buildKeys(Q);
    const q = new Queue(Q, { connection: CONNECTION });
    const group = fns.CONSUMER_GROUP;
    try {
      await client.xgroupCreate(k.stream, group, '0', { mkStream: true });
      const a = await q.add('A', {}, { ordering: bucket(100), cost: 50 });
      const claimA = await claimNext(k);
      const now = Date.now();
      await fns.rateLimitGroup(client, k, a!.id, claimA.entryId, 1, now, group);
      await q.add('later', {}, { ordering: bucket(10), cost: 1, delay: 60_000 });
      expect(await fns.promoteRateLimited(client, k, now + 10)).toBe(1);
      expect(await claimNext(k)).toMatchObject({ id: a!.id, result: 'ERR:COST_EXCEEDS_CAPACITY' });
      expect(String(await client.hget(k.group('g'), 'active'))).toBe('0');
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }, 15000);

  const undo = { pausedRestore: true, undoGroupClaim: true };

  async function groupFields(k: ReturnType<typeof buildKeys>): Promise<Record<string, string>> {
    const fields = await client.hgetall(k.group('g'));
    return Object.fromEntries(fields.map((f: any) => [String(f.field), String(f.value)]));
  }

  // Claims and completes until `count` jobs have started. Returns their IDs in start order.
  async function startOrder(k: ReturnType<typeof buildKeys>, count: number): Promise<string[]> {
    const started: string[] = [];
    for (let i = 0; i < 50 && started.length < count; i++) {
      await fns.promoteRateLimited(client, k, Date.now());
      const pending = await client.xreadgroup(fns.CONSUMER_GROUP, 'c', { [k.stream]: '>' }, { count: 1 });
      if (!pending?.length) continue;
      const [entryId, fields] = Object.entries(pending[0].value)[0] as [string, [any, any][]];
      const id = String(fields.find(([field]) => String(field) === 'jobId')![1]);
      const result = await fns.moveToActive(client, k, id, Date.now(), k.stream, entryId, fns.CONSUMER_GROUP);
      if (typeof result !== 'object') continue;
      started.push(id);
      await fns.completeJob(client, k, id, entryId, 'null', Date.now(), fns.CONSUMER_GROUP);
    }
    return started;
  }

  async function withQueue(
    name: string,
    run: (q: InstanceType<typeof Queue>, k: ReturnType<typeof buildKeys>) => Promise<void>,
  ) {
    const Q = `test-order-${name}-${Date.now()}`;
    const k = buildKeys(Q);
    const q = new Queue(Q, { connection: CONNECTION });
    try {
      await client.xgroupCreate(k.stream, fns.CONSUMER_GROUP, '0', { mkStream: true });
      await run(q, k);
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }

  // Positions in the claim order A, B, C. A removed job sits between each two of them.
  it.each([[[1, 0]], [[0, 1]], [[0, 1, 2]], [[0, 2, 1]], [[1, 0, 2]], [[1, 2, 0]], [[2, 0, 1]], [[2, 1, 0]]])(
    'runs claims handed back in the order %j in their original order',
    async (handBackOrder) => {
      await withQueue(`handback-${handBackOrder.join('')}`, async (q, k) => {
        const group = { key: 'g', concurrency: handBackOrder.length };
        const ids: string[] = [];
        const gaps: any[] = [];
        for (let i = 0; i <= handBackOrder.length; i++) {
          if (i > 0) gaps.push(await q.add('gap', {}, { ordering: group, delay: 60_000 }));
          ids.push((await q.add(`job-${i}`, {}, { ordering: group }))!.id);
        }
        for (const gap of gaps) await gap.remove();
        const claims = [];
        for (let i = 0; i < handBackOrder.length; i++) claims.push(await claimNext(k));
        expect(claims.map((c) => [c.id, typeof c.result])).toEqual(ids.slice(0, -1).map((id) => [id, 'object']));
        for (const i of handBackOrder) {
          await fns.deferActive(client, k, claims[i].id, claims[i].entryId, fns.CONSUMER_GROUP, undefined, undo);
        }
        expect(await startOrder(k, ids.length)).toEqual(ids);
        const after = await groupFields(k);
        expect(after.active).toBe('0');
        expect(Object.keys(after).filter((field) => field.startsWith('skip:'))).toEqual([]);
      });
    },
    15000,
  );

  it.each([1, 2])(
    'keeps a handed-back job first after 3,000 skipped jobs behind it were passed (concurrency %i)',
    async (concurrency) => {
      await withQueue(`handback-far-${concurrency}`, async (q, k) => {
        const group = { key: 'g', concurrency };
        const a = await q.add('A', {}, { ordering: group });
        const claim = await claimNext(k);
        // The state 3,000 debounced jobs leave behind, without adding them one by one.
        await client.hincrBy(k.ordering, 'g', 3000);
        const markers: Record<string, string> = {};
        for (let seq = 2; seq <= 3001; seq++) markers[`skip:${seq}`] = '1';
        await client.hset(k.group('g'), markers);
        // Far (seq 3003) parks behind next (seq 3002), and the sweep consumes the markers.
        const next = await q.add('next', {}, { ordering: group, delay: 60_000 });
        const far = await q.add('far', {}, { ordering: group });
        expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
        for (let i = 0; i < 40 && (await groupFields(k)).nextSeq !== '3002'; i++) {
          await client.zadd(k.ratelimited, { g: 0 });
          await fns.promoteRateLimited(client, k, Date.now());
        }
        expect((await groupFields(k)).nextSeq).toBe('3002');
        await next!.promote();
        await fns.deferActive(client, k, claim.id, claim.entryId, fns.CONSUMER_GROUP, undefined, undo);
        expect(await startOrder(k, 3)).toEqual([a!.id, next!.id, far!.id]);
        expect((await groupFields(k)).active).toBe('0');
      });
    },
    15000,
  );

  it.each(['retried', 'stalled'])(
    'a hand-back does not hold up a later job that ran before and was %s',
    async (how) => {
      await withQueue(`handback-running-${how}`, async (q, k) => {
        const a = await q.add('A', {}, { ordering });
        const b = await q.add('B', {}, { ordering });
        const claimA = await claimNext(k);
        const claimB = await claimNext(k);
        if (how === 'retried') {
          await fns.failJob(client, k, b!.id, claimB.entryId, 'x', Date.now(), 3, 0);
          await fns.promote(client, k, Date.now());
        } else {
          // Only B is stalled: A keeps its default lock.
          await client.hset(k.job(b!.id), { lastActive: '1' });
          await fns.reclaimStalled(client, k, 'scheduler', 0, 5, Date.now(), undefined, undefined, 30_000);
        }
        await fns.deferActive(client, k, a!.id, claimA.entryId, fns.CONSUMER_GROUP, undefined, undo);
        // B comes first in the stream. It holds its slot, so it runs without waiting for A.
        const c = await q.add('C', {}, { ordering });
        expect(await startOrder(k, 3)).toEqual([b!.id, a!.id, c!.id]);
        const after = await groupFields(k);
        expect(after.active).toBe('0');
        expect(Object.keys(after).filter((field) => field.startsWith('skip:'))).toEqual([]);
      });
    },
  );

  it('frees the group slot when a stalled ordered job is removed before it runs again', async () => {
    await withQueue('stalled-slot', async (q, k) => {
      const a = await q.add('A', {}, { ordering });
      await claimNext(k);
      await client.hset(k.job(a!.id), { lastActive: '1' });
      await fns.reclaimStalled(client, k, 'scheduler', 0, 5, Date.now());
      expect((await groupFields(k)).active).toBe('1');
      await a!.remove();
      expect((await groupFields(k)).active).toBe('0');
    });
  });

  // A worker can die between taking a job and activating it. Such a job never had a slot.
  it('a stalled job that was never activated takes its turn and a slot', async () => {
    await withQueue('stalled-unactivated', async (q, k) => {
      const a = await q.add('A', {}, { ordering });
      const b = await q.add('B', {}, { ordering });
      await client.xreadgroup(fns.CONSUMER_GROUP, 'dead', { [k.stream]: '>' });
      await fns.reclaimStalled(client, k, 'scheduler', 0, 5, Date.now());
      expect(await startOrder(k, 2)).toEqual([a!.id, b!.id]);
      expect(await groupFields(k)).toMatchObject({ active: '0', nextSeq: '3' });
    });
  });

  it('a job that fails for stalling before it was ever activated does not block its group', async () => {
    await withQueue('stalled-unactivated-failed', async (q, k) => {
      const a = await q.add('A', {}, { ordering });
      await client.xreadgroup(fns.CONSUMER_GROUP, 'dead', { [k.stream]: '>' });
      const b = await q.add('B', {}, { ordering });
      expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
      await fns.reclaimStalled(client, k, 'scheduler', 0, 0, Date.now());
      expect(String(await client.hget(k.job(a!.id), 'state'))).toBe('failed');
      expect(await startOrder(k, 1)).toEqual([b!.id]);
      expect((await groupFields(k)).active).toBe('0');
    });
  });

  it('keeps advancing past skipped jobs when a returning job is promoted first', async () => {
    await withQueue('returner-far-skips', async (q, k) => {
      const a = await q.add('A', {}, { ordering });
      const claimA = await claimNext(k);
      // The state 600 debounced jobs leave behind A, without adding them one by one.
      await client.hincrBy(k.ordering, 'g', 600);
      const markers: Record<string, string> = {};
      for (let seq = 2; seq <= 601; seq++) markers[`skip:${seq}`] = '1';
      await client.hset(k.group('g'), markers);
      // A goes back to groupq with its slot, and C parks while the group is paused.
      const now = Date.now();
      await fns.rateLimitGroup(client, k, a!.id, claimA.entryId, 60_000, now, fns.CONSUMER_GROUP);
      const c = await q.add('C', {}, { ordering });
      expect((await claimNext(k)).result).toBe('GROUP_ORDERED');
      await fns.promoteRateLimited(client, k, now + 60_000);
      expect((await claimNext(k)).id).toBe(a!.id);
      // A still runs, so only the scheduler can bring C up.
      for (let i = 0; i < 10; i++) await fns.promoteRateLimited(client, k, now + 60_001);
      expect(await claimNext(k)).toMatchObject({ id: c!.id, result: { state: 'active' } });
    });
  });

  it('wakes a parked successor when the rate window reopens while a returning job runs', async () => {
    await withQueue('returner-rate-window', async (q, k) => {
      const group = { key: 'g', concurrency: 3, rateLimit: { max: 1, duration: 1000 } };
      const t0 = Date.now();
      const claimAt = async (now: number) => {
        const entries = await client.xreadgroup(fns.CONSUMER_GROUP, 'c', { [k.stream]: '>' }, { count: 1 });
        if (!entries?.length) return null;
        const [entryId, fields] = Object.entries(entries[0].value)[0] as [string, [any, any][]];
        const id = String(fields.find(([field]) => String(field) === 'jobId')![1]);
        const result = await fns.moveToActive(client, k, id, now, k.stream, entryId, fns.CONSUMER_GROUP);
        return { id, entryId, started: typeof result === 'object' };
      };
      const trigger = await q.add('trigger', {});
      const triggerClaim = await claimAt(t0);
      const a = await q.add('A', {}, { ordering: group });
      const claimA = await claimAt(t0);
      // A fails and is due again at once. The chain call finds the window full and parks it with its slot.
      await fns.failJob(client, k, a!.id, claimA!.entryId, 'x', t0, 3, 0);
      await fns.promote(client, k, t0 + 1);
      const chain = await fns.completeAndFetchNext(
        client,
        k,
        trigger!.id,
        triggerClaim!.entryId,
        'null',
        t0 + 1,
        fns.CONSUMER_GROUP,
        'c',
      );
      expect(chain.next).toBe(false);
      const b = await q.add('B', {}, { ordering: group });
      expect(await claimAt(t0 + 2)).toMatchObject({ id: b!.id, started: false });

      await fns.promoteRateLimited(client, k, t0 + 1000);
      expect(await claimAt(t0 + 1000)).toMatchObject({ id: a!.id, started: true });
      // A keeps running. B has a free slot and only waits for the window to reopen.
      await fns.promoteRateLimited(client, k, t0 + 2000);
      expect(await claimAt(t0 + 2000)).toMatchObject({ id: b!.id, started: true });
    });
  });

  it.each([1, 2])(
    'wakes a second returning job as soon as the rate allows when the group is full (max %i)',
    async (max) => {
      await withQueue(`returner-rate-full-${max}`, async (q, k) => {
        const group = { key: 'g', concurrency: 2, rateLimit: { max, duration: 1000 } };
        const t0 = Date.now();
        const claimAt = async (now: number) => {
          const entries = await client.xreadgroup(fns.CONSUMER_GROUP, 'c', { [k.stream]: '>' }, { count: 1 });
          if (!entries?.length) return null;
          const [entryId, fields] = Object.entries(entries[0].value)[0] as [string, [any, any][]];
          const id = String(fields.find(([field]) => String(field) === 'jobId')![1]);
          const result = await fns.moveToActive(client, k, id, now, k.stream, entryId, fns.CONSUMER_GROUP);
          return { id, entryId, started: typeof result === 'object' };
        };
        const triggers = [];
        for (let i = 0; i < 2; i++) {
          await q.add('trigger', {});
          triggers.push(await claimAt(t0));
        }
        const ids = [(await q.add('A', {}, { ordering: group }))!.id, (await q.add('B', {}, { ordering: group }))!.id];
        const claims = [await claimAt(max === 1 ? t0 - 1000 : t0), await claimAt(t0)];
        // Both fail and are due again at once. The chain calls find the window full and park them.
        for (const claim of claims) await fns.failJob(client, k, claim!.id, claim!.entryId, 'x', t0, 3, 0);
        await fns.promote(client, k, t0 + 1);
        for (const t of triggers) {
          const chain = await fns.completeAndFetchNext(
            client,
            k,
            t!.id,
            t!.entryId,
            'null',
            t0 + 1,
            fns.CONSUMER_GROUP,
            'c',
          );
          expect(chain.next).toBe(false);
        }
        const startsAt = async (now: number) => {
          const started: string[] = [];
          for (let i = 0; i < 4; i++) {
            await fns.promoteRateLimited(client, k, now);
            const claim = await claimAt(now);
            if (claim?.started) started.push(claim.id);
          }
          return started;
        };
        expect(await startsAt(t0 + 1000)).toEqual(ids.slice(0, max));
        expect(await startsAt(t0 + 2000)).toEqual(ids.slice(max));
        // Neither finished, and both still hold their slots.
        expect((await groupFields(k)).active).toBe('2');
      });
    },
  );
});
