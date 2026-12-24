/**
 * A worker can die after it popped a priority or LIFO job and before it activated it.
 * The job is then in no list and has no pending entry.
 *
 * Run: npx vitest run tests/lost-list-claim.test.ts
 */
import { it, expect, beforeAll, afterAll } from 'vitest';
import { describeEachMode, createCleanupClient, flushQueue, waitFor } from './helpers/fixture';

const { Queue } = require('../dist/queue') as typeof import('../src/queue');
const { Worker } = require('../dist/worker') as typeof import('../src/worker');
const { buildKeys } = require('../dist/utils') as typeof import('../src/utils');
const fns = require('../dist/functions/index') as typeof import('../src/functions/index');

describeEachMode('List job claimed by a worker that died before activating it', (CONNECTION) => {
  const LOCK = 30_000;
  let client: any;

  beforeAll(async () => {
    client = await createCleanupClient(CONNECTION);
  });

  afterAll(() => client.close());

  async function withQueue(
    name: string,
    run: (q: InstanceType<typeof Queue>, k: ReturnType<typeof buildKeys>, Q: string) => Promise<void>,
  ) {
    const Q = `test-lost-claim-${name}-${Date.now()}`;
    const q = new Queue(Q, { connection: CONNECTION });
    try {
      await run(q, buildKeys(Q), Q);
    } finally {
      await q.close();
      await flushQueue(client, Q);
    }
  }

  const sweep = (k: ReturnType<typeof buildKeys>, now: number) =>
    fns.reclaimStalledListJobs(client, k, LOCK, 1, now, LOCK);
  const listActive = async (k: ReturnType<typeof buildKeys>) => Number(await client.get(k.listActive));

  it.each([
    ['priority', { priority: 1 }],
    ['LIFO', { lifo: true }],
  ])('returns a lost %s job to its list after one lock duration', async (name, opts) => {
    await withQueue(name, async (q, k) => {
      const lost = await q.add('lost', {}, opts);
      await fns.promote(client, k, Date.now());
      expect(await fns.popLists(client, k, 1)).toEqual([lost!.id]);
      const now = Date.now();
      await sweep(k, now);
      // The counter's self-repair must not forget the claim, and a fresh claim is left alone.
      await fns.healListActive(client, k);
      await sweep(k, now + LOCK - 1);
      expect(await fns.popLists(client, k, 1)).toEqual([]);
      expect(await listActive(k)).toBe(1);

      await sweep(k, now + LOCK);
      expect(await listActive(k)).toBe(0);
      expect(await fns.popLists(client, k, 5)).toEqual([lost!.id]);
      const run = await fns.moveToActive(client, k, lost!.id, now + LOCK, k.stream, '', fns.CONSUMER_GROUP);
      expect(run).toMatchObject({ name: 'lost', state: 'active' });
      // The job never ran, so the lost claim is not a stall.
      expect(await client.hget(k.job(lost!.id), 'stalledCount')).toBeNull();
    });
  });

  it('gives a claim that was handed back and popped again its full lock duration', async () => {
    await withQueue('again', async (q, k) => {
      const job = await q.add('job', {}, { lifo: true });
      const now = Date.now();
      await fns.popLists(client, k, 1);
      await sweep(k, now);
      await fns.deferActive(client, k, job!.id, '', fns.CONSUMER_GROUP, undefined, { pausedRestore: true });
      await fns.popLists(client, k, 1);
      await sweep(k, now + LOCK);
      expect(await fns.popLists(client, k, 1)).toEqual([]);
      await sweep(k, now + 2 * LOCK);
      expect(await fns.popLists(client, k, 1)).toEqual([job!.id]);
    });
  });

  it('a healthy worker runs the job', async () => {
    await withQueue('worker', async (q, k, Q) => {
      const lost = await q.add('lost', {}, { priority: 1 });
      await fns.promote(client, k, Date.now());
      expect(await fns.popLists(client, k, 1)).toEqual([lost!.id]);
      const ran: string[] = [];
      const worker = new Worker(Q, async (job: any) => void ran.push(job.id), {
        connection: CONNECTION,
        stalledInterval: 200,
        lockDuration: 1000,
        promotionInterval: 100,
        blockTimeout: 200,
      });
      try {
        await waitFor(() => ran.length > 0, 8000, 50);
        expect(ran).toEqual([lost!.id]);
      } finally {
        await worker.close(true);
      }
    });
  }, 15000);
});
