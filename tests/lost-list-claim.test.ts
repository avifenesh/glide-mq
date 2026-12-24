/**
 * A worker can die after it popped a priority or LIFO job and before it activated it.
 * The job is then in no list and has no pending entry.
 *
 * Run: npx vitest run tests/lost-list-claim.test.ts
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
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

  it('gives a claim its full lock duration after the job ran and stalled', async () => {
    await withQueue('ran', async (q, k) => {
      const job = await q.add('job', {}, { lifo: true });
      const now = Date.now();
      await fns.popLists(client, k, 1);
      await sweep(k, now);
      await fns.moveToActive(client, k, job!.id, now, k.stream, '', fns.CONSUMER_GROUP);
      await sweep(k, now + LOCK);
      expect(await fns.popLists(client, k, 1)).toEqual([job!.id]);
      await sweep(k, now + LOCK + 1);
      expect(await fns.popLists(client, k, 1)).toEqual([]);
    });
  });

  // The worker that popped the job was only slow. The sweep gave its reservation back already.
  describe('when the first worker comes back late', () => {
    const activate = (k: ReturnType<typeof buildKeys>, id: string) =>
      fns.moveToActive(client, k, id, Date.now(), k.stream, '', fns.CONSUMER_GROUP);
    const claims = async (k: ReturnType<typeof buildKeys>) =>
      [...(await client.smembers(k.listActiveIds))].map(String).sort();
    // What the worker does with a claim it cannot run.
    const release = (k: ReturnType<typeof buildKeys>) => client.decrBy(k.listActive, 1);

    async function loseClaim(q: InstanceType<typeof Queue>, k: ReturnType<typeof buildKeys>) {
      const job = await q.add('job', {}, { lifo: true });
      const now = Date.now();
      expect(await fns.popLists(client, k, 1)).toEqual([job!.id]);
      await sweep(k, now);
      await sweep(k, now + LOCK);
      return job!;
    }

    it('keeps the claim of the second worker', async () => {
      await withQueue('late-stale', async (q, k) => {
        const job = await loseClaim(q, k);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
        expect(typeof (await activate(k, job.id))).toBe('object');
        expect(await activate(k, job.id)).toBe('STALE');
        await release(k);
        expect(await listActive(k)).toBe(1);
        expect(await claims(k)).toEqual([job.id]);
        // The second worker dies too: the job still comes back.
        await sweep(k, Date.now() + LOCK);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
      });
    });

    it('counts its claim again when it starts the job first', async () => {
      await withQueue('late-first', async (q, k) => {
        const job = await loseClaim(q, k);
        expect(typeof (await activate(k, job.id))).toBe('object');
        expect(await listActive(k)).toBe(1);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
        expect(await activate(k, job.id)).toBe('STALE');
        await release(k);
        expect(await listActive(k)).toBe(1);
        expect(await claims(k)).toEqual([job.id]);
      });
    });

    // A closing or paused worker hands the claim back without trying to start the job.
    const handBack = (k: ReturnType<typeof buildKeys>, id: string) =>
      fns.deferActive(client, k, id, '', fns.CONSUMER_GROUP, undefined, { pausedRestore: true });
    const state = async (k: ReturnType<typeof buildKeys>, id: string) => String(await client.hget(k.job(id), 'state'));

    it('hands back nothing while the second worker runs the job', async () => {
      await withQueue('late-close-active', async (q, k) => {
        const job = await loseClaim(q, k);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
        await activate(k, job.id);
        await handBack(k, job.id);
        expect(await state(k, job.id)).toBe('active');
        expect(await listActive(k)).toBe(1);
        expect(await claims(k)).toEqual([job.id]);
        expect(await fns.popLists(client, k, 1)).toEqual([]);
      });
    });

    it('hands back nothing when the second worker finished the job', async () => {
      await withQueue('late-close-done', async (q, k) => {
        const job = await loseClaim(q, k);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
        await activate(k, job.id);
        await fns.completeJob(client, k, job.id, '', 'null', Date.now(), fns.CONSUMER_GROUP);
        await handBack(k, job.id);
        expect(await state(k, job.id)).toBe('completed');
        expect(await listActive(k)).toBe(0);
        expect(await fns.popLists(client, k, 1)).toEqual([]);
      });
    });

    it.each([
      ['back in its list', false],
      ['removed', true],
    ])('keeps the reservation of another job when its own job is %s', async (name, removed) => {
      await withQueue('late-close-' + (removed ? 'gone' : 'listed'), async (q, k) => {
        const job = await loseClaim(q, k);
        const other = await q.add('other', {}, { lifo: true });
        expect(await fns.popLists(client, k, 1)).toEqual([other!.id]);
        await activate(k, other!.id);
        if (removed) await job.remove();
        await handBack(k, job.id);
        expect(await listActive(k)).toBe(1);
        expect(await claims(k)).toEqual([other!.id]);
        expect(await fns.popLists(client, k, 5)).toEqual(removed ? [] : [job.id]);
      });
    });

    it('hands back nothing while the job is parked behind its group', async () => {
      await withQueue('late-close-parked', async (q, k) => {
        const job = await loseClaim(q, k);
        expect(await fns.popLists(client, k, 1)).toEqual([job.id]);
        await client.hset(k.job(job.id), { state: 'group-waiting' });
        await client.srem(k.listActiveIds, [job.id]);
        await client.set(k.listActive, '0');
        await handBack(k, job.id);
        expect(await state(k, job.id)).toBe('group-waiting');
        expect(await fns.popLists(client, k, 1)).toEqual([]);
      });
    });

    it('still returns a claim that was popped without a reservation', async () => {
      await withQueue('late-close-legacy', async (q, k) => {
        const job = await q.add('job', {}, { lifo: true });
        expect(String(await client.rpop(k.lifo))).toBe(job!.id);
        await client.incrBy(k.listActive, 1);
        await handBack(k, job!.id);
        expect(await listActive(k)).toBe(0);
        expect(await fns.popLists(client, k, 5)).toEqual([job!.id]);
      });
    });

    it('does not take the counter below zero when the job is gone', async () => {
      await withQueue('late-gone', async (q, k) => {
        const job = await loseClaim(q, k);
        await job.remove();
        expect(await activate(k, job.id)).toBeNull();
        await release(k);
        expect(await listActive(k)).toBe(0);
      });
    });
  });

  it('repairs a list-active counter that is lower than the claims', async () => {
    await withQueue('low', async (q, k) => {
      const job = await q.add('job', {}, { lifo: true });
      await fns.popLists(client, k, 1);
      await fns.moveToActive(client, k, job!.id, Date.now(), k.stream, '', fns.CONSUMER_GROUP);
      await client.set(k.listActive, '-1');
      await fns.healListActive(client, k);
      expect(await listActive(k)).toBe(1);
      await fns.completeJob(client, k, job!.id, '', 'null', Date.now(), fns.CONSUMER_GROUP);
      await client.set(k.listActive, '-1');
      await fns.healListActive(client, k);
      expect(await listActive(k)).toBe(0);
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
