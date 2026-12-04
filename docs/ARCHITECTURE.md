# glide-mq Architecture

## Context

Building a Node.js message queue library to replace BullMQ. Built exclusively on speedkey (valkey-glide with direct NAPI bindings). Streams-first architecture. Cluster-native from day one. Full feature parity with BullMQ plus differentiators.

## Key Schema

All keys share a hash tag `{queueName}` where `queueName` is the queue name. This ensures all keys for a given queue hash to the same cluster slot. Default prefix is `glide`.

```
glide:{queueName}:id            # String - auto-increment job ID counter
glide:{queueName}:stream        # Stream - ready jobs (primary queue)
glide:{queueName}:scheduled     # ZSet - delayed + priority staging (score = timestamp | priority-encoded)
glide:{queueName}:job:{id}      # Hash - job data, opts, state, timestamps, return value, stacktrace, cost
glide:{queueName}:completed             # ZSet - score = completed timestamp
glide:{queueName}:failed                # ZSet - score = failed timestamp
glide:{queueName}:events                # Stream - lifecycle events (completed, failed, progress, etc.)
glide:{queueName}:meta                  # Hash - queue metadata (paused, concurrency, rate limiter state,
                                #        rateLimitMax, rateLimitDuration for global rate limit)
glide:{queueName}:deps:{id}             # Set - child job IDs for parent (flows)
glide:{queueName}:parents:{id}          # Set - parent references for DAG multi-parent jobs
glide:{queueName}:parent:{id}           # Hash - parent queue + job ID reference
glide:{queueName}:dedup                 # Hash - field=dedup_id, value=job_id:timestamp
glide:{queueName}:rate                  # Hash - rate limiter counters (window start, count)
glide:{queueName}:schedulers            # Hash - field=scheduler_name, value=next_run_ts
glide:{queueName}:ordering              # Hash - per-key sequence counters (for concurrency=1)
glide:{queueName}:orderdone:pending:{k} # Hash - pending sequence tracking per ordering key
glide:{queueName}:group:{key}           # Hash - group state (active count, maxConcurrency,
                                #        rateMax, rateDuration, rateWindowStart, rateCount,
                                #        tbCapacity, tbTokens, tbRefillRate, tbLastRefill,
                                #        tbRefillRemainder)
glide:{queueName}:groupq:{key}          # ZSet - ordered wait list for group-limited jobs (score = orderingSeq)
glide:{queueName}:lifo                   # List - LIFO queue (jobs with lifo:true, consumed via RPOP)
glide:{queueName}:priority               # List - promoted non-LIFO priority jobs (LPUSH/RPOP)
glide:{queueName}:list-active            # String - count of reserved list-backed claims
glide:{queueName}:list-active-ids        # Set - reserved list-backed job IDs for recovery
glide:{queueName}:jstream:{id}           # Stream - per-job streaming channel (LLM token output)
glide:{queueName}:signals:{id}           # List - signals delivered to a suspended job
glide:{queueName}:suspended              # ZSet - suspended jobs (score = timeout deadline)
glide:{queueName}:budget:{flowId}        # Hash - flow-level budget state
glide:{queueName}:tpm                    # Hash - token-per-minute rate limiter state
glide:{queueName}:ratelimited           # ZSet - scheduler-managed promotion queue for rate-limited jobs
                                #        (score = earliest eligible timestamp)
```

## Job State Machine

The diagram below shows the stream-backed path. Ready jobs can also wait in the priority or LIFO list, with list claims tracked by `list-active` and `list-active-ids` rather than the stream PEL. Scheduled promotion routes to the LIFO list when `lifo` is set, otherwise to the priority list for positive priority, otherwise to the stream.

```
             scheduled (ZSet)
               |
               v (promotion loop)
added --> stream (ready) --> PEL (active) --> completed (ZSet)
                |                |
                |                +--> failed (ZSet)
                |                |      |
                |                |      v (retry)
                |                |    scheduled (with backoff delay)
                |                |
                |                +--> waiting-children (deps:{id} non-empty)
                |                       |
                |                       v (all children done)
                |                     stream (re-queued)
                |
                +--> group-waiting (groupq:{key} list)
                |      |
                |      v (slot freed on complete/fail)
                |    stream (re-queued)
                |
                +--> rate-limited (ratelimited ZSet)
                       |
                       v (window reset, scheduler promotes)
                     stream (re-queued)
```

`moveToActive` may return `GROUP_RATE_LIMITED` when a job's ordering-key sliding window rate limit is exceeded, or `GROUP_TOKEN_LIMITED` when the token bucket has insufficient tokens. In both cases, the job is parked in the `glide:{queueName}:ratelimited` ZSet with a score equal to the earliest eligible timestamp. The scheduler's promotion loop picks it up once capacity is available. If a job's `cost` exceeds the bucket's `tbCapacity`, the job is failed at activation: `moveToActive` returns `ERR:COST_EXCEEDS_CAPACITY`, and `completeAndFetchNext` / `failAndFetchNext` list the job in a trailing `__glidemq_failed_activations__` marker of their reply. In both cases a worker with `deadLetterQueue` adds the DLQ copy. A job failed this way by the scheduler tick's group promotion (`promoteRateLimited`) has no worker context and gets no DLQ copy.

### LIFO Mode

Jobs with `lifo: true` are placed onto a dedicated Valkey LIST key `glide:{queueName}:lifo` via RPUSH, and consumed via RPOP. When a worker fetches its next job, it pops the `glide:{queueName}:priority` list first, then the LIFO list (`glidemq_popListsReserve`), and only then reads the FIFO stream; `moveToActive` activates a job already fetched. A `list-active` string counter and `list-active-ids` set track list reservations; global concurrency accounts for these reservations together with stream pending claims.

States map to Valkey structures:

- **waiting**: In the stream before consumer-group claim, or in the priority/LIFO waiting lists
- **active**: Stream-backed claims are in the PEL (Pending Entries List), claimed via XREADGROUP; list-backed claims have no PEL entry and use `list-active` reservations and `list-active-ids` tracking
- **delayed**: In scheduled ZSet with future timestamp as score
- **prioritized**: In scheduled ZSet with priority-encoded score (waits for a scheduler promotion tick once due, then moves to the priority list, or to the LIFO list if the job sets `lifo`)
- **completed**: In completed ZSet + job hash updated
- **failed**: In failed ZSet + job hash updated
- **waiting-children**: Parent job waiting, deps:{id} set tracks remaining children

## Priority Encoding in Scheduled ZSet

Score format: `(priority * 2^42) + timestamp_ms`

- Priority 1 is highest; lower numbers sort first, regardless of timestamp
- Priority 0 means no priority: the job goes to the stream when due unless `lifo` is set, in which case it goes to the LIFO list. When checking available sources, workers inspect the promoted non-LIFO priority list before LIFO and the stream
- Within same priority, delayed jobs sort by due timestamp; non-delayed jobs share one score, so they sort by job id as a string
- Priority must be an integer from 0 to 2048; anything else throws at enqueue
- Non-delayed priority jobs get score with timestamp = 0, so they are due as soon as they are added, but `addJob` only writes them to the scheduled ZSet. They become available through a scheduler promotion tick (`promotionInterval`, default 5000 ms), not at add time. Delayed priority jobs become eligible for promotion when due; a promotion backlog can extend the wait
- A tick (`glidemq_promote`) promotes priorities in ascending order and LPUSHes each job onto the priority list, which workers RPOP. The list is FIFO across ticks: later promotions are placed behind entries remaining from earlier ticks. This describes list retrieval order, not guaranteed start or completion order; admission gates and concurrent workers can change execution order. A job that also sets `lifo` is RPUSHed onto the LIFO list instead and gets no priority ranking
- A tick promotes at most 1000 jobs; the rest wait for the next tick
- Idle workers sit in `XREADGROUP BLOCK` (`blockTimeout`, default 5000 ms) and check the priority list again only when it returns empty, so on an otherwise idle queue without preceding priority backlog or admission restrictions, the wait can be about one tick plus one blocking read. The scheduler can wake earlier for the next due time, so `promotionInterval` is a coarse polling ceiling. If stream entries wake the read, `completeAndFetchNext` checks the priority list before LIFO and the stream when a stream job completes; a free worker slot can check sooner. This does not guarantee a particular priority job starts at that completion: jobs ahead in the list and ordering, concurrency or rate gates can defer it. Batch workers complete with `completeJob` and check the lists on the next poll after the batch

## Server Functions (not EVAL scripts)

Use Valkey Functions (FUNCTION LOAD / FCALL) instead of EVAL/EVALSHA scripts.

### Why Functions over Scripts

- **Persistent**: Loaded once, survive server restarts (stored in RDB/AOF). EVAL scripts are ephemeral.
- **Named**: Called by name (`FCALL addJob`) not SHA hash. Readable, debuggable.
- **Library namespaced**: All glide-mq functions in one library (`#!lua name=glidemq`). Load once, get all functions.
- **No cache miss**: EVALSHA fails if script not cached (NOSCRIPT error, requires reload). Functions are always available after FUNCTION LOAD.
- **Recovery**: On connection to a new node or after failover, one `FUNCTION LOAD` restores everything. No per-script reload loop.
- **Differentiator**: BullMQ uses 53 EVAL scripts. We use a single function library.

### Loading Strategy

1. On Queue/Worker creation, check if library exists: `FUNCTION LIST LIBRARYNAME glidemq`
2. If missing, load via `FUNCTION LOAD` with the full library source
3. If version mismatch (we track a version field in the library via `LIBRARY_VERSION` in `src/functions/index.ts`), reload with `FUNCTION LOAD REPLACE`
4. Library source lives in `src/functions/glidemq.lua` and is copied into `dist/functions/` on build. `scripts/embed-lua.cjs` also generates `glidemq.embedded.json` (gitignored) so serverless bundlers that omit the `.lua` file still have the source. Runtime prefers the sibling `.lua` (coverage instrumentation) and falls back to the embed.
5. In cluster mode, `FUNCTION LOAD` must be sent to all nodes (use route: "allNodes")

### Function Library: `glidemq`

```lua
#!lua name=glidemq

-- All functions registered in one library
redis.register_function('glidemq_addJob', function(keys, args) ... end)
redis.register_function('glidemq_promote', function(keys, args) ... end)
redis.register_function('glidemq_complete', function(keys, args) ... end)
...
```

### Selected server functions (one library)

| Function                          | Keys | Purpose                                                                                                                              |
| --------------------------------- | ---- | ------------------------------------------------------------------------------------------------------------------------------------ |
| glidemq_version                   | 1    | Return library version                                                                                                               |
| glidemq_addJob                    | 4    | INCR id, HSET job, ZADD scheduled if delayed/prioritized; otherwise RPUSH LIFO or XADD stream; XADD event (skippable via skipEvents) |
| glidemq_promote                   | 3    | Select due scheduled jobs, ZREM; RPUSH LIFO if flagged, else LPUSH priority if positive priority, else XADD stream                   |
| glidemq_nextDue                   | 2    | Return next due timestamp from scheduled and rate-limited ZSets                                                                      |
| glidemq_tryLock                   | 1    | Acquire a distributed lock (SET NX PX)                                                                                               |
| glidemq_unlock                    | 1    | Release a distributed lock (compare-and-delete)                                                                                      |
| glidemq_renewLock                 | 1    | Renew a distributed lock TTL (compare-and-expire)                                                                                    |
| glidemq_complete                  | 5    | XACK stream, ZADD completed, HSET job, XADD event, check parent deps                                                                 |
| glidemq_completeAndFetchNext      | 5    | Complete current + fetch next in single RTT; trailing markers list jobs failed at activation and empty lists                         |
| glidemq_fail                      | 6    | XACK stream, ZADD failed or ZADD scheduled (retry), HSET job, XADD event                                                             |
| glidemq_failAndFetchNext          | 6    | glidemq_fail + the fetch phases of completeAndFetchNext in single RTT (non-broadcast)                                                |
| glidemq_updateFlowBudget          | 1    | HSET/HDEL budget limits, re-evaluate exceeded against charged usage                                                                  |
| glidemq_reclaimStalled            | 2    | XAUTOCLAIM on stream, HSET stalled count, move to failed if exceeded                                                                 |
| glidemq_reclaimStalledListJobs    | 2    | Stall detection for LIFO/priority list-sourced jobs via bounded SCAN                                                                 |
| glidemq_removeIdleConsumer        | 1    | XGROUP DELCONSUMER for the calling consumer when it holds no pending entry                                                           |
| glidemq_recoverBroadcastClaims    | 1    | XCLAIM parked broadcast entries the consumer still owns                                                                              |
| glidemq_schedulerAwaitInflight    | 2    | Park a repeatAfterComplete entry while the old mode's job is still running                                                           |
| glidemq_healEarlyDeps             | 1    | Count parked early child completions registered later by a plain SADD, release parents                                               |
| glidemq_pause                     | 2    | HSET meta paused=1, XADD event                                                                                                       |
| glidemq_resume                    | 2    | HSET meta paused=0, XADD event                                                                                                       |
| glidemq_dedup                     | 5-6  | Check dedup hash, skip or add based on mode (simple/throttle/debounce)                                                               |
| glidemq_rateLimit                 | 2    | Check/increment rate counter, return delay if exceeded                                                                               |
| glidemq_promoteRateLimited        | 2    | Move rate-limited jobs back to stream                                                                                                |
| glidemq_checkConcurrency          | 3    | Check global concurrency limit before processing                                                                                     |
| glidemq_rpopAndReserve            | 4    | Atomic RPOP from LIFO/priority list with global concurrency enforcement                                                              |
| glidemq_moveToActive              | 2    | Set job state to active, record processedOn timestamp; enforce globalConcurrency (GLOBAL_FULL)                                       |
| glidemq_deferActive               | 3    | Return active job to stream for reprocessing                                                                                         |
| glidemq_addFlow                   | N    | Atomic: create parent + children, set deps, add children to stream/scheduled                                                         |
| glidemq_completeChild             | 4    | Remove from parent deps set, if deps empty -> re-queue parent                                                                        |
| glidemq_registerParent            | 6    | Register additional parent for DAG multi-parent jobs                                                                                 |
| glidemq_removeJob                 | 7    | Clean job hash, remove from all sets/streams                                                                                         |
| glidemq_clean                     | 3    | Bulk-remove old completed/failed jobs by age                                                                                         |
| glidemq_revoke                    | 5    | Revoke a job by ID                                                                                                                   |
| glidemq_changePriority            | 4    | Re-prioritize a waiting/delayed job                                                                                                  |
| glidemq_changeDelay               | 4    | Change delay of a delayed job                                                                                                        |
| glidemq_promoteJob                | 4    | Move a delayed job to waiting immediately                                                                                            |
| glidemq_moveActiveToDelayed       | 4    | Move active job to delayed state for step-job workflows                                                                              |
| glidemq_moveToWaitingChildren     | 3    | Move active job to waiting-children state                                                                                            |
| glidemq_searchByName              | 1    | Search jobs by name pattern across state sets/streams                                                                                |
| glidemq_drain                     | 6    | Remove all waiting (and optionally delayed) jobs                                                                                     |
| glidemq_retryJobs                 | 4    | Bulk-retry failed jobs                                                                                                               |
| glidemq_healListActive            | 1    | Self-heal list-active counter drift caused by worker crashes                                                                         |
| glidemq_suspend                   | 4    | Move active job to suspended state, release group slot                                                                               |
| glidemq_signal                    | 5    | Deliver a signal to a suspended job and re-queue it                                                                                  |
| glidemq_sweepSuspended            | 4    | Fail suspended jobs whose timeout has passed                                                                                         |
| glidemq_checkBudget               | 1    | Check if a flow budget has been exceeded                                                                                             |
| glidemq_recordUsageAndCheckBudget | 1    | Atomically increment usage counters and check budget limits                                                                          |
| glidemq_rateLimitGroup            | N    | Per-group rate limiting for ordering keys                                                                                            |
| glidemq_rateLimitGroupExternal    | 2    | External rate limit trigger for groups                                                                                               |
| glidemq_popLists                  | 2    | Check priority + LIFO lists in a single FCALL instead of 2 separate RPOPs                                                            |
| glidemq_popListsReserve           | 3    | Like popLists, and also INCRBY list-active for the popped jobs (used by current workers)                                             |
| glidemq_getActiveListJobIds       | 1    | List active priority/LIFO job IDs via bounded SCAN (partial on very large keyspaces)                                                 |
| glidemq_retryJob                  | 3    | Retry one failed job; errors unless the job is in the failed state                                                                   |
| glidemq_updateJobFields           | 2    | HSET fields on an existing job hash (never recreates a removed job), optional event                                                  |
| glidemq_casSchedulerEntry         | 1    | Write a scheduler entry only if it still holds the value the caller read                                                             |

### speedkey API for Functions

```typescript
// Load library (once, on init)
await client.functionLoad(librarySource, { replace: true });

// Call function
await client.fcall('glidemq_addJob', [key1, key2, key3, key4], [arg1, arg2, ...]);

// In cluster mode, load to all nodes
await clusterClient.functionLoad(librarySource, true, { route: 'allPrimaries' });
```

## Connection Model

Each component uses dedicated GlideClient/GlideClusterClient instances:

```
Queue (producer)
  └── commandClient (1 non-blocking client)

Worker (consumer)
  ├── commandClient (1 non-blocking client) - XACK, HSET, Lua scripts
  ├── blockingClient (1 blocking client) - XREADGROUP BLOCK only
  └── schedulerLoop (uses commandClient) - promote delayed, reclaim stalled

QueueEvents (observer)
  └── blockingClient (1 blocking client) - XREAD BLOCK on events stream

FlowProducer (orchestrator)
  └── commandClient (1 non-blocking client)
```

Workers share commandClient for all non-blocking ops. blockingClient is dedicated to XREADGROUP BLOCK - never used for anything else.

## Consumer Group Strategy

- One consumer group per queue: `glide:{queueName}:workers`
- Each worker instance is a consumer: `worker-{uuid}`
- XREADGROUP GROUP workers worker-{uuid} COUNT {prefetch} BLOCK {timeout}
- XACK after job completes/fails
- XAUTOCLAIM for stalled job recovery (replaces BullMQ's lock-based stalling)

## TypeScript API

### Queue<Data, Result>

```typescript
class Queue<D = any, R = any> extends EventEmitter {
  constructor(name: string, opts: QueueOptions);
  add(name: string, data: D, opts?: JobOptions): Promise<Job<D, R> | null>;
  addAndWait(name: string, data: D, opts?: AddAndWaitOptions): Promise<R>;
  addBulk(jobs: { name: string; data: D; opts?: JobOptions }[]): Promise<Job<D, R>[]>;
  getJob(id: string, opts?: GetJobsOptions): Promise<Job<D, R> | null>;
  getJobs(
    type: 'waiting' | 'active' | 'delayed' | 'completed' | 'failed',
    start?: number,
    end?: number,
    opts?: GetJobsOptions,
  ): Promise<Job<D, R>[]>;
  getJobCounts(): Promise<JobCounts>;
  getJobCountByTypes(): Promise<JobCounts>;
  count(): Promise<number>;
  pause(): Promise<void>;
  resume(): Promise<void>;
  isPaused(): Promise<boolean>;
  revoke(jobId: string): Promise<string>;
  getMetrics(type: 'completed' | 'failed', opts?: MetricsOptions): Promise<Metrics>;
  obliterate(opts?: { force: boolean }): Promise<void>;
  close(): Promise<void>;

  // Bulk operations
  clean(grace: number, limit: number, type: 'completed' | 'failed'): Promise<string[]>;
  drain(delayed?: boolean): Promise<void>;
  retryJobs(opts?: { count?: number }): Promise<number>;

  // Global concurrency and rate limiting
  setGlobalConcurrency(n: number): Promise<void>;
  setGlobalRateLimit(config: RateLimitConfig): Promise<void>;
  getGlobalRateLimit(): Promise<RateLimitConfig | null>;
  removeGlobalRateLimit(): Promise<void>;

  // Workers
  getWorkers(): Promise<WorkerInfo[]>;

  // Logs and DLQ
  getJobLogs(id: string, start?: number, end?: number): Promise<{ logs: string[]; count: number }>;
  getDeadLetterJobs(start?: number, end?: number, opts?: GetJobsOptions): Promise<Job<D, R>[]>;
  searchJobs(opts: SearchJobsOptions): Promise<Job<D, R>[]>;

  // Job schedulers (repeatable/cron)
  upsertJobScheduler(name: string, schedule: ScheduleOpts, template?: JobTemplate): Promise<void>;
  getJobScheduler(name: string): Promise<SchedulerEntry | null>;
  getRepeatableJobs(): Promise<{ name: string; entry: SchedulerEntry }[]>;
  getRepeatableJobsBounded(maxEntries: number): Promise<{ name: string; entry: SchedulerEntry }[]>;
  removeJobScheduler(name: string): Promise<void>;

  // AI primitives
  getFlowUsage(parentJobId: string): Promise<FlowUsage>;
  getFlowBudget(flowId: string): Promise<FlowBudget | null>;
  updateFlowBudget(flowId: string, limits: Partial<BudgetLimits>): Promise<FlowBudget | null>;
  readStream(jobId: string, opts?: ReadStreamOptions): Promise<StreamEntry[]>;
  signal(jobId: string, name: string, data?: any): Promise<boolean>;
  getSuspendInfo(jobId: string): Promise<SuspendInfo | null>;
  rateLimitGroup(groupKey: string, duration: number, opts?: GroupRateLimitOptions): Promise<void>;

  // Vector search
  createJobIndex(opts?: JobIndexOptions): Promise<void>;
  vectorSearch(embedding: number[] | Float32Array, opts?: VectorSearchOptions): Promise<VectorSearchResult[]>;
}
```

### Worker<Data, Result>

```typescript
class Worker<D = any, R = any> extends EventEmitter {
  constructor(name: string, processor: Processor<D, R> | string, opts: WorkerOptions);
  waitUntilReady(): Promise<void>;
  pause(force?: boolean): Promise<void>;
  resume(): Promise<void>;
  drain(): Promise<void>;
  close(force?: boolean): Promise<void>;
  abortJob(jobId: string): boolean;
  isRunning(): boolean;
  isPaused(): boolean;
  rateLimit(ms: number): Promise<void>;
  on(event: WorkerEvent, handler: Function): void;
  static RateLimitError: typeof RateLimitError;
}

type Processor<D, R> = (job: Job<D, R>) => Promise<R>;
type BatchProcessor<D, R> = (jobs: Job<D, R>[]) => Promise<R[]>;
type WorkerEvent = 'completed' | 'failed' | 'error' | 'stalled' | 'closing' | 'closed' | 'active' | 'drained';

interface WorkerOptions {
  concurrency?: number; // per-worker, default 1
  globalConcurrency?: number; // across all workers
  prefetch?: number; // XREADGROUP COUNT, capped at concurrency (concurrency * batch.size in batch mode)
  blockTimeout?: number; // XREADGROUP BLOCK ms
  lockDuration?: number; // stall detection window
  stalledInterval?: number; // XAUTOCLAIM frequency
  maxStalledCount?: number; // max reclaims before fail
  promotionInterval?: number; // delayed job promotion interval
  limiter?: { max: number; duration: number };
  tokenLimiter?: { maxTokens: number; duration: number; scope?: 'queue' | 'worker' | 'both' };
  backoffStrategies?: Record<string, (attemptsMade: number, err: Error) => number>;
  sandbox?: SandboxOptions; // run processor in child process/thread
  batch?: { size: number; timeout?: number }; // batch processing mode
  events?: boolean; // skip XADD event emission (default: true)
  metrics?: boolean; // skip HINCRBY metrics recording (default: true)
}
```

### Job<Data, Result>

```typescript
class Job<D = any, R = any> {
  readonly id: string;
  readonly name: string;
  data: D;
  readonly opts: JobOptions;
  attemptsMade: number;
  returnvalue: R | undefined;
  failedReason: string | undefined;
  progress: number | object;
  timestamp: number;
  finishedOn: number | undefined;
  processedOn: number | undefined;
  parentId?: string;
  parentQueue?: string;
  parentIds?: string[];
  parentQueues?: string[];
  orderingKey?: string;
  groupKey?: string;
  cost?: number;
  expireAt?: number;
  schedulerName?: string;
  budgetKey?: string;
  fallbackIndex: number;
  usage?: JobUsage;
  tpmTokens?: number;
  abortSignal?: AbortSignal;
  signals: SignalEntry[];
  discarded: boolean;
  deserializationFailed: boolean;

  // Lifecycle
  log(message: string): Promise<void>;
  updateProgress(progress: number | object): Promise<void>;
  updateData(data: D): Promise<void>;
  discard(): void;
  moveToFailed(err: Error): Promise<void>;
  remove(): Promise<void>;
  retry(): Promise<void>;
  changePriority(newPriority: number): Promise<void>;
  changeDelay(newDelay: number): Promise<void>;
  moveToDelayed(timestampMs: number, nextStep?: string): Promise<never>;
  moveToWaitingChildren(): Promise<never>;
  promote(): Promise<void>;
  waitUntilFinished(pollIntervalMs?: number, timeoutMs?: number): Promise<'completed' | 'failed'>;
  suspend(opts?: SuspendOptions & { onResume?: (signals: SignalEntry[]) => Promise<any> }): Promise<never>;
  rateLimitGroup(duration: number, opts?: GroupRateLimitOptions): Promise<never>;

  // AI primitives
  reportUsage(usage: JobUsage): Promise<void>;
  reportTokens(count: number): Promise<void>;
  stream(chunk: Record<string, string>): Promise<string>;
  streamChunk(type: string, content?: string): Promise<string>;
  storeVector(field: string, embedding: number[] | Float32Array): Promise<void>;

  // Computed
  get currentFallback(): { model: string; provider?: string; metadata?: Record<string, unknown> } | undefined;

  // Queries
  getChildrenValues(): Promise<Record<string, R>>;
  getParents(): Promise<Array<{ queue: string; id: string }>>;
  getState(): Promise<string>;
  isCompleted(): Promise<boolean>;
  isFailed(): Promise<boolean>;
  isDelayed(): Promise<boolean>;
  isActive(): Promise<boolean>;
  isWaiting(): Promise<boolean>;
  isRevoked(): Promise<boolean>;
}

interface JobOptions {
  jobId?: string;
  delay?: number;
  priority?: number; // 1 (highest) to 2048; 0 = no priority (default)
  lifo?: boolean;
  ordering?: {
    key: string;
    concurrency?: number;
    rateLimit?: RateLimitConfig;
    tokenBucket?: TokenBucketConfig;
  };
  cost?: number;
  attempts?: number;
  backoff?: { type: 'fixed' | 'exponential' | string; delay: number; jitter?: number };
  timeout?: number;
  lockDuration?: number;
  removeOnComplete?: boolean | number | { age: number; count: number };
  removeOnFail?: boolean | number | { age: number; count: number };
  deduplication?: DeduplicationOptions; // ttl is accepted only with mode: 'throttle'
  parent?: { queue: string; id: string };
  parents?: Array<{ queue: string; id: string }>;
  ttl?: number;
  fallbacks?: Array<{ model: string; provider?: string; metadata?: Record<string, unknown> }>;
}
```

### QueueEvents

```typescript
class QueueEvents {
  constructor(name: string, opts?: QueueEventsOptions);
  on(event: 'completed', handler: (args: { jobId: string; returnvalue: string }) => void): void;
  on(event: 'failed', handler: (args: { jobId: string; failedReason: string }) => void): void;
  on(event: 'progress', handler: (args: { jobId: string; data: any }) => void): void;
  on(event: 'added' | 'stalled' | 'paused' | 'resumed', handler: Function): void;
  close(): Promise<void>;
}
```

### FlowProducer

```typescript
class FlowProducer {
  constructor(opts?: FlowProducerOptions);
  add(flow: FlowJob, flowOpts?: { budget?: BudgetOptions }): Promise<JobNode>;
  addBulk(flows: FlowJob[]): Promise<JobNode[]>;
  addDAG(dag: DAGFlow): Promise<Map<string, Job>>;
  close(): Promise<void>;
}

interface FlowJob {
  name: string;
  queueName: string;
  data: any;
  opts?: JobOptions;
  children?: FlowJob[];
}
```

## Search Module Integration

When the Valkey Search module is available, uses FT.CREATE to build a secondary index over job hashes. The index prefix is derived from the queue key prefix (e.g. `glide:{queueName}:`) and covers all job hashes.

Base schema fields (`name` as TAG, `state` as TAG, `timestamp` as NUMERIC, `priority` as NUMERIC) are always included. Users can add custom fields and a vector field for KNN similarity search via `SearchIndex`.

Vector embeddings are stored directly in the job hash via `job.storeVector()` as raw Float32 binary blobs. `queue.vectorSearch()` constructs a KNN query with optional pre-filter expressions.

## Project Structure

```
glide-mq/
├── src/
│   ├── index.ts                # Public exports
│   ├── queue.ts                # Queue class
│   ├── worker.ts               # Worker class
│   ├── base-worker.ts          # BaseWorker abstract class (shared Worker/BroadcastWorker logic)
│   ├── broadcast.ts            # Broadcast class (pub/sub queue wrapper)
│   ├── broadcast-worker.ts     # BroadcastWorker class (per-subscription consumer)
│   ├── job.ts                  # Job class
│   ├── queue-events.ts         # QueueEvents class
│   ├── flow-producer.ts        # FlowProducer class
│   ├── producer.ts             # Producer class (lightweight serverless enqueuer)
│   ├── serverless-pool.ts      # ServerlessPool - connection pooling for serverless
│   ├── connection.ts           # Client factory (blocking vs non-blocking)
│   ├── dag-utils.ts            # DAG validation, topological sort, cycle detection
│   ├── functions/
│   │   ├── index.ts            # Lua library source (embedded as string) + FCALL wrappers
│   │   └── glidemq.lua         # Lua source for the glidemq function library
│   ├── proxy/
│   │   ├── index.ts            # createProxyServer factory (@avifen/glide-mq/proxy)
│   │   ├── routes.ts           # Express route handlers for all endpoints
│   │   └── types.ts            # Proxy request/response type definitions
│   ├── sandbox/
│   │   ├── index.ts            # Sandbox factory
│   │   ├── pool.ts             # Worker pool manager
│   │   ├── runner.ts           # Child process/thread runner
│   │   ├── sandbox-job.ts      # IPC-proxied job for sandbox context
│   │   └── types.ts            # Sandbox type definitions
│   ├── types.ts                # Shared type definitions
│   ├── errors.ts               # Error classes (UnrecoverableError, DelayedError, BatchError)
│   ├── utils.ts                # Key builders, score encoding, backoff calc, subject matching
│   ├── scheduler.ts            # Internal: promote delayed, reclaim stalled, job schedulers
│   ├── testing.ts              # In-memory TestQueue and TestWorker
│   ├── workflows.ts            # chain, group, chord, dag helpers
│   ├── telemetry.ts            # OpenTelemetry integration
│   └── graceful-shutdown.ts    # Process signal handling
├── tests/                      # 94 test files (vitest)
│   ├── integration.test.ts     # Full integration tests
│   ├── testing-mode.test.ts    # In-memory mode tests (no Valkey)
│   ├── search.test.ts          # Search feature tests
│   ├── sandbox.test.ts         # Sandbox tests
│   └── ...                     # Per-feature test files
├── docs/
│   ├── USAGE.md                # Queue & Worker basics
│   ├── ADVANCED.md             # Schedulers, rate limiting, DLQ
│   ├── WORKFLOWS.md            # FlowProducer, chain, group, chord
│   ├── BROADCAST.md            # Broadcast pub/sub messaging
│   ├── SERVERLESS.md           # Lambda, Cloudflare Workers, Vercel Edge
│   ├── STEP_JOBS.md            # Step-job workflows with moveToDelayed
│   ├── DURABILITY.md           # Durability and delivery guarantees
│   ├── OBSERVABILITY.md        # OpenTelemetry, job logs
│   ├── TESTING.md              # TestQueue & TestWorker
│   ├── MIGRATION.md            # BullMQ migration guide
│   ├── WIRE_PROTOCOL.md        # Cross-language wire protocol (FCALL specs, Python/Go examples)
│   └── ARCHITECTURE.md         # This file
├── package.json
├── tsconfig.json
├── vitest.config.ts
├── eslint.config.mjs
├── CHANGELOG.md
├── LICENSE
├── AGENTS.md
└── README.md
```

## Broadcast Architecture

`Broadcast` is a thin wrapper that delegates to an internal `Queue` for job submission. The key difference is on the consumer side: `BroadcastWorker` is a separate class (it does not extend `Worker`) that creates its own consumer group per `subscription` name. This means multiple subscribers each receive every message independently.

Key differences from the standard `Worker`:

- **No XDEL after processing.** Stream entries are intentionally retained so that all consumer groups can read them. Trimming is handled by `maxMessages` (`glidemq_trimBroadcast`), a hard cap that also deletes the job data of trimmed messages once no subscription holds them.
- **Per-subscription retry tracking.** Each subscription tracks its own retry state via `{jobKey}:sub:{group}` keys, so one subscriber's failure does not affect another's delivery. Stall counts are per subscription too, and a stalled entry is run again by the worker whose stalled reclaim took it.
- **broadcastMode flag.** All Lua function calls from `BroadcastWorker` pass a `broadcastMode` flag, which alters completion and failure logic to skip stream entry deletion and use group-scoped state instead.

## DAG Dependency Resolution

Complex workflows with arbitrary dependency graphs are submitted via `FlowProducer` using a DAG representation. Nodes are submitted in topological order using Kahn's algorithm. Nodes that have dependents are created in `waiting-children` state. The `deps` array on each node establishes parent-child relationships, and multi-parent support is achieved via `registerParent` calls that add the job to each parent's dependency set. If the dependency graph contains a cycle, a `CycleError` is thrown during validation before any jobs are submitted.

## Differentiators vs BullMQ

1. **Streams-first**: PEL replaces active list + lock tokens. XAUTOCLAIM replaces stalled job checker scripts. Single function library (44 functions vs 53 EVAL scripts).
2. **Native NAPI performance**: speedkey's Rust core handles I/O, freeing Node.js event loop. No ioredis overhead.
3. **Cluster-native**: Hash tags enforced at queue creation. No afterthought `{braces}` requirement.
4. **Batch API**: Use speedkey's non-atomic Batch for pipelined multi-command operations (auto-splits across cluster nodes).
5. **Built-in observability**: Events stream + OpenTelemetry via speedkey's native integration.
6. **Typed end-to-end**: Generics on Queue/Worker/Job for data and result types.
7. **Simpler reliability model**: Consumer group semantics (XREADGROUP + XACK + XAUTOCLAIM) vs lock-renew-check-stall cycle.
8. **Server Functions**: Single FUNCTION LOAD, persistent across restarts, no NOSCRIPT cache-miss errors, named calls via FCALL. BullMQ uses ephemeral EVAL/EVALSHA with 53 scripts that must be re-cached on every new connection.

## Implementation History

All phases are complete as of v0.14.0.

### Phase 1: Core (Queue + Worker + Job) - Complete

- Connection factory (blocking vs non-blocking clients)
- Key builder utilities
- Server functions: addJob, promote, complete, fail, reclaimStalled
- Queue: add, addBulk, pause, resume, close
- Worker: XREADGROUP loop, processor, concurrency, stalled recovery
- Job: data access, progress, state queries
- Tests for all above

### Phase 2: Advanced Features - Complete

- Delayed jobs (scheduled ZSet + promotion loop)
- Priorities (encoded scores)
- Retries with backoff (fixed, exponential, custom, jitter)
- Job retention (removeOnComplete/removeOnFail)
- Deduplication (simple, throttle, debounce)
- Rate limiting
- Global concurrency

### Phase 3: Flows + Events - Complete

- FlowProducer: parent-child job trees
- QueueEvents: stream-based event subscription
- Job schedulers (repeatable/cron jobs)
- Metrics collection

### Phase 4: Production Hardening - Complete

- Graceful shutdown
- Connection error recovery
- OpenTelemetry integration
- Comprehensive cluster tests
- Documentation

## Verification

- Unit tests for each server function in isolation
- Integration tests with real Valkey instance (standalone + cluster)
- Benchmark against BullMQ (jobs/sec, latency p50/p99, memory)
- Stalled job recovery test (kill worker mid-processing)
- Cluster failover test
