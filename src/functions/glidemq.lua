#!lua name=glidemq

local PRIORITY_SHIFT = 4398046511104

-- Forward declaration: terminal paths defined before the scheduler helpers
-- also advance repeatAfterComplete schedulers.
local advanceRepeatAfterComplete

-- Jobs the current chain call (completeAndFetchNext, failAndFetchNext) failed
-- at activation (cost over token bucket capacity). The reply lists them so the
-- worker can add the DLQ copy; nil outside a chain call.
local activationFailures = nil
local function noteActivationFailure(jobId, reason)
  if activationFailures then
    activationFailures[#activationFailures + 1] = { id = jobId, reason = reason }
  end
end
-- Set by fetchNextForChain when NEXT_NONE came from empty priority and LIFO
-- lists and an empty stream: the worker skips its pre-block list pop.
local chainListsEmpty = false

-- Guarded decrement of the per-queue list-active counter.
-- Used at every site that tracks completion/failure/release of a list-sourced
-- job (entryId == ''). The guard is required because healListActive cannot
-- recover from a negative counter (its early-out at <= 0 is intentional - it
-- only repairs positive drift from worker crashes), so a duplicate decrement
-- would latch the counter negative forever.
-- list-active-ids is a same-slot SET of the job IDs counted in list-active
-- (reserved or active list claims). It lets the list-active scans read the
-- claims instead of SCANning the keyspace. Every counter increment adds the
-- job and every decrement removes it.
local function listActiveIdsKey(listActiveKey)
  return listActiveKey .. '-ids'
end

local function decrListActive(listActiveKey, jobId)
  if not listActiveKey or listActiveKey == '' then return end
  if jobId then redis.call('SREM', listActiveIdsKey(listActiveKey), jobId) end
  local la = tonumber(redis.call('GET', listActiveKey)) or 0
  if la > 0 then redis.call('DECR', listActiveKey) end
end

local function incrListActive(listActiveKey, jobIds)
  redis.call('INCRBY', listActiveKey, #jobIds)
  redis.call('SADD', listActiveIdsKey(listActiveKey), unpack(jobIds))
end

-- Every member of list-active-ids is counted in list-active, so the counter is never
-- lower than the set. It gets there when the stalled sweep returned a claim of a slow
-- worker and that worker then runs or releases the claim. Raise it again.
-- pendingRelease: decrements the caller's worker is about to send for this claim.
local function raiseListActive(listActiveKey, pendingRelease)
  local floor = redis.call('SCARD', listActiveIdsKey(listActiveKey)) + pendingRelease
  local counter = tonumber(redis.call('GET', listActiveKey)) or 0
  if counter < floor then redis.call('SET', listActiveKey, tostring(floor)) end
end

-- Whether an active job was claimed from the priority/LIFO lists (no PEL
-- entry, counted in list-active). Activation stamps listSourced; hashes
-- activated by an older library fall back to the lifo/priority heuristic,
-- which misreads priority jobs that a group promoted into the stream.
local function isListSourced(listSourced, lifo, priority)
  if listSourced == '1' then return true end
  if listSourced == '0' then return false end
  return lifo == '1' or (tonumber(priority) or 0) > 0
end

-- States from which a claimed job may start running. Anything else means the
-- claim is stale: the job was reclaimed and re-activated elsewhere, finished,
-- or moved to delayed/suspended/waiting-children. A missing state field is a
-- legacy hash and stays activatable.
local function isActivatableState(state)
  return state == 'waiting' or state == 'prioritized' or state == 'group-waiting' or state == '' or not state
end

-- Priority is encoded in the high bits of scheduled scores, so it must be an
-- integer in [0, MAX_PRIORITY]. Clients validate first; this rejects a bad
-- value from any other caller before it corrupts ZSet ordering.
local MAX_PRIORITY = 2048

local function checkPriority(raw)
  if raw == nil or raw == '' then return end
  local p = tonumber(raw)
  if not p or p ~= p or p < 0 or p > MAX_PRIORITY or p ~= math.floor(p) then
    error({err = 'ERR invalid priority ' .. tostring(raw) .. ': must be an integer between 0 and ' .. MAX_PRIORITY})
  end
end

local function isQueuePaused(prefix)
  return redis.call('HGET', prefix .. 'meta', 'paused') == '1'
end

local function emitEvent(eventsKey, eventType, jobId, extraFields)
  local fields = {'event', eventType, 'jobId', tostring(jobId)}
  if extraFields then
    for i = 1, #extraFields, 2 do
      fields[#fields + 1] = extraFields[i]
      fields[#fields + 1] = extraFields[i + 1]
    end
  end
  redis.call('XADD', eventsKey, 'MAXLEN', '~', '1000', '*', unpack(fields))
end

local function markOrderingDone(jobKey, jobId, hintOrderingKey, hintOrderingSeq)
  local orderingKey = hintOrderingKey
  if not orderingKey or orderingKey == '' then
    orderingKey = redis.call('HGET', jobKey, 'orderingKey')
  end
  if not orderingKey or orderingKey == '' then
    orderingKey = redis.call('HGET', jobKey, 'groupKey')
  end
  if not orderingKey or orderingKey == '' then
    return
  end
  local orderingSeq = nil
  if hintOrderingSeq ~= nil and hintOrderingSeq ~= '' then
    orderingSeq = tonumber(hintOrderingSeq) or 0
  else
    orderingSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  end
  if orderingSeq <= 0 then
    return
  end

  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local metaKey = prefix .. 'meta'
  local doneField = 'orderdone:' .. orderingKey
  local pendingKey = prefix .. 'orderdone:pending:' .. orderingKey

  local lastDone = tonumber(redis.call('HGET', metaKey, doneField)) or 0
  if orderingSeq <= lastDone then
    redis.call('HDEL', pendingKey, tostring(orderingSeq))
    return
  end

  redis.call('HSET', pendingKey, tostring(orderingSeq), '1')
  local advanced = lastDone
  while true do
    local nextSeq = advanced + 1
    if redis.call('HEXISTS', pendingKey, tostring(nextSeq)) == 0 then
      break
    end
    redis.call('HDEL', pendingKey, tostring(nextSeq))
    advanced = nextSeq
  end
  if advanced > lastDone then
    redis.call('HSET', metaKey, doneField, tostring(advanced))
  end
end

local MAX_SKIP_ADVANCE_STEPS = 128

-- Advance nextSeq past any skip markers left by debounce on ordered jobs.
-- Skip markers are hash fields 'skip:<seq>' set when debounce deletes an ordered job.
-- Returns the advanced nextSeq. Cleans up markers via HDEL as it goes.
-- Work is bounded per call to avoid long synchronous loops.
local function advancePastSkips(groupHashKey, nextSeq)
  local steps = 0
  while steps < MAX_SKIP_ADVANCE_STEPS and redis.call('HDEL', groupHashKey, 'skip:' .. tostring(nextSeq)) == 1 do
    nextSeq = nextSeq + 1
    steps = steps + 1
  end
  return nextSeq
end

-- advancePastSkips stopped at its step cap: let the scheduler continue on its next
-- pass. NX keeps the resume time of a group that is already rate limited.
local function continueSkipsLater(prefix, groupHashKey, gk, nextSeq, now)
  if redis.call('HEXISTS', groupHashKey, 'skip:' .. tostring(nextSeq)) == 1 then
    redis.call('ZADD', prefix .. 'ratelimited', 'NX', tonumber(now) or 0, gk)
  end
end

-- A deleted ordered job can remain in groupq. Advancing only the group's
-- admission frontier lets its successor reach the stream, but the worker also
-- waits on orderdone:<orderingKey>. Advance both frontiers together.
local function consumeOrderedTombstone(prefix, groupHashKey, orderingKey, nextSeq, jobId, jobSeq)
  if nextSeq <= 0 or jobSeq ~= nextSeq then return nextSeq end
  markOrderingDone(prefix .. 'job:' .. jobId, jobId, orderingKey, jobSeq)
  nextSeq = advancePastSkips(groupHashKey, nextSeq + 1)
  redis.call('HSET', groupHashKey, 'nextSeq', tostring(nextSeq))
  return nextSeq
end

-- Refill token bucket using remainder accumulator for precision.
-- tbRefillRate is in millitokens/second. Returns current millitokens after refill.
-- Side effect: updates tbTokens, tbLastRefill, tbRefillRemainder on the group hash.
local function redisNowMs()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function tbRefill(groupHashKey, g, now)
  local tbCapacity = tonumber(g.tbCapacity) or 0
  if tbCapacity <= 0 then return 0 end
  local tbTokens = tonumber(g.tbTokens) or tbCapacity
  local refillNow = redisNowMs()
  if tbTokens >= tbCapacity then
    -- Sitting at capacity must not accumulate idle time as later refill credit.
    -- Keep the refill timeline entirely in Redis server-clock domain. A stamp ahead of
    -- the server clock (a fast caller clock wrote it) is pulled back too: left in place
    -- across a consumption, the next refill would clamp it to now with zero elapsed
    -- time and drop everything since the consumption.
    local tbLastRefill = tonumber(g.tbLastRefill) or 0
    if refillNow ~= tbLastRefill then
      redis.call('HSET', groupHashKey, 'tbLastRefill', tostring(refillNow))
      g.tbLastRefill = tostring(refillNow)
    end
    return tbCapacity
  end
  local tbRefillRate = tonumber(g.tbRefillRate) or 0
  local tbLastRefill = tonumber(g.tbLastRefill) or refillNow
  if tbLastRefill > refillNow then
    -- Normalize timestamps written by older caller-clock implementations.
    tbLastRefill = refillNow
    redis.call('HSET', groupHashKey, 'tbLastRefill', tostring(refillNow))
  end
  local tbRefillRemainder = tonumber(g.tbRefillRemainder) or 0
  local elapsed = refillNow - tbLastRefill
  if elapsed <= 0 or tbRefillRate <= 0 then return tbTokens end
  -- Cap elapsed to prevent overflow in long-idle buckets
  local maxElapsed = math.ceil(tbCapacity * 1000 / tbRefillRate)
  if elapsed > maxElapsed then elapsed = maxElapsed end
  local raw = elapsed * tbRefillRate + tbRefillRemainder
  local added = math.floor(raw / 1000)
  local newRemainder = raw % 1000
  local newTokens = math.min(tbCapacity, tbTokens + added)
  redis.call('HSET', groupHashKey,
    'tbTokens', tostring(newTokens),
    'tbLastRefill', tostring(refillNow),
    'tbRefillRemainder', tostring(newRemainder))
  return newTokens
end

local function recordMetrics(metricsKey, timestamp, duration)
  local minuteTs = timestamp - (timestamp % 60000)
  local newCount = tonumber(redis.call('HINCRBY', metricsKey, 'm:' .. minuteTs .. ':c', 1))
  if duration > 0 then
    redis.call('HINCRBY', metricsKey, 'm:' .. minuteTs .. ':d', duration)
  end
  if newCount and (newCount % 1000 == 0) then
    local cutoff = minuteTs - 86400000
    local fields = redis.call('HKEYS', metricsKey)
    local toDelete = {}
    for _, f in ipairs(fields) do
      local ts = tonumber(string.match(f, '^m:(%d+):'))
      if ts and ts < cutoff then
        toDelete[#toDelete + 1] = f
      end
    end
    if #toDelete > 0 and #toDelete <= 1000 then
      redis.call('HDEL', metricsKey, unpack(toDelete))
    elseif #toDelete > 1000 then
      for i = 1, #toDelete, 1000 do
        redis.call('HDEL', metricsKey, unpack(toDelete, i, math.min(i + 999, #toDelete)))
      end
    end
  end
end

local function xaddJob(streamKey, jobId, jobName)
  redis.call('XADD', streamKey, '*', 'jobId', jobId, 'name', jobName or '')
end

local function releaseParentIfReady(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, parentId)
  local doneCount = tonumber(redis.call('HGET', parentJobKey, 'depsCompleted')) or 0
  local remaining = redis.call('SCARD', parentDepsKey) - doneCount
  if remaining <= 0 and redis.call('HGET', parentJobKey, 'state') == 'waiting-children' then
    redis.call('HSET', parentJobKey, 'state', 'waiting')
    xaddJob(parentStreamKey, parentId, redis.call('HGET', parentJobKey, 'name'))
  end
  return remaining
end

-- A cross-queue child is registered in its parent's deps after the child
-- exists, so it can finish first. Counting that completion before the member
-- is in deps lets SCARD - depsCompleted reach 0 while other children are
-- pending. Such a completion is parked as depearly:<member> and counted once
-- the member is registered.
local function countEarlyDeps(parentDepsKey, parentJobKey)
  if (tonumber(redis.call('HGET', parentJobKey, 'depsEarly')) or 0) <= 0 then return false end
  local counted = false
  local fields = redis.call('HKEYS', parentJobKey)
  for i = 1, #fields do
    local f = fields[i]
    if string.sub(f, 1, 9) == 'depearly:' then
      local member = string.sub(f, 10)
      if redis.call('SISMEMBER', parentDepsKey, member) == 1 then
        redis.call('HDEL', parentJobKey, f)
        redis.call('HINCRBY', parentJobKey, 'depsEarly', -1)
        if redis.call('HSETNX', parentJobKey, 'depdone:' .. member, '1') == 1 then
          redis.call('HINCRBY', parentJobKey, 'depsCompleted', 1)
          counted = true
        end
      end
    end
  end
  return counted
end

-- Complete one parent dependency without recreating a parent removed while its
-- child was still in flight. All callers run inside a single FCALL, so the
-- EXISTS/HSETNX sequence is atomic with respect to removal and completion.
local function completeParentDependency(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, depsMember, parentId)
  if redis.call('EXISTS', parentJobKey) == 0 then
    return -1
  end
  if redis.call('SISMEMBER', parentDepsKey, depsMember) == 0 then
    if redis.call('HSETNX', parentJobKey, 'depearly:' .. depsMember, '1') == 1 then
      redis.call('HINCRBY', parentJobKey, 'depsEarly', 1)
      -- Index the parent so glidemq_healEarlyDeps can count this completion
      -- if the member is later registered with a plain SADD (older producer)
      -- and no further child completion arrives.
      redis.call('SADD', string.sub(parentJobKey, 1, #parentJobKey - #('job:' .. parentId)) .. 'deps-early', parentId)
    end
    local doneCount = tonumber(redis.call('HGET', parentJobKey, 'depsCompleted')) or 0
    return redis.call('SCARD', parentDepsKey) - doneCount
  end
  local counted = countEarlyDeps(parentDepsKey, parentJobKey)
  local depMarker = 'depdone:' .. depsMember
  if redis.call('HSETNX', parentJobKey, depMarker, '1') == 1 then
    redis.call('HINCRBY', parentJobKey, 'depsCompleted', 1)
    counted = true
  end
  if not counted then
    local doneCount = tonumber(redis.call('HGET', parentJobKey, 'depsCompleted')) or 0
    return redis.call('SCARD', parentDepsKey) - doneCount
  end
  return releaseParentIfReady(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, parentId)
end

local function groupqScore(jobKey, jobId)
  local seq = tonumber(redis.call('HGET', jobKey, 'orderingSeq'))
  if seq and seq > 0 then return seq end
  local num = tonumber(jobId)
  if num then return num end
  -- String IDs: use timestamp from job hash to preserve insertion order
  local ts = tonumber(redis.call('HGET', jobKey, 'timestamp'))
  if ts then return ts end
  return 0
end

-- True for a job that started before and still holds its group slot. deferActive can
-- rewind nextSeq behind such a job, so its sequence alone does not tell.
local function isReturningJob(orderingSeq, nextSeq, retainedSlot)
  return orderingSeq > 0 and nextSeq > 0 and (orderingSeq < nextSeq or retainedSlot == '1')
end

local function returningSlotsKey(prefix, groupKey)
  return prefix .. 'groupreturn:' .. groupKey
end

local function legacyReturningSlotsKey(prefix, groupKey)
  return prefix .. 'group:return:' .. groupKey
end

-- Version 115 stored retained-return slots under group:return:<key>. That
-- namespace can now be a HASH for the valid user ordering key return:<key>,
-- so migrate only a legacy ZSET and leave every other key type untouched.
local function migrateLegacyReturningSlots(prefix, groupKey)
  local legacyKey = legacyReturningSlotsKey(prefix, groupKey)
  if redis.call('TYPE', legacyKey).ok ~= 'zset' then return end
  local entries = redis.call('ZRANGE', legacyKey, 0, -1, 'WITHSCORES')
  local currentKey = returningSlotsKey(prefix, groupKey)
  for i = 1, #entries, 2 do
    redis.call('ZADD', currentKey, entries[i + 1], entries[i])
  end
  redis.call('UNLINK', legacyKey)
end

local function groupHashKey(prefix, groupKey)
  local key = prefix .. 'group:' .. groupKey
  if string.sub(groupKey, 1, 7) == 'return:' and redis.call('TYPE', key).ok == 'zset' then
    migrateLegacyReturningSlots(prefix, string.sub(groupKey, 8))
  end
  return key
end

-- An active ordered job keeps its group slot while it waits for its next run. A stalled
-- claim that was never activated has no slot. Call it before the state changes.
local function retainOrderedSlot(jobKey)
  local vals = redis.call('HMGET', jobKey, 'state', 'orderingSeq')
  if vals[1] == 'active' and (tonumber(vals[2]) or 0) > 0 then
    redis.call('HSET', jobKey, 'retainedSlot', '1')
  end
end

-- Record a skip marker for an ordered job that will never run. A returning
-- rate-limited job retains an active group slot while it is parked, so its
-- terminal path must release that exact slot before successors can progress.
local function closeOrderingHole(jobKey, jobId, now)
  local gk = redis.call('HGET', jobKey, 'groupKey')
  local orderingSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  if not gk or gk == '' or orderingSeq <= 0 then return end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local groupHashKey = groupHashKey(prefix, gk)
  migrateLegacyReturningSlots(prefix, gk)
  -- advancePastSkips only looks at nextSeq and later, so a marker for a job that
  -- already ran would stay in the group hash forever.
  if orderingSeq >= (tonumber(redis.call('HGET', groupHashKey, 'nextSeq')) or 0) then
    redis.call('HSET', groupHashKey, 'skip:' .. tostring(orderingSeq), '1')
  end
  redis.call('ZREM', returningSlotsKey(prefix, gk), jobId)
  if redis.call('HDEL', jobKey, 'retainedSlot') == 1 then
    local active = tonumber(redis.call('HGET', groupHashKey, 'active')) or 0
    if active > 0 then redis.call('HSET', groupHashKey, 'active', tostring(active - 1)) end
  end
end

-- keepSkips looks past skip markers without consuming them. The promoted job's
-- own ordering gate consumes them.
local function releaseGroupSlotAndPromote(jobKey, jobId, now, hintGroupKey, keepSlot, keepSkips)
  local gk = hintGroupKey
  if not gk or gk == '' then
    gk = redis.call('HGET', jobKey, 'groupKey')
  end
  if not gk or gk == '' then return end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local groupHashKey = groupHashKey(prefix, gk)
  migrateLegacyReturningSlots(prefix, gk)
  -- Load all group fields in one call
  local gFields = redis.call('HGETALL', groupHashKey)
  local g = {}
  for gf = 1, #gFields, 2 do g[gFields[gf]] = gFields[gf + 1] end
  local cur = tonumber(g.active) or 0
  local newActive = cur
  if not keepSlot then
    redis.call('HDEL', jobKey, 'retainedSlot')
    redis.call('ZREM', returningSlotsKey(prefix, gk), jobId)
    newActive = (cur > 0) and (cur - 1) or 0
    if cur > 0 then
      redis.call('HSET', groupHashKey, 'active', tostring(newActive))
    end
  end
  local waitListKey = prefix .. 'groupq:' .. gk
  local waitLen = redis.call('ZCARD', waitListKey)
  if waitLen == 0 then return end
  -- Concurrency gate: if still at or above max after decrement, do not promote
  local maxConc = tonumber(g.maxConcurrency) or 0
  if maxConc > 0 and newActive >= maxConc then return end
  -- Rate limit gate (skip if now is nil or 0 for safe fallback)
  -- Only blocks promotion; does NOT increment rateCount. moveToActive handles counting.
  local rateMax = tonumber(g.rateMax) or 0
  local rateRemaining = 0
  local ts = tonumber(now) or 0
  if ts > 0 and rateMax > 0 then
    local rateDuration = tonumber(g.rateDuration) or 0
    if rateDuration > 0 then
      local rateWindowStart = tonumber(g.rateWindowStart) or 0
      local rateCount = tonumber(g.rateCount) or 0
      if ts - rateWindowStart < rateDuration then
        if rateCount >= rateMax then
          -- Window active and at capacity: do not promote, register for scheduler
          local rateLimitedKey = prefix .. 'ratelimited'
          redis.call('ZADD', rateLimitedKey, rateWindowStart + rateDuration, gk)
          return
        end
        rateRemaining = rateMax - rateCount
      end
    end
  end
  local nextSeq = tonumber(g.nextSeq) or 0
  -- Token bucket gate: check head job cost before promoting
  local tbCap = tonumber(g.tbCapacity) or 0
  if ts > 0 and tbCap > 0 then
    local tbTokensCur = tbRefill(groupHashKey, g, ts)
    -- Peek at head job, skipping tombstones and DLQ'd jobs (up to 10 iterations)
    local tbCheckPasses = 0
    local tbOk = false
    while tbCheckPasses < 10 do
      tbCheckPasses = tbCheckPasses + 1
      local headMembers = redis.call('ZRANGE', waitListKey, 0, 0)
      local headJobId = headMembers[1]
      if not headJobId then break end
      local headJobKey = prefix .. 'job:' .. headJobId
      -- Tombstone guard: job hash deleted - remove and check next
      if redis.call('EXISTS', headJobKey) == 0 then
        local tombstoneSeq = tonumber(redis.call('ZSCORE', waitListKey, headJobId)) or 0
        redis.call('ZREM', waitListKey, headJobId)
        nextSeq = consumeOrderedTombstone(prefix, groupHashKey, gk, nextSeq, headJobId, tombstoneSeq)
      else
        local headCost = tonumber(redis.call('HGET', headJobKey, 'cost')) or 1000
        -- DLQ guard: cost > capacity - remove, fail, check next
        if headCost > tbCap and not activationFailures then
          -- Only a chain call can report a job it fails here, for the DLQ copy.
          -- Promote the job instead: its own claim fails and reports it.
          tbOk = true
          break
        elseif headCost > tbCap then
          local metricsKey = prefix .. 'metrics:failed'
          local processedOn = tonumber(redis.call('HGET', headJobKey, 'processedOn')) or ts
          redis.call('ZREM', waitListKey, headJobId)
          redis.call('ZADD', prefix .. 'failed', ts, headJobId)
          markOrderingDone(headJobKey, headJobId, gk, tonumber(redis.call('HGET', headJobKey, 'orderingSeq')) or 0)
          redis.call('HSET', headJobKey,
            'state', 'failed',
            'failedReason', 'cost exceeds token bucket capacity',
            'finishedOn', tostring(ts))
          advanceRepeatAfterComplete(headJobKey, prefix, ts)
          noteActivationFailure(headJobId, 'cost exceeds token bucket capacity')
          emitEvent(prefix .. 'events', 'failed', headJobId, {'failedReason', 'cost exceeds token bucket capacity'})
          recordMetrics(metricsKey, ts, ts - processedOn)
          closeOrderingHole(headJobKey, headJobId, ts)
          -- The keepSkips look-ahead below reads the markers from g.
          g['skip:' .. (redis.call('HGET', headJobKey, 'orderingSeq') or '')] = '1'
        elseif tbTokensCur < headCost then
          -- Not enough tokens: register delay and skip promotion
          local tbRateVal = tonumber(g.tbRefillRate) or 0
          if tbRateVal <= 0 then break end
          local tbDelayMs = math.ceil((headCost - tbTokensCur) * 1000 / tbRateVal)
          local rateLimitedKey = prefix .. 'ratelimited'
          redis.call('ZADD', rateLimitedKey, ts + tbDelayMs, gk)
          return
        else
          tbOk = true
          break
        end
      end
    end
    if not tbOk and tbCheckPasses >= 10 then
      -- Continue oversized-head cleanup on the bounded rate-limited sweep.
      -- Calling closeOrderingHole recursively here can overflow Lua's stack.
      redis.call('ZADD', prefix .. 'ratelimited', ts, gk)
      return
    end
  end
  -- Calculate how many slots are available for promotion
  local available = 1
  if maxConc > 0 then
    available = math.min(maxConc - newActive, 1000)
  else
    available = math.min(waitLen, 1000)
  end
  -- Cap by rate limit remaining if a window is active
  if rateRemaining > 0 then
    available = math.min(available, rateRemaining)
  end
  local streamKey = prefix .. 'stream'
  if nextSeq > 0 and keepSkips then
    while g['skip:' .. tostring(nextSeq)] do nextSeq = nextSeq + 1 end
  elseif nextSeq > 0 then
    local advanced = advancePastSkips(groupHashKey, nextSeq)
    if advanced > nextSeq then
      redis.call('HSET', groupHashKey, 'nextSeq', tostring(advanced))
      nextSeq = advanced
    end
  end
  local promoted = 0
  -- A promoted job that waits its turn continues the skip advance when it releases its
  -- slot. A returning job does not move nextSeq, so it does not stand in for that.
  local turnTaken = false
  local maxIter = available + 20
  local iter = 0
  while promoted < available and iter < maxIter do
    iter = iter + 1
    local zpResult = redis.call('ZPOPMIN', waitListKey, 1)
    local nextJobId = zpResult[1]
    local nextJobScore = tonumber(zpResult[2]) or 0
    if not nextJobId then break end
    local nextJobKey = prefix .. 'job:' .. nextJobId
    -- Skip stale entries (job no longer in group-waiting state)
    local nextState = redis.call('HGET', nextJobKey, 'state')
    if nextState ~= 'group-waiting' then
      -- Stale: already processed via another path. Discard.
      if nextState == nil then
        nextSeq = consumeOrderedTombstone(prefix, groupHashKey, gk, nextSeq, nextJobId, nextJobScore)
      end
    else
      local returning = false
      if nextSeq > 0 then
        local jobMeta = redis.call('HMGET', nextJobKey, 'orderingSeq', 'retainedSlot')
        local jobSeq = tonumber(jobMeta[1]) or 0
        returning = isReturningJob(jobSeq, nextSeq, jobMeta[2])
        if jobSeq > nextSeq and not returning then
          -- Future job: put back and stop promoting
          redis.call('ZADD', waitListKey, jobSeq, nextJobId)
          if not turnTaken then continueSkipsLater(prefix, groupHashKey, gk, nextSeq, now) end
          break
        end
      end
      xaddJob(streamKey, nextJobId, redis.call('HGET', nextJobKey, 'name'))
      redis.call('HSET', nextJobKey, 'state', 'waiting')
      promoted = promoted + 1
      -- Don't advance nextSeq here; moveToActive does it on actual activation
      if nextSeq > 0 and not returning then
        nextSeq = nextSeq + 1 -- local only, for stale skip in next iteration
        turnTaken = true
      end
    end
  end
end

-- Promote parked jobs without releasing a slot, unless a group rate-limit
-- pause is still active.
local function promoteParked(jobKey, jobId, now, gk, keepSkips)
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local resumeAt = tonumber(redis.call('ZSCORE', prefix .. 'ratelimited', gk)) or 0
  if resumeAt > now then return end
  releaseGroupSlotAndPromote(jobKey, jobId, now, gk, true, keepSkips)
end

-- Wake a successor after closing a non-running ordering hole. The release
-- helper is iterative and bounded, so this does not recurse through
-- consecutive oversized heads.
local function closeOrderingHoleAndPromote(jobKey, jobId, now)
  closeOrderingHole(jobKey, jobId, now)
  local gk = redis.call('HGET', jobKey, 'groupKey')
  if not gk or gk == '' then return end
  promoteParked(jobKey, jobId, now, gk)
end

-- An ordering gate just parked jobId behind nextSeq. No job may be running in the
-- group, so no release would follow: hand off to a parked head that is already
-- eligible, and keep consuming skip markers when the gate stopped at the step cap.
local function wakeAfterOrderedPark(jobKey, jobId, now, gk, groupHashKey, waitListKey, nextSeq)
  local head = redis.call('ZRANGE', waitListKey, 0, 0, 'WITHSCORES')
  if (tonumber(head[2]) or 0) > nextSeq and
     redis.call('HEXISTS', groupHashKey, 'skip:' .. tostring(nextSeq)) == 0 then
    return
  end
  promoteParked(jobKey, jobId, now, gk)
end

-- Activating jobId moved nextSeq forward, so a successor parked by the ordering gate
-- may now be eligible. Promote it here: this job can hold its slot indefinitely
-- (suspend, waiting-children), so its release is not a timely wake-up. Call it after
-- the activation has updated active and nextSeq. Skip markers stay in place: a worker
-- that is pausing or closing hands jobId back, and deferActive would write them again.
local function promoteSuccessorAfterActivation(jobKey, jobId, now, gk, waitListKey, nextSeq, active, maxConc)
  if maxConc > 0 and active >= maxConc then return end
  local head = redis.call('ZRANGE', waitListKey, 0, 0, 'WITHSCORES')
  if not head[1] then return end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  if tonumber(head[2]) > nextSeq and
     redis.call('HEXISTS', prefix .. 'group:' .. gk, 'skip:' .. tostring(nextSeq)) == 0 then
    return
  end
  promoteParked(jobKey, jobId, now, gk, true)
end

-- A returning job moves neither active nor nextSeq, but in a group with a rate limit or a
-- token bucket its start can take the turn that the scheduler gave the group. Wake a parked
-- successor, which registers the group for the next window or refill. In a full group only
-- another returning job can start, because it holds its slot: register the group for it.
local function wakeAfterReturningStart(jobKey, jobId, now, gk, waitListKey, nextSeq, active, maxConc)
  if maxConc <= 0 or active < maxConc then
    promoteSuccessorAfterActivation(jobKey, jobId, now, gk, waitListKey, nextSeq, active, maxConc)
    return
  end
  local headId = redis.call('ZRANGE', waitListKey, 0, 0)[1]
  if not headId then return end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local head = redis.call('HMGET', prefix .. 'job:' .. headId, 'orderingSeq', 'retainedSlot')
  if not isReturningJob(tonumber(head[1]) or 0, nextSeq, head[2]) then return end
  local resumeAt = now
  local window = redis.call('HMGET', prefix .. 'group:' .. gk, 'rateMax', 'rateCount', 'rateWindowStart', 'rateDuration')
  local rateMax = tonumber(window[1]) or 0
  if rateMax > 0 and (tonumber(window[2]) or 0) >= rateMax then
    resumeAt = math.max(now, (tonumber(window[3]) or 0) + (tonumber(window[4]) or 0))
  end
  redis.call('ZADD', prefix .. 'ratelimited', 'NX', resumeAt, gk)
end

-- Extract the queue's hash tag from a queue prefix. The configured prefix may
-- itself contain braces, so only the final tag is the queue name.
local function extractQueueTag(queuePrefix)
  return string.match(queuePrefix, '{([^{}]+)}$')
end

-- Persist a retryable cross-queue parent notification on this child's hash
-- slot. The scheduler later calls completeChild using only the parent keys.
-- Member: JSON array [parentQueueName, parentId, childQueuePrefix:childId]
local function enqueueCrossQueueParentNotify(prefix, jobId, parentQueueName, parentId)
  if not parentQueueName or parentQueueName == '' or not parentId or parentId == '' then return nil end
  local childQueueName = extractQueueTag(string.sub(prefix, 1, #prefix - 1))
  if childQueueName and parentQueueName == childQueueName then return nil end
  local childQueuePrefix = string.sub(prefix, 1, #prefix - 1)
  local member = cjson.encode({parentQueueName, parentId, childQueuePrefix .. ':' .. jobId})
  redis.call('SADD', prefix .. 'xq-pending', member)
  return member
end

local function appendParentNotifications(result, notifications)
  if #notifications == 0 then return result end
  result[#result + 1] = '__glidemq_parent_notifications__'
  result[#result + 1] = cjson.encode(notifications)
  return result
end

-- Close a chain call: append the activation-failure marker (before the parent
-- notifications marker, which parsers read from the end) and stop collecting.
local function finishChainReply(result, notifications)
  if activationFailures and #activationFailures > 0 then
    result[#result + 1] = '__glidemq_failed_activations__'
    result[#result + 1] = cjson.encode(activationFailures)
  end
  activationFailures = nil
  if chainListsEmpty then
    result[#result + 1] = '__glidemq_lists_empty__'
    result[#result + 1] = '1'
  end
  chainListsEmpty = false
  return appendParentNotifications(result, notifications or {})
end

local function addParentNotification(notifications, seen, member)
  if member and not seen[member] then
    seen[member] = true
    notifications[#notifications + 1] = member
  end
end

-- A debounce replacement of a cross-queue child inherits the replaced
-- children's parent dependency (replacedIds, JSON array of job IDs), so the
-- parent is not released between the replacement and its registration.
local function decodeReplacedIds(raw)
  if not raw or raw == '' then return nil end
  local ok, ids = pcall(cjson.decode, raw)
  if ok and type(ids) == 'table' then return ids end
  return nil
end

-- Record the cross-queue tree-parent notifications of a finished child and of
-- every child it replaced.
local function enqueueTreeParentNotifies(prefix, jobId, parentQueue, parentId, replacedRaw, notifications, seen)
  addParentNotification(notifications, seen, enqueueCrossQueueParentNotify(prefix, jobId, parentQueue, parentId))
  local ids = decodeReplacedIds(replacedRaw)
  if not ids then return end
  for i = 1, #ids do
    addParentNotification(notifications, seen,
      enqueueCrossQueueParentNotify(prefix, tostring(ids[i]), parentQueue, parentId))
  end
end

-- Resolve the parents of a child that is deleted before it completes (job
-- removal, debounce replacement) so they do not wait for it forever.
-- Same-queue tree and DAG parents are resolved here; cross-queue parents are
-- recorded in xq-pending and their members returned for eager delivery.
-- readChildParents captures the edges before the child hash and its parents
-- SET are deleted.
local function readChildParents(prefix, jobKey, jobId)
  local parent = redis.call('HMGET', jobKey, 'parentQueue', 'parentId', 'replacedIds')
  return {
    parentQueue = parent[1],
    parentId = parent[2],
    replacedIds = parent[3],
    dagParents = redis.call('SMEMBERS', prefix .. 'parents:' .. jobId),
  }
end

local function resolveRemovedChildParents(prefix, jobId, eventsKey, edges)
  local notifications = {}
  local seen = {}
  local queuePrefix = string.sub(prefix, 1, #prefix - 1)
  local depsMember = queuePrefix .. ':' .. jobId
  local storedParentQueue = edges.parentQueue
  local storedParentId = edges.parentId
  if storedParentId and storedParentId ~= '' then
    if storedParentQueue == extractQueueTag(queuePrefix) then
      completeParentDependency(prefix .. 'deps:' .. storedParentId, prefix .. 'job:' .. storedParentId,
        prefix .. 'stream', eventsKey, depsMember, storedParentId)
    else
      enqueueTreeParentNotifies(prefix, jobId, storedParentQueue, storedParentId, edges.replacedIds,
        notifications, seen)
    end
  end
  local dagParents = edges.dagParents
  for pi = 1, #dagParents do
    local pEntry = dagParents[pi]
    local pSep = pEntry:find(':([^:]+)$')
    if pSep then
      local pQueue = string.sub(pEntry, 1, pSep - 1)
      local pId = string.sub(pEntry, pSep + 1)
      if pQueue == queuePrefix then
        completeParentDependency(prefix .. 'deps:' .. pId, prefix .. 'job:' .. pId, prefix .. 'stream', eventsKey, depsMember, pId)
      else
        addParentNotification(notifications, seen, enqueueCrossQueueParentNotify(prefix, jobId, extractQueueTag(pQueue), pId))
      end
    end
  end
  return notifications
end

local function expireJob(jobKey, jobId, prefix, now, curState, hintOrderingKey, hintOrderingSeq, hintGroupKey)
  if curState == 'failed' then return true end
  local wasActive = (curState == 'active')
  local failedKey = prefix .. 'failed'
  local eventsKey = prefix .. 'events'
  local metricsKey = prefix .. 'metrics:failed'
  local processedOn = tonumber(redis.call('HGET', jobKey, 'processedOn')) or now
  redis.call('ZADD', failedKey, now, jobId)
  redis.call('HSET', jobKey,
    'state', 'failed',
    'failedReason', 'expired',
    'finishedOn', tostring(now))
  advanceRepeatAfterComplete(jobKey, prefix, now)
  markOrderingDone(jobKey, jobId, hintOrderingKey, hintOrderingSeq)
  -- Only release group slot if the job was actually active (held a slot)
  if wasActive then
    releaseGroupSlotAndPromote(jobKey, jobId, now, hintGroupKey)
  else
    closeOrderingHoleAndPromote(jobKey, jobId, now)
  end
  emitEvent(eventsKey, 'expired', jobId, nil)
  recordMetrics(metricsKey, now, now - processedOn)
  return true
end

local function checkExpired(jobKey, jobId, prefix, now)
  local expireAt = tonumber(redis.call('HGET', jobKey, 'expireAt'))
  if not expireAt or expireAt <= 0 then return false end
  if now <= expireAt then return false end
  -- Idempotency guard: if already expired, skip side effects
  local curState = redis.call('HGET', jobKey, 'state')
  return expireJob(jobKey, jobId, prefix, now, curState, nil, nil, nil)
end

local function advanceIdCounter(idKey, customId)
  if not string.match(customId, '^%d+$') then return end
  local numericId = tonumber(customId)
  if numericId and numericId > 0 then
    local cur = tonumber(redis.call('GET', idKey)) or 0
    if numericId > cur then
      redis.call('SET', idKey, customId)
    end
  end
end

local function extractOrderingKeyFromOpts(optsJson)
  if not optsJson or optsJson == '' then
    return ''
  end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then
    return ''
  end
  local ordering = decoded['ordering']
  if type(ordering) ~= 'table' then
    return ''
  end
  local key = ordering['key']
  if key == nil then
    return ''
  end
  return tostring(key)
end

local function extractLifoFromOpts(optsJson)
  if not optsJson or optsJson == '' then return 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return 0 end
  return (decoded['lifo'] == true or decoded['lifo'] == 1) and 1 or 0
end

local function extractGroupConcurrencyFromOpts(optsJson)
  if not optsJson or optsJson == '' then
    return 0
  end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then
    return 0
  end
  local ordering = decoded['ordering']
  if type(ordering) ~= 'table' then
    return 0
  end
  local conc = ordering['concurrency']
  if conc == nil then
    return 0
  end
  return tonumber(conc) or 0
end

local function extractGroupRateLimitFromOpts(optsJson)
  if not optsJson or optsJson == '' then
    return 0, 0
  end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then
    return 0, 0
  end
  local ordering = decoded['ordering']
  if type(ordering) ~= 'table' then
    return 0, 0
  end
  local rl = ordering['rateLimit']
  if type(rl) ~= 'table' then
    return 0, 0
  end
  local max = tonumber(rl['max']) or 0
  local duration = tonumber(rl['duration']) or 0
  return max, duration
end

local function extractTokenBucketFromOpts(optsJson)
  if not optsJson or optsJson == '' then return 0, 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return 0, 0 end
  local ordering = decoded['ordering']
  if type(ordering) ~= 'table' then return 0, 0 end
  local tb = ordering['tokenBucket']
  if type(tb) ~= 'table' then return 0, 0 end
  local capacity = tonumber(tb['capacity']) or 0
  local refillRate = tonumber(tb['refillRate']) or 0
  return math.floor(capacity * 1000), math.floor(refillRate * 1000)
end

local function extractCostFromOpts(optsJson)
  if not optsJson or optsJson == '' then return 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return 0 end
  local cost = tonumber(decoded['cost']) or 0
  return math.floor(cost * 1000)
end

local function extractTtlFromOpts(optsJson)
  if not optsJson or optsJson == '' then return 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return 0 end
  return tonumber(decoded['ttl']) or 0
end

local function extractLockDurationFromOpts(optsJson)
  if not optsJson or optsJson == '' then return 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return 0 end
  local lockDuration = tonumber(decoded['lockDuration']) or 0
  -- Bounds must mirror MIN/MAX_JOB_LOCK_DURATION_MS in src/queue.ts and
  -- MIN/MAX_JOB_OPTS_LOCK_DURATION_MS in src/proxy/routes.ts. Out-of-range
  -- values are treated as unset so server-side reclaim falls back to the
  -- worker lockDuration / minIdleMs.
  if lockDuration < 1000 or lockDuration > 86400000 then return 0 end
  return lockDuration
end

-- Replace the numeric value of a top-level JSON field in place. Only that
-- token changes, so Lua CJSON cannot round high-precision numbers nested in
-- the job template. Returns nil when the field is absent or not a number.
local function replaceTopLevelJsonNumber(raw, field, replacement)
  local target = '"' .. field .. '"'
  local depth = 0
  local inString = false
  local escaped = false
  local i = 1
  while i <= #raw do
    local char = string.sub(raw, i, i)
    if inString then
      if escaped then
        escaped = false
      elseif char == '\\' then
        escaped = true
      elseif char == '"' then
        inString = false
      end
    elseif char == '"' then
      if depth == 1 and string.sub(raw, i, i + #target - 1) == target then
        local valueStart = i + #target
        while string.match(string.sub(raw, valueStart, valueStart), '%s') do
          valueStart = valueStart + 1
        end
        if string.sub(raw, valueStart, valueStart) == ':' then
          valueStart = valueStart + 1
          while string.match(string.sub(raw, valueStart, valueStart), '%s') do
            valueStart = valueStart + 1
          end
          local _, valueEnd = string.find(raw, '^-?[%d%.eE%+%-]+', valueStart)
          if not valueEnd then return nil end
          local nextChar = string.sub(raw, valueEnd + 1, valueEnd + 1)
          if nextChar == ',' or nextChar == '}' or string.match(nextChar, '%s') then
            return string.sub(raw, 1, valueStart - 1) .. replacement .. string.sub(raw, valueEnd + 1)
          end
          return nil
        end
      end
      inString = true
    elseif char == '{' or char == '[' then
      depth = depth + 1
    elseif char == '}' or char == ']' then
      depth = depth - 1
    end
    i = i + 1
  end
  return nil
end

local function schedulerJobId(jobKey, prefix)
  local marker = prefix .. 'job:'
  if string.sub(jobKey, 1, #marker) == marker then
    return string.sub(jobKey, #marker + 1)
  end
  return jobKey
end

-- Advance a repeat-after-complete scheduler from its awaiting-completion
-- sentinel in the same FCALL as a terminal server-side failure.
advanceRepeatAfterComplete = function(jobKey, prefix, timestamp)
  local schedulerName = redis.call('HGET', jobKey, 'schedulerName')
  if not schedulerName or schedulerName == '' then return end

  local schedulersKey = prefix .. 'schedulers'
  local raw = redis.call('HGET', schedulersKey, schedulerName)
  if not raw then return end

  local ok, config = pcall(cjson.decode, raw)
  if not ok or type(config) ~= 'table' then return end
  local repeatMs = tonumber(config['repeatAfterComplete']) or 0
  if repeatMs <= 0 or tonumber(config['nextRun']) ~= 0 then return end
  -- The tick records the job it fired (inflightJobId); a job from an earlier
  -- chain or from the previous mode does not advance the entry.
  local inflight = config['inflightJobId']
  if type(inflight) == 'string' and inflight ~= '' and inflight ~= schedulerJobId(jobKey, prefix) then return end

  local nextRun = timestamp + repeatMs
  local endDate = tonumber(config['endDate'])
  local limit = tonumber(config['limit'])
  local iterationCount = tonumber(config['iterationCount']) or 0
  if (endDate and nextRun > endDate) or (limit and iterationCount >= limit) then
    redis.call('HDEL', schedulersKey, schedulerName)
    return
  end

  local updated = replaceTopLevelJsonNumber(raw, 'nextRun', tostring(nextRun))
  if not updated then return end
  redis.call('HSET', schedulersKey, schedulerName, updated)
end

-- Delete consumers of a group that hold no pending entry and have been idle
-- longer than idleMs, skipping the caller. Bounded to MAX_CONSUMER_DELETES per
-- call; XINFO CONSUMERS itself lists every consumer of the group.
local MAX_CONSUMER_DELETES = 20
local function deleteIdleConsumers(streamKey, group, keep, idleMs)
  local ok, consumers = pcall(redis.call, 'XINFO', 'CONSUMERS', streamKey, group)
  if not ok or type(consumers) ~= 'table' then return 0 end
  local deleted = 0
  for i = 1, #consumers do
    local info = consumers[i]
    local name, pending, idle = nil, 0, 0
    if type(info) == 'table' then
      for f = 1, #info, 2 do
        if info[f] == 'name' then name = info[f + 1]
        elseif info[f] == 'pending' then pending = tonumber(info[f + 1]) or 0
        elseif info[f] == 'idle' then idle = tonumber(info[f + 1]) or 0
        end
      end
    end
    if name and name ~= keep and pending == 0 and idle > idleMs then
      redis.call('XGROUP', 'DELCONSUMER', streamKey, group, name)
      deleted = deleted + 1
      if deleted >= MAX_CONSUMER_DELETES then break end
    end
  end
  return deleted
end

-- Remove excess jobs from a sorted set in capped, stack-safe batches.
-- UNLINKs job hashes (they can be MB-sized with data + opts) and removes
-- from the set in chunks of 1000.
local function removeExcessJobs(setKey, prefix, ids)
  for i = 1, #ids do
    redis.call('UNLINK', prefix .. 'job:' .. ids[i])
  end
  for i = 1, #ids, 1000 do
    redis.call('ZREM', setKey, unpack(ids, i, math.min(i + 999, #ids)))
  end
end

-- removeOnFail retention after a terminal failure. removeMode, removeCount and
-- removeAge use the encodeRetention encoding in src/functions/index.ts. With
-- 'true' the caller skipped the failed-set entry, so only the hash is deleted.
local function applyFailRetention(failedKey, prefix, jobKey, removeMode, removeCount, removeAge, timestamp)
  -- JobOptions allows a fractional count; ZRANGE rejects a fractional index.
  removeCount = math.floor(removeCount)
  if removeMode == 'true' then
    redis.call('UNLINK', jobKey)
  elseif removeMode == 'count' and removeCount > 0 then
    local total = redis.call('ZCARD', failedKey)
    if total > removeCount then
      local excess = redis.call('ZRANGE', failedKey, 0, math.min(total - removeCount, 1000) - 1)
      if #excess > 0 then removeExcessJobs(failedKey, prefix, excess) end
    end
  elseif removeMode == 'age_count' then
    if removeAge > 0 then
      local cutoff = timestamp - (removeAge * 1000)
      local old = redis.call('ZRANGEBYSCORE', failedKey, '0', string.format('%.0f', cutoff), 'LIMIT', 0, 1000)
      if #old > 0 then removeExcessJobs(failedKey, prefix, old) end
    end
    if removeCount > 0 then
      local total = redis.call('ZCARD', failedKey)
      if total > removeCount then
        local excess = redis.call('ZRANGE', failedKey, 0, math.min(total - removeCount, 1000) - 1)
        if #excess > 0 then removeExcessJobs(failedKey, prefix, excess) end
      end
    end
  end
end

-- The job's stored removeOnFail option, in the encodeRetention encoding.
local function extractRemoveOnFailFromOpts(optsJson)
  if not optsJson or optsJson == '' then return '0', 0, 0 end
  local ok, decoded = pcall(cjson.decode, optsJson)
  if not ok or type(decoded) ~= 'table' then return '0', 0, 0 end
  local opt = decoded['removeOnFail']
  if opt == true then return 'true', 0, 0 end
  if type(opt) == 'number' then return 'count', opt, 0 end
  if type(opt) == 'table' then
    return 'age_count', tonumber(opt['count']) or 0, tonumber(opt['age']) or 0
  end
  return '0', 0, 0
end

-- Apply stall logic to a job: increment stalledCount, fail if over max, else emit stalled event.
-- Returns true if the job was moved to failed, false if only stalled.
-- subKey: broadcast mode counts stalls per subscription in job:<id>:sub:<group>
-- field 's', so a stall in one subscription does not count against another.
local function applyStalledLogic(jobKey, jobId, prefix, eventsKey, failedKey, maxStalledCount, timestamp, subKey)
  local stalledCount
  if subKey then
    -- The previous owner handed the claim back (closed or paused before
    -- running it): not a stall. Second return value marks the hand-back.
    if redis.call('HGET', subKey, 'hb') == '1' then
      redis.call('HDEL', subKey, 'hb')
      return false, true
    end
    stalledCount = redis.call('HINCRBY', subKey, 's', 1)
    -- Same retention as the per-subscription retry counter; never shorten a
    -- longer TTL a scheduled retry set.
    if redis.call('PTTL', subKey) < 86400000 then redis.call('PEXPIRE', subKey, 86400000) end
  else
    stalledCount = redis.call('HINCRBY', jobKey, 'stalledCount', 1)
  end
  if stalledCount > maxStalledCount then
    local metricsKey = prefix .. 'metrics:failed'
    local vals = redis.call('HMGET', jobKey, 'processedOn', 'opts', 'state')
    local processedOn = tonumber(vals[1]) or timestamp
    -- Same removeOnFail retention as glidemq_fail. Broadcast jobs persist for
    -- every subscription, so they keep their hash.
    local removeMode, removeCount, removeAge = '0', 0, 0
    if not subKey then
      removeMode, removeCount, removeAge = extractRemoveOnFailFromOpts(vals[2])
    end
    if removeMode ~= 'true' then
      redis.call('ZADD', failedKey, timestamp, jobId)
      redis.call('HSET', jobKey,
        'state', 'failed',
        'failedReason', 'job stalled more than maxStalledCount',
        'finishedOn', tostring(timestamp)
      )
    end
    advanceRepeatAfterComplete(jobKey, prefix, timestamp)
    markOrderingDone(jobKey, jobId)
    if subKey or vals[3] == 'active' then
      releaseGroupSlotAndPromote(jobKey, jobId, timestamp)
    else
      -- The claim was never activated: it has no slot, and nextSeq still waits for it.
      closeOrderingHoleAndPromote(jobKey, jobId, timestamp)
    end
    emitEvent(eventsKey, 'failed', jobId, {
      'failedReason', 'job stalled more than maxStalledCount'
    })
    recordMetrics(metricsKey, timestamp, timestamp - processedOn)
    if not subKey then
      applyFailRetention(failedKey, prefix, jobKey, removeMode, removeCount, removeAge, timestamp)
    end
    return true
  else
    emitEvent(eventsKey, 'stalled', jobId, nil)
    return false
  end
end

-- Upsert the group config an ordered job carries (concurrency, sliding-window
-- rate limit, token bucket). The current values are read in one HMGET.
local function upsertGroupConfig(prefix, orderingKey, orderingSeq, groupConcurrency, groupRateMax, groupRateDuration,
    tbCapacity, tbRefillRate)
  if groupConcurrency < 1 then groupConcurrency = 1 end
  local groupHashKey = groupHashKey(prefix, orderingKey)
  local cur = redis.call('HMGET', groupHashKey,
    'maxConcurrency', 'nextSeq', 'rateMax', 'rateDuration', 'tbCapacity', 'tbRefillRate')
  if (tonumber(cur[1]) or 0) ~= groupConcurrency then
    redis.call('HSET', groupHashKey, 'maxConcurrency', tostring(groupConcurrency))
  end
  -- Initialize nextSeq for ordered promotion
  if orderingSeq > 0 and not cur[2] then
    redis.call('HSET', groupHashKey, 'nextSeq', '1')
  end
  local curRateMax = tonumber(cur[3]) or 0
  if groupRateMax > 0 then
    if curRateMax ~= groupRateMax then
      redis.call('HSET', groupHashKey, 'rateMax', tostring(groupRateMax))
    end
    if (tonumber(cur[4]) or 0) ~= groupRateDuration then
      redis.call('HSET', groupHashKey, 'rateDuration', tostring(groupRateDuration))
    end
  elseif curRateMax > 0 then
    -- Clear stale rate limit fields if group was previously rate-limited
    redis.call('HDEL', groupHashKey, 'rateMax', 'rateDuration', 'rateWindowStart', 'rateCount')
  end
  local curTbCap = tonumber(cur[5]) or 0
  if tbCapacity > 0 then
    if curTbCap ~= tbCapacity then
      redis.call('HSET', groupHashKey, 'tbCapacity', tostring(tbCapacity))
    end
    if (tonumber(cur[6]) or 0) ~= tbRefillRate then
      redis.call('HSET', groupHashKey, 'tbRefillRate', tostring(tbRefillRate))
    end
    -- Initialize tokens on first setup
    if curTbCap == 0 then
      redis.call('HSET', groupHashKey,
        'tbTokens', tostring(tbCapacity),
        'tbLastRefill', tostring(redisNowMs()),
        'tbRefillRemainder', '0')
    end
  elseif curTbCap > 0 then
    redis.call('HDEL', groupHashKey, 'tbCapacity', 'tbRefillRate', 'tbTokens', 'tbLastRefill', 'tbRefillRemainder')
  end
end

redis.register_function('glidemq_version', function(keys, args)
  return '__LIBRARY_VERSION__'
end)

redis.register_function('glidemq_addJob', function(keys, args)
  local idKey = keys[1]
  assert(string.sub(idKey, -3) == ':id', 'unexpected key format: ' .. idKey)
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobName = args[1]
  local jobData = args[2]
  local jobOpts = args[3]
  local timestamp = tonumber(args[4])
  local delay = tonumber(args[5]) or 0
  local priority = tonumber(args[6]) or 0
  local parentId = args[7] or ''
  local maxAttempts = tonumber(args[8]) or 0
  local orderingKey = args[9] or ''
  local groupConcurrency = tonumber(args[10]) or 0
  local groupRateMax = tonumber(args[11]) or 0
  local groupRateDuration = tonumber(args[12]) or 0
  local tbCapacity = tonumber(args[13]) or 0
  local tbRefillRate = tonumber(args[14]) or 0
  local jobCost = tonumber(args[15]) or 0
  local ttl = tonumber(args[16]) or 0
  local customJobId = args[17] or ''
  local lifo = tonumber(args[18]) or 0
  local parentQueue = args[19] or ''
  local schedulerName = args[20] or ''
  local skipEvents = args[21] or '0'
  local budgetKey = args[22] or ''
  checkPriority(args[6])
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local effectiveCost = (jobCost > 0) and jobCost or 1000
  if orderingKey ~= '' and tbCapacity > 0 and effectiveCost > tbCapacity then
    return 'ERR:COST_EXCEEDS_CAPACITY'
  end
  local jobIdStr
  local jobKey
  if customJobId ~= '' then
    jobKey = prefix .. 'job:' .. customJobId
    if redis.call('EXISTS', jobKey) == 1 then
      return 'duplicate'
    end
    jobIdStr = customJobId
    advanceIdCounter(idKey, customJobId)
  else
    local jobId = redis.call('INCR', idKey)
    jobIdStr = tostring(jobId)
    jobKey = prefix .. 'job:' .. jobIdStr
  end
  local useGroupConcurrency = (orderingKey ~= '')
  local orderingSeq = 0
  if orderingKey ~= '' then
    local orderingMetaKey = prefix .. 'ordering'
    orderingSeq = redis.call('HINCRBY', orderingMetaKey, orderingKey, 1)
  end
  if useGroupConcurrency then
    upsertGroupConfig(prefix, orderingKey, orderingSeq, groupConcurrency, groupRateMax, groupRateDuration,
      tbCapacity, tbRefillRate)
  end
  local hashFields = {
    'id', jobIdStr,
    'name', jobName,
    'data', jobData,
    'opts', jobOpts,
    'timestamp', tostring(timestamp),
    'attemptsMade', '0',
    'delay', tostring(delay),
    'priority', tostring(priority),
    'maxAttempts', tostring(maxAttempts)
  }
  if useGroupConcurrency then
    hashFields[#hashFields + 1] = 'groupKey'
    hashFields[#hashFields + 1] = orderingKey
    if orderingSeq > 0 then
      hashFields[#hashFields + 1] = 'orderingSeq'
      hashFields[#hashFields + 1] = tostring(orderingSeq)
    end
  end
  if jobCost > 0 then
    hashFields[#hashFields + 1] = 'cost'
    hashFields[#hashFields + 1] = tostring(jobCost)
  end
  if ttl > 0 then
    hashFields[#hashFields + 1] = 'expireAt'
    hashFields[#hashFields + 1] = tostring(timestamp + ttl)
  end
  if parentId ~= '' then
    hashFields[#hashFields + 1] = 'parentId'
    hashFields[#hashFields + 1] = parentId
    if parentQueue ~= '' then
      hashFields[#hashFields + 1] = 'parentQueue'
      hashFields[#hashFields + 1] = parentQueue
    end
  end
  if schedulerName ~= '' then
    hashFields[#hashFields + 1] = 'schedulerName'
    hashFields[#hashFields + 1] = schedulerName
  end
  if budgetKey ~= '' then
    hashFields[#hashFields + 1] = 'budgetKey'
    hashFields[#hashFields + 1] = budgetKey
  end
  if lifo > 0 then
    hashFields[#hashFields + 1] = 'lifo'
    hashFields[#hashFields + 1] = '1'
  end
  if delay > 0 or priority > 0 then
    hashFields[#hashFields + 1] = 'state'
    hashFields[#hashFields + 1] = delay > 0 and 'delayed' or 'prioritized'
  else
    hashFields[#hashFields + 1] = 'state'
    hashFields[#hashFields + 1] = 'waiting'
  end
  redis.call('HSET', jobKey, unpack(hashFields))
  -- Register child in parent's deps set when parentDepsKey is provided (keys[5])
  if parentId ~= '' and parentQueue ~= '' and #keys >= 5 then
    local parentDepsKey = keys[5]
    -- prefix includes trailing colon (glide:{Q}:), so strip it for depsMember
    local queuePrefix = string.sub(prefix, 1, #prefix - 1)
    local depsMember = queuePrefix .. ':' .. jobIdStr
    redis.call('SADD', parentDepsKey, depsMember)
  end
  if delay > 0 then
    local score = priority * PRIORITY_SHIFT + (timestamp + delay)
    redis.call('ZADD', scheduledKey, score, jobIdStr)
  elseif priority > 0 then
    local score = priority * PRIORITY_SHIFT
    redis.call('ZADD', scheduledKey, score, jobIdStr)
  elseif lifo > 0 then
    local lifoKey = prefix .. 'lifo'
    redis.call('RPUSH', lifoKey, jobIdStr)
  else
    xaddJob(streamKey, jobIdStr, jobName)
  end
  if skipEvents ~= '1' then emitEvent(eventsKey, 'added', jobIdStr, {'name', jobName}) end
  return jobIdStr
end)

redis.register_function('glidemq_promote', function(keys, args)
  local scheduledKey = keys[1]
  local streamKey = keys[2]
  local eventsKey = keys[3]
  local now = tonumber(args[1])
  local MAX_PROMOTIONS = 1000
  local count = 0
  local cursorMin = 0
  while count < MAX_PROMOTIONS do
    local nextEntry = redis.call('ZRANGEBYSCORE', scheduledKey, string.format('%.0f', cursorMin), '+inf', 'WITHSCORES', 'LIMIT', 0, 1)
    if not nextEntry or #nextEntry == 0 then
      break
    end
    local firstScore = tonumber(nextEntry[2]) or 0
    local priority = math.floor(firstScore / PRIORITY_SHIFT)
    local minScore = priority * PRIORITY_SHIFT
    local maxDueScore = minScore + now
    local remaining = MAX_PROMOTIONS - count
    local members = redis.call(
      'ZRANGEBYSCORE',
      scheduledKey,
      string.format('%.0f', minScore),
      string.format('%.0f', maxDueScore),
      'LIMIT',
      0,
      remaining
    )
    for i = 1, #members do
      local member = members[i]
      local sepStart, sepEnd = string.find(member, '||', 1, true)
      local jobId = member
      local retryGroup = nil
      if sepStart then
        jobId = string.sub(member, 1, sepStart - 1)
        retryGroup = string.sub(member, sepEnd + 1)
        if retryGroup == '' then retryGroup = nil end
      end
      local prefix = string.sub(scheduledKey, 1, #scheduledKey - 9)
      local jobKey = prefix .. 'job:' .. jobId
      redis.call('ZREM', scheduledKey, member)
      count = count + 1
      if not checkExpired(jobKey, jobId, prefix, now) then
        local jobLifo = redis.call('HGET', jobKey, 'lifo')
        if jobLifo == '1' then
          local lifoKey = prefix .. 'lifo'
          redis.call('RPUSH', lifoKey, jobId)
        elseif priority > 0 then
          -- Priority jobs go to dedicated priority list, checked before LIFO and stream.
          -- LPUSH so RPOP retrieves lowest-score (highest-priority) job first.
          local priorityKey = prefix .. 'priority'
          redis.call('LPUSH', priorityKey, jobId)
        else
          local jobName = redis.call('HGET', jobKey, 'name')
          if retryGroup then
            local retryEntryId = redis.call('XADD', streamKey, '*', 'jobId', jobId, 'name', jobName or '', 'retryGroup', retryGroup)
            -- Newest stream entry of this broadcast message; glidemq_trimBroadcast
            -- keeps the hash until that entry is trimmed too.
            redis.call('HSET', jobKey, 'bcastEntry', retryEntryId)
          else
            xaddJob(streamKey, jobId, jobName)
          end
        end
        redis.call('HSET', jobKey, 'state', 'waiting')
        emitEvent(eventsKey, 'promoted', jobId, nil)
      end
      if count >= MAX_PROMOTIONS then break end
    end
    cursorMin = (priority + 1) * PRIORITY_SHIFT
  end
  return count
end)

redis.register_function('glidemq_nextDue', function(keys, args)
  local scheduledKey = keys[1]
  local rateLimitedKey = keys[2]
  local nextDue = nil

  local scheduled = redis.call('ZRANGE', scheduledKey, 0, 0, 'WITHSCORES')
  if scheduled and #scheduled >= 2 then
    local score = tonumber(scheduled[2]) or 0
    local due = score % PRIORITY_SHIFT
    nextDue = due
  end

  local limited = redis.call('ZRANGE', rateLimitedKey, 0, 0, 'WITHSCORES')
  if limited and #limited >= 2 then
    local limitedDue = tonumber(limited[2]) or 0
    if (not nextDue) or limitedDue < nextDue then
      nextDue = limitedDue
    end
  end

  if not nextDue then
    return -1
  end

  return math.floor(nextDue)
end)

redis.register_function('glidemq_tryLock', function(keys, args)
  local lockKey = keys[1]
  local token = args[1]
  local ttl = tonumber(args[2]) or 1000
  local result = redis.call('SET', lockKey, token, 'PX', tostring(ttl), 'NX')
  if result then
    return 1
  end
  return 0
end)

redis.register_function('glidemq_unlock', function(keys, args)
  local lockKey = keys[1]
  local token = args[1]
  local current = redis.call('GET', lockKey)
  if current == token then
    redis.call('DEL', lockKey)
    return 1
  end
  return 0
end)

redis.register_function('glidemq_renewLock', function(keys, args)
  local lockKey = keys[1]
  local token = args[1]
  local ttl = tonumber(args[2]) or 1000
  local current = redis.call('GET', lockKey)
  if current == token then
    redis.call('PEXPIRE', lockKey, ttl)
    return 1
  end
  return 0
end)

redis.register_function('glidemq_complete', function(keys, args)
  local streamKey = keys[1]
  local completedKey = keys[2]
  local eventsKey = keys[3]
  local jobKey = keys[4]
  local metricsKey = keys[5]
  local jobId = args[1]
  assert(string.sub(jobKey, -(4 + #jobId)) == 'job:' .. jobId, 'unexpected key format: ' .. jobKey)
  local entryId = args[2]
  local returnvalue = args[3]
  local timestamp = tonumber(args[4])
  local group = args[5]
  local removeMode = args[6] or '0'
  local removeCount = tonumber(args[7]) or 0
  local removeAge = tonumber(args[8]) or 0
  local depsMember = args[9] or ''
  local parentId = args[10] or ''
  local broadcastMode = args[11] or '0'
  local skipEvents = args[12] or '0'
  local skipMetrics = args[13] or '0'
  local cur = redis.call('HMGET', jobKey, 'revoked', 'state', 'processedOn', 'parentQueue', 'parentId', 'replacedIds')
  if cur[1] == '1' then
    return 'REVOKED'
  end
  local processedOn = tonumber(cur[3]) or timestamp
  if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  -- The job was removed while active: removeJob already released its slot,
  -- list reservation and parents. Do not recreate the hash.
  if not cur[2] then
    if entryId == '' then
      redis.call('SREM', string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active-ids', jobId)
    end
    return ''
  end
  -- removeOnComplete:true deletes the hash below; nothing in this script reads
  -- the completed state, returnvalue or finishedOn, so skip those writes.
  local removeNow = removeMode == 'true' and broadcastMode ~= '1'
  if not removeNow then
    redis.call('ZADD', completedKey, timestamp, jobId)
    redis.call('HSET', jobKey,
      'state', 'completed',
      'returnvalue', returnvalue,
      'finishedOn', tostring(timestamp)
    )
  end
  markOrderingDone(jobKey, jobId)
  releaseGroupSlotAndPromote(jobKey, jobId, timestamp)
  if skipEvents ~= '1' then emitEvent(eventsKey, 'completed', jobId, {'returnvalue', returnvalue}) end
  if skipMetrics ~= '1' then recordMetrics(metricsKey, timestamp, timestamp - processedOn) end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local storedParentQueue = cur[4]
  local storedParentId = cur[5]
  local parentNotifications = {}
  local parentNotificationSet = {}
  enqueueTreeParentNotifies(prefix, jobId, storedParentQueue, storedParentId,
    cur[6], parentNotifications, parentNotificationSet)
  if broadcastMode ~= '1' then
    if removeNow then
      redis.call('UNLINK', jobKey)
    elseif removeMode == 'count' and removeCount > 0 then
      local total = redis.call('ZCARD', completedKey)
      if total > removeCount then
        local excess = redis.call('ZRANGE', completedKey, 0, math.min(total - removeCount, 1000) - 1)
        if #excess > 0 then removeExcessJobs(completedKey, prefix, excess) end
      end
    elseif removeMode == 'age_count' then
      if removeAge > 0 then
        local cutoff = timestamp - (removeAge * 1000)
        local old = redis.call('ZRANGEBYSCORE', completedKey, '0', string.format('%.0f', cutoff), 'LIMIT', 0, 1000)
        if #old > 0 then removeExcessJobs(completedKey, prefix, old) end
      end
      if removeCount > 0 then
        local total = redis.call('ZCARD', completedKey)
        if total > removeCount then
          local excess = redis.call('ZRANGE', completedKey, 0, math.min(total - removeCount, 1000) - 1)
          if #excess > 0 then removeExcessJobs(completedKey, prefix, excess) end
        end
      end
    end
  end
  if depsMember ~= '' and parentId ~= '' and #keys >= 9 then
    local parentDepsKey = keys[6]
    local parentJobKey = keys[7]
    local parentStreamKey = keys[8]
    local parentEventsKey = keys[9]
    completeParentDependency(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, depsMember, parentId)
  elseif storedParentQueue == extractQueueTag(string.sub(prefix, 1, #prefix - 1)) and storedParentId and storedParentId ~= '' then
    completeParentDependency(
      prefix .. 'deps:' .. storedParentId,
      prefix .. 'job:' .. storedParentId,
      prefix .. 'stream',
      prefix .. 'events',
      string.sub(prefix, 1, #prefix - 1) .. ':' .. jobId,
      storedParentId
    )
  end
  -- DAG multi-parent: notify additional same-queue parents via parents SET
  local parentsKey = prefix .. 'parents:' .. jobId
  local dagParents = redis.call('SMEMBERS', parentsKey)
  if dagParents and #dagParents > 0 then
    local childQueuePrefix = string.sub(prefix, 1, #prefix - 1)
    local dagDepsMember = childQueuePrefix .. ':' .. jobId
    for pi = 1, #dagParents do
      local pEntry = dagParents[pi]
      -- Format: "parentQueuePrefix:parentId" where prefix is glide:{qname}
      -- Must find LAST colon (not first, since prefix contains colons in {})
      local pSep = pEntry:find(':([^:]+)$')
      if pSep then
        local pQueue = string.sub(pEntry, 1, pSep - 1)
        local pId = string.sub(pEntry, pSep + 1)
        -- Only handle same-queue parents atomically in Lua.
        -- Cross-queue parents are skipped here because their keys use a different
        -- hash tag (different prefix), which may route to a different cluster slot.
        -- The TypeScript layer handles cross-queue parent notification separately.
        if pQueue == childQueuePrefix then
          local pPrefix = prefix
          local pJobKey = pPrefix .. 'job:' .. pId
          local pDepsKey = pPrefix .. 'deps:' .. pId
          local pStreamKey = pPrefix .. 'stream'
          local pEventsKey = pPrefix .. 'events'
          completeParentDependency(pDepsKey, pJobKey, pStreamKey, pEventsKey, dagDepsMember, pId)
        else
          local pTag = extractQueueTag(pQueue)
          addParentNotification(
            parentNotifications,
            parentNotificationSet,
            enqueueCrossQueueParentNotify(prefix, jobId, pTag, pId)
          )
        end
      end
    end
  end
  if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end
  return #parentNotifications > 0 and cjson.encode(parentNotifications) or ''
end)

-- Fetch phases shared by completeAndFetchNext and failAndFetchNext: pop the
-- next job from the priority list, the LIFO list or the stream, gate it
-- (ordering, group concurrency, token bucket, rate window) and activate it.
-- Returns {'NEXT_NONE', jobId}, {'NEXT_REVOKED', jobId, nextJobId, nextEntryId}
-- or {'NEXT_HASH', jobId, nextJobId, nextEntryId, field1, value1, ...}.
local function fetchNextForChain(prefix, streamKey, eventsKey, failedMetricsKey, group, consumer, timestamp, skipEvents, skipMetrics, jobId)
  -- Return protocol (array-based to avoid cjson encode/decode per job):
  -- Cross-queue completions append '__glidemq_parent_notifications__', JSON members.
  -- {'NEXT_NONE', completedJobId, ...}
  -- {'NEXT_REVOKED', completedJobId, nextJobId, nextEntryId, ...}
  -- {'NEXT_HASH', completedJobId, nextJobId, nextEntryId, field1, value1, field2, value2, ..., ...}

  -- Global concurrency: a claim held in the PEL by a worker waiting for a slot
  -- (GLOBAL_FULL) counts as pending, so a chain claim here would overshoot.
  local gcLimit = tonumber(redis.call('HGET', prefix .. 'meta', 'globalConcurrency')) or 0
  if gcLimit > 0 then
    local ok_gc, pendingSummary = pcall(redis.call, 'XPENDING', streamKey, group)
    local pendingCount = (ok_gc and pendingSummary and tonumber(pendingSummary[1])) or 0
    local listActiveCount = tonumber(redis.call('GET', prefix .. 'list-active')) or 0
    if pendingCount + listActiveCount >= gcLimit then
      return {'NEXT_NONE', jobId}
    end
  end

  -- Phase 1.0: Try priority list first (highest priority: priority > LIFO > FIFO)
  local priorityKey = prefix .. 'priority'
  local listsEmpty = false
  for _priAttempt = 1, 3 do
    local priJobId = redis.call('RPOP', priorityKey)
    if not priJobId then
      listsEmpty = true
      break  -- priority list is empty
    end

    local priJobKey = prefix .. 'job:' .. priJobId
    -- Single HMGET replaces EXISTS + HGET 'revoked' + checkExpired HGET 'expireAt' (3 → 1)
    local priMeta = redis.call('HMGET', priJobKey, 'state', 'revoked', 'expireAt', 'groupKey', 'orderingSeq', 'retainedSlot')
    if priMeta[1] and isActivatableState(priMeta[1]) then
      if priMeta[2] ~= '1' then
        local priExpireAt = tonumber(priMeta[3])
        if not priExpireAt or priExpireAt <= 0 or timestamp <= priExpireAt then
          -- Check ordering/group gates for priority-list jobs
          local priGroupKey = priMeta[4]
          if priGroupKey and priGroupKey ~= '' then
            local priGroupHashKey = prefix .. 'group:' .. priGroupKey
            local priGrpFields = redis.call('HGETALL', priGroupHashKey)
            local priGrp = {}
            for pf = 1, #priGrpFields, 2 do priGrp[priGrpFields[pf]] = priGrpFields[pf + 1] end
            local priOrdSeq = tonumber(priMeta[5]) or 0
            local priNextSeq = tonumber(priGrp.nextSeq) or 0
            if priNextSeq > 0 then
              local priAdv = advancePastSkips(priGroupHashKey, priNextSeq)
              if priAdv > priNextSeq then
                redis.call('HSET', priGroupHashKey, 'nextSeq', tostring(priAdv))
                priNextSeq = priAdv
              end
            end
            local priMaxConc = tonumber(priGrp.maxConcurrency) or 0
            local priActive = tonumber(priGrp.active) or 0
            local priWaitListKey = prefix .. 'groupq:' .. priGroupKey
            local priReturning = isReturningJob(priOrdSeq, priNextSeq, priMeta[6])
            local priBehind = priOrdSeq > 0 and priNextSeq > 0 and priOrdSeq > priNextSeq and not priReturning
            -- Ordering gate or concurrency gate (skip for returning step-jobs)
            if priBehind or
               (priMaxConc > 0 and priActive >= priMaxConc and not priReturning) then
              local priScore = priOrdSeq > 0 and priOrdSeq or tonumber(priJobId) or 0
              redis.call('ZADD', priWaitListKey, priScore, priJobId)
              redis.call('HSET', priJobKey, 'state', 'group-waiting')
              if priBehind then
                wakeAfterOrderedPark(priJobKey, priJobId, tonumber(timestamp), priGroupKey,
                  priGroupHashKey, priWaitListKey, priNextSeq)
              end
            else
              local priTbCapacity = tonumber(priGrp.tbCapacity) or 0
              local priTbBlocked = false
              local priTbDelay = 0
              local priJobCostVal = 0
              if priTbCapacity > 0 then
                local priTbTokens = tbRefill(priGroupHashKey, priGrp, tonumber(timestamp))
                priJobCostVal = tonumber(redis.call('HGET', priJobKey, 'cost')) or 1000
                if priJobCostVal > priTbCapacity then
                  local priProcessedOn = tonumber(redis.call('HGET', priJobKey, 'processedOn')) or tonumber(timestamp)
                  redis.call('ZADD', prefix .. 'failed', tonumber(timestamp), priJobId)
                  redis.call('HSET', priJobKey,
                    'state', 'failed',
                    'failedReason', 'cost exceeds token bucket capacity',
                    'finishedOn', tostring(timestamp))
                  advanceRepeatAfterComplete(priJobKey, prefix, tonumber(timestamp))
                  noteActivationFailure(priJobId, 'cost exceeds token bucket capacity')
                  if skipEvents ~= '1' then emitEvent(eventsKey, 'failed', priJobId, {'failedReason', 'cost exceeds token bucket capacity'}) end
                  if skipMetrics ~= '1' then recordMetrics(prefix .. 'metrics:failed', tonumber(timestamp), tonumber(timestamp) - priProcessedOn) end
                  if priOrdSeq > 0 then
                    markOrderingDone(priJobKey, priJobId, priGroupKey, priOrdSeq)
                    closeOrderingHoleAndPromote(priJobKey, priJobId, tonumber(timestamp))
                  end
                elseif priTbTokens < priJobCostVal then
                  priTbBlocked = true
                  local priTbRefillRateVal = math.max(tonumber(priGrp.tbRefillRate) or 0, 1)
                  priTbDelay = math.ceil((priJobCostVal - priTbTokens) * 1000 / priTbRefillRateVal)
                end
              end
              local priRateMax = tonumber(priGrp.rateMax) or 0
              local priRlBlocked = false
              local priRlDelay = 0
              if not priTbBlocked and priJobCostVal <= priTbCapacity and priRateMax > 0 then
                local priRateDuration = tonumber(priGrp.rateDuration) or 0
                local priRateWindowStart = tonumber(priGrp.rateWindowStart) or 0
                local priRateCount = tonumber(priGrp.rateCount) or 0
                if priRateDuration > 0 and timestamp - priRateWindowStart < priRateDuration and priRateCount >= priRateMax then
                  priRlBlocked = true
                  priRlDelay = (priRateWindowStart + priRateDuration) - timestamp
                end
              end
              if priTbBlocked or priRlBlocked then
                redis.call('ZADD', priWaitListKey, groupqScore(priJobKey, priJobId), priJobId)
                redis.call('HSET', priJobKey, 'state', 'group-waiting')
                redis.call('ZADD', prefix .. 'ratelimited', tonumber(timestamp) + math.max(priTbDelay, priRlDelay), priGroupKey)
                return {'NEXT_NONE', jobId}
              elseif priTbCapacity > 0 and priJobCostVal > priTbCapacity then
                -- Failed above; try the next priority job.
              else
                if priTbCapacity > 0 then
                  redis.call('HINCRBY', priGroupHashKey, 'tbTokens', -priJobCostVal)
                end
                if priRateMax > 0 then
                  local priRateDuration = tonumber(priGrp.rateDuration) or 0
                  if priRateDuration > 0 then
                    local priRateWindowStart = tonumber(priGrp.rateWindowStart) or 0
                    if timestamp - priRateWindowStart >= priRateDuration then
                      redis.call('HSET', priGroupHashKey, 'rateWindowStart', tostring(timestamp), 'rateCount', '1')
                    else
                      redis.call('HINCRBY', priGroupHashKey, 'rateCount', 1)
                    end
                  end
                end
                redis.call('HSET', priJobKey, 'state', 'active', 'processedOn', tostring(timestamp), 'lastActive', tostring(timestamp), 'listSourced', '1')
                if not priReturning then
                  redis.call('HINCRBY', priGroupHashKey, 'active', 1)
                end
                if priOrdSeq > 0 and not priReturning then
                  redis.call('HSET', priGroupHashKey, 'nextSeq', tostring(priOrdSeq + 1))
                  redis.call('ZREM', priWaitListKey, priJobId)
                  promoteSuccessorAfterActivation(priJobKey, priJobId, tonumber(timestamp), priGroupKey,
                    priWaitListKey, priOrdSeq + 1, priActive + 1, priMaxConc)
                elseif priReturning and (priRateMax > 0 or priTbCapacity > 0) then
                  wakeAfterReturningStart(priJobKey, priJobId, tonumber(timestamp), priGroupKey,
                    priWaitListKey, priNextSeq, priActive, priMaxConc)
                end
                local priJobFields = redis.call('HGETALL', priJobKey)
                incrListActive(prefix .. 'list-active', {priJobId})
                return {'NEXT_HASH', jobId, priJobId, '', unpack(priJobFields)}
              end
            end
          else
            -- Non-group job: activate directly
            redis.call('HSET', priJobKey, 'state', 'active', 'processedOn', tostring(timestamp), 'lastActive', tostring(timestamp), 'listSourced', '1')
            local priJobFields = redis.call('HGETALL', priJobKey)
            incrListActive(prefix .. 'list-active', {priJobId})
            return {'NEXT_HASH', jobId, priJobId, '', unpack(priJobFields)}
          end
        else
          expireJob(priJobKey, priJobId, prefix, timestamp, priMeta[1], nil, nil, nil)
        end
      end
    end
  end

  -- Phase 1.5: Try LIFO list (before stream), retry up to 3 times
  local lifoKey = prefix .. 'lifo'
  local lifoEmpty = false
  for _lifoAttempt = 1, 3 do
    local lifoJobId = redis.call('RPOP', lifoKey)
    if not lifoJobId then
      lifoEmpty = true
      break  -- LIFO list is empty
    end

    local lifoJobKey = prefix .. 'job:' .. lifoJobId
    -- Single HMGET replaces EXISTS + HGET 'revoked' + checkExpired HGET 'expireAt' (3 → 1)
    local lifoMeta = redis.call('HMGET', lifoJobKey, 'state', 'revoked', 'expireAt')
    if lifoMeta[1] and isActivatableState(lifoMeta[1]) then
      if lifoMeta[2] ~= '1' then
        local lifoExpireAt = tonumber(lifoMeta[3])
        if not lifoExpireAt or lifoExpireAt <= 0 or timestamp <= lifoExpireAt then
          redis.call('HSET', lifoJobKey, 'state', 'active', 'processedOn', tostring(timestamp), 'lastActive', tostring(timestamp), 'listSourced', '1')
          local lifoJobFields = redis.call('HGETALL', lifoJobKey)
          incrListActive(prefix .. 'list-active', {lifoJobId})
          return {'NEXT_HASH', jobId, lifoJobId, '', unpack(lifoJobFields)}
        else
          expireJob(lifoJobKey, lifoJobId, prefix, timestamp, lifoMeta[1], nil, nil, nil)
        end
      end
    end
  end

  -- Phase 2: Fetch next job (non-blocking XREADGROUP), skip expired (up to 3 attempts)
  local nextJobId, nextEntryId, nextJobKey
  local nextGroupKey = nil
  local nextOrderingSeq = nil
  local nextRetainedSlot = nil
  for _fetchAttempt = 1, 3 do
    local nextEntries = redis.call('XREADGROUP', 'GROUP', group, consumer, 'COUNT', 1, 'STREAMS', streamKey, '>')
    if not nextEntries or #nextEntries == 0 then
      chainListsEmpty = listsEmpty and lifoEmpty
      return {'NEXT_NONE', jobId}
    end
    local streamData = nextEntries[1]
    local entries = streamData[2]
    if not entries or #entries == 0 then
      chainListsEmpty = listsEmpty and lifoEmpty
      return {'NEXT_NONE', jobId}
    end
    local nextEntry = entries[1]
    nextEntryId = nextEntry[1]
    local nextFields = nextEntry[2]
    nextJobId = nil
    for i = 1, #nextFields, 2 do
      if nextFields[i] == 'jobId' then
        nextJobId = nextFields[i + 1]
        break
      end
    end
    if not nextJobId then
      return {'NEXT_NONE', jobId}
    end
    nextJobKey = prefix .. 'job:' .. nextJobId
    -- Single HMGET replaces EXISTS + HGET 'revoked' + checkExpired HGET 'expireAt' + HGET 'groupKey' (4 → 1)
    local nextMeta = redis.call('HMGET', nextJobKey, 'state', 'revoked', 'expireAt', 'groupKey', 'orderingSeq', 'retainedSlot')
    if not nextMeta[1] then
      -- state is nil: job hash does not exist
      return {'NEXT_NONE', jobId}
    end
    if nextMeta[2] == '1' then
      return {'NEXT_REVOKED', jobId, nextJobId, nextEntryId}
    end
    -- Inline expiry check (avoids checkExpired's redundant HGET)
    local nextExpireAt = tonumber(nextMeta[3])
    if not isActivatableState(nextMeta[1]) then
      -- Stale entry for a job that is already running or finished elsewhere.
      redis.call('XACK', streamKey, group, nextEntryId)
      redis.call('XDEL', streamKey, nextEntryId)
      nextJobId = nil
    elseif nextExpireAt and nextExpireAt > 0 and timestamp > nextExpireAt then
      local curState = nextMeta[1]
      expireJob(nextJobKey, nextJobId, prefix, timestamp, curState, nil, nil, nil)
      redis.call('XACK', streamKey, group, nextEntryId)
      redis.call('XDEL', streamKey, nextEntryId)
      nextJobId = nil
    else
      nextGroupKey = nextMeta[4]
      nextOrderingSeq = nextMeta[5]
      nextRetainedSlot = nextMeta[6]
      break
    end
  end
  if not nextJobId then
    return {'NEXT_NONE', jobId}
  end

  -- Phase 3: Activate next job (same as moveToActive)
  if nextGroupKey and nextGroupKey ~= '' then
    local nextGroupHashKey = prefix .. 'group:' .. nextGroupKey
    -- Load all group fields in one call
    local nGrpFields = redis.call('HGETALL', nextGroupHashKey)
    local nGrp = {}
    for nf = 1, #nGrpFields, 2 do nGrp[nGrpFields[nf]] = nGrpFields[nf + 1] end
    local nextMaxConc = tonumber(nGrp.maxConcurrency) or 0
    local nextActive = tonumber(nGrp.active) or 0
    local nextWaitListKey = prefix .. 'groupq:' .. nextGroupKey
    -- Ordering gate
    local nextJobOrderingSeq = tonumber(nextOrderingSeq) or 0
    local nextReturning = false
    local nextExpectedSeq = tonumber(nGrp.nextSeq) or 0
    if nextJobOrderingSeq > 0 then
      if nextExpectedSeq > 0 then
        local relAdv = advancePastSkips(nextGroupHashKey, nextExpectedSeq)
        if relAdv > nextExpectedSeq then
          redis.call('HSET', nextGroupHashKey, 'nextSeq', tostring(relAdv))
          nextExpectedSeq = relAdv
        end
      end
      nextReturning = isReturningJob(nextJobOrderingSeq, nextExpectedSeq, nextRetainedSlot)
      if nextExpectedSeq > 0 and nextJobOrderingSeq > nextExpectedSeq and not nextReturning then
        redis.call('XACK', streamKey, group, nextEntryId)
        redis.call('XDEL', streamKey, nextEntryId)
        redis.call('ZADD', nextWaitListKey, nextJobOrderingSeq, nextJobId)
        redis.call('HSET', nextJobKey, 'state', 'group-waiting')
        wakeAfterOrderedPark(nextJobKey, nextJobId, tonumber(timestamp), nextGroupKey,
          nextGroupHashKey, nextWaitListKey, nextExpectedSeq)
        return {'NEXT_NONE', jobId}
      end
    end
    -- Concurrency gate (skip for returning step-jobs)
    if nextMaxConc > 0 and nextActive >= nextMaxConc and not nextReturning then
      redis.call('XACK', streamKey, group, nextEntryId)
      redis.call('XDEL', streamKey, nextEntryId)
      redis.call('ZADD', nextWaitListKey, groupqScore(nextJobKey, nextJobId), nextJobId)
      redis.call('HSET', nextJobKey, 'state', 'group-waiting')
      return {'NEXT_NONE', jobId}
    end
    -- Token bucket gate (read-only)
    local nextTbCapacity = tonumber(nGrp.tbCapacity) or 0
    local nextTbBlocked = false
    local nextTbDelay = 0
    local nextTbTokens = 0
    local nextJobCostVal = 0
    if nextTbCapacity > 0 then
      nextTbTokens = tbRefill(nextGroupHashKey, nGrp, tonumber(timestamp))
      nextJobCostVal = tonumber(redis.call('HGET', nextJobKey, 'cost')) or 1000
      -- DLQ guard: cost > capacity
      if nextJobCostVal > nextTbCapacity then
        local nextProcessedOn = tonumber(redis.call('HGET', nextJobKey, 'processedOn')) or tonumber(timestamp)
        redis.call('XACK', streamKey, group, nextEntryId)
        redis.call('XDEL', streamKey, nextEntryId)
        redis.call('ZADD', prefix .. 'failed', tonumber(timestamp), nextJobId)
        markOrderingDone(nextJobKey, nextJobId, nextGroupKey, nextJobOrderingSeq)
        redis.call('HSET', nextJobKey,
          'state', 'failed',
          'failedReason', 'cost exceeds token bucket capacity',
          'finishedOn', tostring(timestamp))
        advanceRepeatAfterComplete(nextJobKey, prefix, tonumber(timestamp))
        noteActivationFailure(nextJobId, 'cost exceeds token bucket capacity')
        if skipEvents ~= '1' then emitEvent(prefix .. 'events', 'failed', nextJobId, {'failedReason', 'cost exceeds token bucket capacity'}) end
        if skipMetrics ~= '1' then recordMetrics(failedMetricsKey, tonumber(timestamp), tonumber(timestamp) - nextProcessedOn) end
        closeOrderingHoleAndPromote(nextJobKey, nextJobId, tonumber(timestamp))
        return {'NEXT_NONE', jobId}
      end
      if nextTbTokens < nextJobCostVal then
        nextTbBlocked = true
        local nextTbRefillRateVal = math.max(tonumber(nGrp.tbRefillRate) or 0, 1)
        nextTbDelay = math.ceil((nextJobCostVal - nextTbTokens) * 1000 / nextTbRefillRateVal)
      end
    end
    -- Sliding window gate (read-only)
    local nextRateMax = tonumber(nGrp.rateMax) or 0
    local nextRlBlocked = false
    local nextRlDelay = 0
    if nextRateMax > 0 then
      local nextRateDuration = tonumber(nGrp.rateDuration) or 0
      local nextRateWindowStart = tonumber(nGrp.rateWindowStart) or 0
      local nextRateCount = tonumber(nGrp.rateCount) or 0
      if nextRateDuration > 0 and timestamp - nextRateWindowStart < nextRateDuration and nextRateCount >= nextRateMax then
        nextRlBlocked = true
        nextRlDelay = (nextRateWindowStart + nextRateDuration) - timestamp
      end
    end
    -- If ANY gate blocked: park + register
    if nextTbBlocked or nextRlBlocked then
      redis.call('XACK', streamKey, group, nextEntryId)
      redis.call('XDEL', streamKey, nextEntryId)
      local nextWaitListKey = prefix .. 'groupq:' .. nextGroupKey
      redis.call('ZADD', nextWaitListKey, groupqScore(nextJobKey, nextJobId), nextJobId)
      redis.call('HSET', nextJobKey, 'state', 'group-waiting')
      local nextMaxDelay = math.max(nextTbDelay, nextRlDelay)
      local rateLimitedKey = prefix .. 'ratelimited'
      redis.call('ZADD', rateLimitedKey, tonumber(timestamp) + nextMaxDelay, nextGroupKey)
      return {'NEXT_NONE', jobId}
    end
    -- All gates passed: mutate state
    if nextTbCapacity > 0 then
      redis.call('HINCRBY', nextGroupHashKey, 'tbTokens', -nextJobCostVal)
    end
    if nextRateMax > 0 then
      local nextRateDuration = tonumber(nGrp.rateDuration) or 0
      if nextRateDuration > 0 then
        local nextRateWindowStart = tonumber(nGrp.rateWindowStart) or 0
        if timestamp - nextRateWindowStart >= nextRateDuration then
          redis.call('HSET', nextGroupHashKey, 'rateWindowStart', tostring(timestamp), 'rateCount', '1')
        else
          redis.call('HINCRBY', nextGroupHashKey, 'rateCount', 1)
        end
      end
    end
    if not nextReturning then
      redis.call('HINCRBY', nextGroupHashKey, 'active', 1)
    end
    if nextJobOrderingSeq > 0 and not nextReturning then
      redis.call('HSET', nextGroupHashKey, 'nextSeq', tostring(nextJobOrderingSeq + 1))
      redis.call('ZREM', nextWaitListKey, nextJobId)
      promoteSuccessorAfterActivation(nextJobKey, nextJobId, tonumber(timestamp), nextGroupKey,
        nextWaitListKey, nextJobOrderingSeq + 1, nextActive + 1, nextMaxConc)
    elseif nextReturning and (nextRateMax > 0 or nextTbCapacity > 0) then
      wakeAfterReturningStart(nextJobKey, nextJobId, tonumber(timestamp), nextGroupKey,
        nextWaitListKey, nextExpectedSeq, nextActive, nextMaxConc)
    end
  end
  redis.call('HSET', nextJobKey, 'state', 'active', 'processedOn', tostring(timestamp), 'lastActive', tostring(timestamp), 'listSourced', '0')
  local nextHash = redis.call('HGETALL', nextJobKey)
  local out = {'NEXT_HASH', jobId, nextJobId, nextEntryId}
  for i = 1, #nextHash do
    out[#out + 1] = nextHash[i]
  end
  return out
end

redis.register_function('glidemq_completeAndFetchNext', function(keys, args)
  local streamKey = keys[1]
  local completedKey = keys[2]
  local eventsKey = keys[3]
  local jobKey = keys[4]
  local metricsKey = keys[5]
  local jobId = args[1]
  local entryId = args[2]
  local returnvalue = args[3]
  local timestamp = tonumber(args[4])
  local group = args[5]
  local consumer = args[6]
  local removeMode = args[7] or '0'
  local removeCount = tonumber(args[8]) or 0
  local removeAge = tonumber(args[9]) or 0
  local depsMember = args[10] or ''
  local parentId = args[11] or ''
  local currentOrderingKey = args[12] or ''
  local currentOrderingSeq = args[13] or ''
  local currentGroupKey = args[14] or ''
  local broadcastMode = args[15] or '0'
  local hintProcessedOn = args[16] or ''
  local hasParents = args[17] or '0'
  local skipEvents = args[18] or '0'
  local skipMetrics = args[19] or '0'

  -- Phase 1: Complete current job (same as glidemq_complete)
  local cur = redis.call('HMGET', jobKey, 'revoked', 'state', 'processedOn', 'parentQueue', 'parentId', 'replacedIds')
  if cur[1] == '1' then
    return {'CURRENT_REVOKED', jobId}
  end
  activationFailures = {}
  chainListsEmpty = false
  local processedOn
  if hintProcessedOn ~= '' then
    processedOn = tonumber(hintProcessedOn) or timestamp
  else
    processedOn = tonumber(cur[3]) or timestamp
  end
  if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local parentNotifications = {}
  -- A job removed while active was already released by removeJob. Skip the
  -- completion so the hash and group/list accounting are not touched again.
  if not cur[2] and entryId == '' then redis.call('SREM', prefix .. 'list-active-ids', jobId) end
  if cur[2] then
    -- removeOnComplete:true deletes the hash below; nothing in this script
    -- reads the completed state, returnvalue or finishedOn.
    local removeNow = removeMode == 'true' and broadcastMode ~= '1'
    if not removeNow then
      redis.call('ZADD', completedKey, timestamp, jobId)
      redis.call('HSET', jobKey,
        'state', 'completed',
        'returnvalue', returnvalue,
        'finishedOn', tostring(timestamp)
      )
    end
    if currentOrderingKey ~= '__' then
      markOrderingDone(jobKey, jobId, currentOrderingKey, currentOrderingSeq)
    elseif currentGroupKey ~= '__' then
      -- Job hashes store the ordering key as groupKey, so the worker hint
      -- for orderingKey is absent for ordered jobs. Fall back like complete.
      markOrderingDone(jobKey, jobId, currentGroupKey, currentOrderingSeq)
    end
    if currentGroupKey ~= '__' then
      releaseGroupSlotAndPromote(jobKey, jobId, timestamp, currentGroupKey)
    end
    if skipEvents ~= '1' then emitEvent(eventsKey, 'completed', jobId, {'returnvalue', returnvalue}) end
    if skipMetrics ~= '1' then recordMetrics(metricsKey, timestamp, timestamp - processedOn) end
    local storedParentQueue = cur[4]
    local storedParentId = cur[5]
    local parentNotificationSet = {}
    enqueueTreeParentNotifies(prefix, jobId, storedParentQueue, storedParentId,
      cur[6], parentNotifications, parentNotificationSet)
    if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end

    -- Retention cleanup (skip in broadcast mode - job hash must persist for all subscriptions)
    if broadcastMode ~= '1' then
      if removeNow then
        redis.call('UNLINK', jobKey)
      elseif removeMode == 'count' and removeCount > 0 then
        local total = redis.call('ZCARD', completedKey)
        if total > removeCount then
          local excess = redis.call('ZRANGE', completedKey, 0, math.min(total - removeCount, 1000) - 1)
          if #excess > 0 then removeExcessJobs(completedKey, prefix, excess) end
        end
      elseif removeMode == 'age_count' then
        if removeAge > 0 then
          local cutoff = timestamp - (removeAge * 1000)
          local old = redis.call('ZRANGEBYSCORE', completedKey, '0', string.format('%.0f', cutoff), 'LIMIT', 0, 1000)
          if #old > 0 then removeExcessJobs(completedKey, prefix, old) end
        end
        if removeCount > 0 then
          local total = redis.call('ZCARD', completedKey)
          if total > removeCount then
            local excess = redis.call('ZRANGE', completedKey, 0, math.min(total - removeCount, 1000) - 1)
            if #excess > 0 then removeExcessJobs(completedKey, prefix, excess) end
          end
        end
      end
    end

    -- Parent deps
    if depsMember ~= '' and parentId ~= '' and #keys >= 9 then
      local parentDepsKey = keys[6]
      local parentJobKey = keys[7]
      local parentStreamKey = keys[8]
      local parentEventsKey = keys[9]
      completeParentDependency(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, depsMember, parentId)
    elseif storedParentQueue == extractQueueTag(string.sub(prefix, 1, #prefix - 1)) and storedParentId and storedParentId ~= '' then
      completeParentDependency(
        prefix .. 'deps:' .. storedParentId,
        prefix .. 'job:' .. storedParentId,
        prefix .. 'stream',
        prefix .. 'events',
        string.sub(prefix, 1, #prefix - 1) .. ':' .. jobId,
        storedParentId
      )
    end
    -- DAG multi-parent: always check parents SET. The previous hasParents
    -- arg was sourced from the worker's snapshot of the job hash, which is
    -- stale if registerParent populates the SET after the worker fetched the
    -- job but before completion (race seen on the addDAG path). SMEMBERS on
    -- a non-existent / empty SET costs ~nothing on the server, so always run.
    do
      local parentsKey = prefix .. 'parents:' .. jobId
      local dagParents = redis.call('SMEMBERS', parentsKey)
      if dagParents and #dagParents > 0 then
        local childQueuePrefix = string.sub(prefix, 1, #prefix - 1)
        local dagDepsMember = childQueuePrefix .. ':' .. jobId
        for pi = 1, #dagParents do
          local pEntry = dagParents[pi]
          local pSep = pEntry:find(':([^:]+)$')
          if pSep then
            local pQueue = string.sub(pEntry, 1, pSep - 1)
            local pId = string.sub(pEntry, pSep + 1)
            if pQueue == childQueuePrefix then
              local pPrefix = prefix
              local pJobKey = pPrefix .. 'job:' .. pId
              local pDepsKey = pPrefix .. 'deps:' .. pId
              local pStreamKey = pPrefix .. 'stream'
              local pEventsKey = pPrefix .. 'events'
              completeParentDependency(pDepsKey, pJobKey, pStreamKey, pEventsKey, dagDepsMember, pId)
            else
              local pTag = extractQueueTag(pQueue)
              addParentNotification(
                parentNotifications,
                parentNotificationSet,
                enqueueCrossQueueParentNotify(prefix, jobId, pTag, pId)
              )
            end
          end
        end
      end
    end
  end

  -- In broadcast mode: do not fetch next (avoids XDEL of next entry which would break other consumer groups)
  if broadcastMode == '1' then
    return finishChainReply({'NEXT_NONE', jobId}, parentNotifications)
  end

  -- Queue.pause(): finish the current job but do not claim the next one.
  if isQueuePaused(prefix) then
    return finishChainReply({'NEXT_NONE', jobId}, parentNotifications)
  end

  return finishChainReply(
    fetchNextForChain(prefix, streamKey, eventsKey, prefix .. 'metrics:failed', group, consumer, timestamp, skipEvents, skipMetrics, jobId),
    parentNotifications)
end)

local function failJobCore(keys, args, requeueOnly)
  local streamKey = keys[1]
  local failedKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobKey = keys[5]
  local metricsKey = keys[6]
  local jobId = args[1]
  assert(string.sub(jobKey, -(4 + #jobId)) == 'job:' .. jobId, 'unexpected key format: ' .. jobKey)
  local entryId = args[2]
  local failedReason = args[3]
  local timestamp = tonumber(args[4])
  local maxAttempts = tonumber(args[5]) or 0
  local backoffDelay = tonumber(args[6]) or 0
  local group = args[7]
  local removeMode = args[8] or '0'
  local removeCount = tonumber(args[9]) or 0
  local removeAge = tonumber(args[10]) or 0
  local broadcastMode = args[11] or '0'
  local skipEvents = args[12] or '0'
  local skipMetrics = args[13] or '0'
  local processedOn = tonumber(redis.call('HGET', jobKey, 'processedOn')) or timestamp
  if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  -- Removed while active: do not recreate the hash or schedule a retry.
  if redis.call('EXISTS', jobKey) == 0 then
    if entryId == '' then
      redis.call('SREM', string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active-ids', jobId)
    end
    return 'removed'
  end
  local attemptsMade
  if broadcastMode == '1' then
    local subKey = jobKey .. ':sub:' .. group
    if requeueOnly then
      attemptsMade = tonumber(redis.call('HGET', subKey, 'a')) or 0
    else
      attemptsMade = redis.call('HINCRBY', subKey, 'a', 1)
    end
    -- Keep the counter for 24h past the scheduled retry, so a backoff longer
    -- than 24h does not reset the attempts.
    redis.call('EXPIRE', subKey, 86400 + math.ceil(math.max(backoffDelay, 0) / 1000))
  elseif requeueOnly then
    attemptsMade = tonumber(redis.call('HGET', jobKey, 'attemptsMade')) or 0
  else
    attemptsMade = redis.call('HINCRBY', jobKey, 'attemptsMade', 1)
  end
  if requeueOnly or (maxAttempts > 0 and attemptsMade < maxAttempts) then
    -- Advance fallback chain if the job has fallbacks configured
    local optsRaw = (not requeueOnly) and redis.call('HGET', jobKey, 'opts') or nil
    if optsRaw and string.find(optsRaw, '"fallbacks"') then
      local fbIdx = tonumber(redis.call('HGET', jobKey, 'fallbackIndex') or '0') or 0
      redis.call('HSET', jobKey, 'fallbackIndex', tostring(fbIdx + 1))
    end
    local retryAt = timestamp + backoffDelay
    local priority = tonumber(redis.call('HGET', jobKey, 'priority')) or 0
    local score = priority * PRIORITY_SHIFT + retryAt
    local member = jobId
    if broadcastMode == '1' then
      member = jobId .. '||' .. group
    end
    redis.call('ZADD', scheduledKey, score, member)
    if requeueOnly then
      redis.call('HSET', jobKey, 'state', 'delayed', 'processedOn', tostring(timestamp))
    else
      redis.call('HSET', jobKey,
        'state', 'delayed',
        'failedReason', failedReason,
        'processedOn', tostring(timestamp)
      )
    end
    -- Only release group slot if not an ordering-key job (ordering jobs hold the slot through retries)
    local failOrdSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
    if failOrdSeq > 0 then
      redis.call('HSET', jobKey, 'retainedSlot', '1')
    else
      releaseGroupSlotAndPromote(jobKey, jobId, timestamp)
    end
    if skipEvents ~= '1' then
      emitEvent(eventsKey, 'retrying', jobId, {
        'failedReason', failedReason,
        'attemptsMade', tostring(attemptsMade),
        'delay', tostring(backoffDelay)
      })
    end
    if entryId == '' then decrListActive(string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active', jobId) end
    return 'retrying'
  else
    -- removeOnFail:true deletes the hash below; nothing in this script reads
    -- the failed state, reason or timestamps, so skip those writes.
    local removeNow = removeMode == 'true' and broadcastMode ~= '1'
    if not removeNow then
      redis.call('ZADD', failedKey, timestamp, jobId)
      redis.call('HSET', jobKey,
        'state', 'failed',
        'failedReason', failedReason,
        'finishedOn', tostring(timestamp),
        'processedOn', tostring(timestamp)
      )
    end
    markOrderingDone(jobKey, jobId)
    releaseGroupSlotAndPromote(jobKey, jobId, timestamp)
    if skipEvents ~= '1' then emitEvent(eventsKey, 'failed', jobId, {'failedReason', failedReason}) end
    if skipMetrics ~= '1' then recordMetrics(metricsKey, timestamp, timestamp - processedOn) end
    local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
    -- In broadcast mode, skip job hash deletion: the job must persist for all subscriptions
    if broadcastMode ~= '1' then
      applyFailRetention(failedKey, prefix, jobKey, removeMode, removeCount, removeAge, timestamp)
    end
    if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end
    return 'failed'
  end
end

redis.register_function('glidemq_fail', function(keys, args)
  -- args[14] '1': requeue after backoffDelay without counting the attempt (a
  -- RateLimitError). No attempt increment, no failedReason, no fallback
  -- advance; the job always comes back.
  return failJobCore(keys, args, args[14] == '1')
end)

-- glidemq_fail followed by the fetch phases of completeAndFetchNext, so a
-- failed job does not break the worker's chain (1 RTT per failure).
-- KEYS: as glidemq_fail. ARGS: glidemq_fail args 1..13, then the consumer name.
-- Returns {failResult, 'NEXT_NONE' | 'NEXT_REVOKED' | 'NEXT_HASH', ...} (see fetchNextForChain).
redis.register_function('glidemq_failAndFetchNext', function(keys, args)
  activationFailures = {}
  chainListsEmpty = false
  local failResult = failJobCore(keys, args, false)
  local jobId = args[1]
  local prefix = string.sub(keys[5], 1, #keys[5] - #('job:' .. jobId))
  local consumer = args[14] or ''
  local out
  if (args[11] or '0') == '1' or consumer == '' or isQueuePaused(prefix) then
    out = {'NEXT_NONE', jobId}
  else
    out = fetchNextForChain(prefix, keys[1], keys[4], keys[6], args[7], consumer, tonumber(args[4]),
      args[12] or '0', args[13] or '0', jobId)
  end
  out = finishChainReply(out, nil)
  table.insert(out, 1, failResult)
  return out
end)

redis.register_function('glidemq_reclaimStalled', function(keys, args)
  local streamKey = keys[1]
  local eventsKey = keys[2]
  local prefix = string.sub(streamKey, 1, #streamKey - 6)
  -- Queue.pause() parks broadcast claims in the subscription PEL. Do not
  -- XAUTOCLAIM them while paused; doing so would make stale claims look like
  -- stalled work and can fail them before resume. This guard is intentionally
  -- before the bounded XAUTOCLAIM scan so paused recovery has no side effects.
  if isQueuePaused(prefix) then return args[9] == '1' and {0} or 0 end
  local group = args[1]
  local consumer = args[2]
  local minIdleMs = tonumber(args[3])
  local maxStalledCount = tonumber(args[4]) or 1
  local timestamp = tonumber(args[5])
  local failedKey = args[6]
  local broadcastMode = args[7] or '0'
  -- Worker-level lockDuration. Used as the per-entry stall threshold when the
  -- job has no opts.lockDuration of its own. Falls back to minIdleMs (the
  -- stalledInterval cadence) when neither is set, matching old behavior. (#213)
  local workerLockDuration = tonumber(args[8]) or 0
  -- Optional: '1' replies {count, stalledId...} so the worker can emit
  -- 'stalled' for the jobs this call returned to waiting. Older callers omit
  -- it and keep the integer reply.
  local returnIds = args[9] == '1'
  -- Optional, broadcast mode: '1' means the calling worker re-dispatches the
  -- entries this call reclaimed into its own PEL. The reply becomes
  -- {count, {stalledId...}, {jobId, entryId, ...}}. Older callers omit it and
  -- keep the entry parked in the reclaiming consumer's PEL.
  local redispatch = broadcastMode == '1' and args[10] == '1'
  -- Optional (library 132): consumers of this group with no pending entries
  -- that have been idle longer than this many ms are deleted (at most
  -- MAX_CONSUMER_DELETES per call), so dead workers do not accumulate.
  local idleConsumerMs = tonumber(args[11]) or 0
  local stalledIds = {}
  local redispatched = {}
  local function reply(count)
    if idleConsumerMs > 0 then deleteIdleConsumers(streamKey, group, consumer, idleConsumerMs) end
    if redispatch then return {count, stalledIds, redispatched} end
    if not returnIds then return count end
    local out = {count}
    for i = 1, #stalledIds do out[#out + 1] = stalledIds[i] end
    return out
  end
  local prefix = string.sub(streamKey, 1, #streamKey - 6)
  local metaKey = prefix .. 'meta'
  local cursorField = 'stalledCursor:' .. group
  local startCursor = redis.call('HGET', metaKey, cursorField) or '0-0'
  -- Bound each reclaim call and continue from the previous XAUTOCLAIM cursor.
  -- The meta hash is shared by schedulers for this consumer group, so concurrent
  -- schedulers advance one queue-wide scan instead of repeatedly rescanning 0-0.
  local result = redis.call('XAUTOCLAIM', streamKey, group, consumer, minIdleMs, startCursor, 'COUNT', '100')
  local nextCursor = result[1] or '0-0'
  redis.call('HSET', metaKey, cursorField, nextCursor)
  local entries = result[2]
  if not entries or #entries == 0 then
    return reply(0)
  end
  local count = 0
  for i = 1, #entries do
    local entry = entries[i]
    local entryId = entry[1]
    local fields = entry[2]
    local jobId = nil
    if type(fields) == 'table' then
      for j = 1, #fields, 2 do
        if fields[j] == 'jobId' then
          jobId = fields[j + 1]
          break
        end
      end
    end
    if jobId then
      local jobKey = prefix .. 'job:' .. jobId
      if redis.call('EXISTS', jobKey) == 0 then
        -- Orphan PEL entry of a removed job: drop it without recreating the hash.
        redis.call('XACK', streamKey, group, entryId)
        if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
      elseif checkExpired(jobKey, jobId, prefix, timestamp) then
        if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
        if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
        count = count + 1
      else
      local vals = redis.call('HMGET', jobKey, 'lastActive', 'opts')
      local lastActive = tonumber(vals[1])
      local subKey = nil
      if broadcastMode == '1' then
        subKey = jobKey .. ':sub:' .. group
        -- Per-subscription heartbeat (library 132); older activations only
        -- wrote the shared lastActive.
        local subLastActive = tonumber(redis.call('HGET', subKey, 'la'))
        if subLastActive then lastActive = subLastActive end
      end
      local jobLockDuration = extractLockDurationFromOpts(vals[2])
      local effectiveIdle
      if jobLockDuration > 0 then
        effectiveIdle = jobLockDuration
      elseif workerLockDuration > 0 then
        effectiveIdle = workerLockDuration
      else
        effectiveIdle = minIdleMs
      end
      if lastActive and (timestamp - lastActive) < effectiveIdle then
        count = count + 1
      else
      local failed, handedBack = applyStalledLogic(jobKey, jobId, prefix, eventsKey, failedKey, maxStalledCount, timestamp, subKey)
      if not failed and not handedBack then stalledIds[#stalledIds + 1] = jobId end
      if failed then
        if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
        if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
      elseif broadcastMode == '1' then
        -- Broadcast mode keeps the original entry visible to all subscribers,
        -- so it cannot be redispatched via XADD. XAUTOCLAIM moved the claim
        -- into this consumer's PEL: a redispatching caller runs it again by
        -- entry ID. Otherwise it stays there for the next reclaim cycle.
        redis.call('HSET', jobKey, 'state', 'active')
        if redispatch then
          redis.call('HSET', subKey, 'la', tostring(timestamp))
          redispatched[#redispatched + 1] = jobId
          redispatched[#redispatched + 1] = entryId
        end
      else
        -- Under maxStalledCount threshold: redispatch the job to the stream
        -- so a healthy worker picks it up. The original PEL entry now belongs
        -- to the scheduler's consumer (XAUTOCLAIM moved it there) and would
        -- otherwise sit unprocessed forever; ACK+DEL it and re-queue a fresh
        -- stream entry. processedOn is cleared so metrics record the new run.
        if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
        if entryId ~= '' then redis.call('XDEL', streamKey, entryId) end
        local jobName = redis.call('HGET', jobKey, 'name') or ''
        retainOrderedSlot(jobKey)
        redis.call('HSET', jobKey, 'state', 'waiting')
        redis.call('HDEL', jobKey, 'processedOn', 'lastActive', 'claimSeen')
        xaddJob(streamKey, jobId, jobName)
      end
      count = count + 1
      end
      end
    end
  end
  return reply(count)
end)

-- Remove this consumer from its group when it holds no pending entry. Checked
-- and deleted in one step: XGROUP DELCONSUMER would drop pending entries.
-- KEYS: [streamKey]  ARGS: [group, consumer]  Reply: 1 deleted, 0 kept.
redis.register_function('glidemq_removeIdleConsumer', function(keys, args)
  local streamKey = keys[1]
  local group = args[1]
  local consumer = args[2]
  local ok, pending = pcall(redis.call, 'XPENDING', streamKey, group, '-', '+', 1, consumer)
  if not ok then return 0 end
  if pending and #pending > 0 then return 0 end
  local okDel, deleted = pcall(redis.call, 'XGROUP', 'DELCONSUMER', streamKey, group, consumer)
  if not okDel then return 0 end
  return 1
end)

local function isActiveListClaim(jobKey)
  local vals = redis.call('HMGET', jobKey, 'state', 'listSourced', 'lifo', 'priority')
  return vals[1] == 'active' and isListSourced(vals[2], vals[3], vals[4])
end

-- A job in list-active-ids that is still waiting was popped but not activated yet: a
-- parked, finished or handed-back claim leaves the set.
local function isUnstartedListClaim(jobKey)
  return redis.call('HGET', jobKey, 'state') == 'waiting'
end

-- Bounded SCAN for active list-sourced jobs. All prefix:job:* keys share the
-- queue hash tag, so SCAN sees the whole set on the local node. Returns the
-- job IDs and whether the scan completed.
-- Returns the active list claims found in up to maxIter SCAN pages from
-- startCursor (default '0'), whether the scan wrapped to '0' (complete), and
-- the cursor to continue from.
local function scanActiveListIds(prefix, maxIter, count, startCursor)
  local pattern = prefix .. 'job:*'
  local cursor = startCursor or '0'
  local iter = 0
  local ids = {}
  repeat
    iter = iter + 1
    local sr = redis.call('SCAN', cursor, 'MATCH', pattern, 'COUNT', count)
    cursor = sr[1]
    local scanned = sr[2]
    for i = 1, #scanned do
      local jk = scanned[i]
      if isActiveListClaim(jk) then
        ids[#ids + 1] = string.sub(jk, #prefix + 5)
      end
    end
  until cursor == '0' or iter >= maxIter
  return ids, cursor == '0', cursor
end

-- Active list-sourced job IDs, read from list-active-ids when it covers every
-- claim counted in list-active, else from a bounded SCAN. A set is trusted
-- only after one complete SCAN seeded it (claims activated by an older
-- library are not in it) and while SCARD >= list-active (an older worker
-- that does not maintain it). Returns the IDs and whether they are complete.
local function activeListIds(prefix, maxIter, count)
  local listActiveKey = prefix .. 'list-active'
  local idsKey = listActiveIdsKey(listActiveKey)
  local metaKey = prefix .. 'meta'
  local counter = tonumber(redis.call('GET', listActiveKey)) or 0
  if redis.call('HGET', metaKey, 'listActiveIds') == '1' and redis.call('SCARD', idsKey) >= counter then
    local ids = {}
    local members = redis.call('SMEMBERS', idsKey)
    for i = 1, #members do
      if isActiveListClaim(prefix .. 'job:' .. members[i]) then ids[#ids + 1] = members[i] end
    end
    return ids, true
  end
  local ids, complete = scanActiveListIds(prefix, maxIter, count)
  if complete then
    for i = 1, #ids, 1000 do
      redis.call('SADD', idsKey, unpack(ids, i, math.min(i + 999, #ids)))
    end
    redis.call('HSET', metaKey, 'listActiveIds', '1')
  end
  return ids, complete
end

-- A worker can die after it popped a list job and before it activated it. Nothing records
-- the pop time, so the first sweep that sees the claim stamps claimSeen, and a sweep one
-- lock duration later returns the job to the end that is popped next. An activation in
-- between restarts the clock. The job did not run, so this counts no stall. A live worker
-- that still holds the claim loses at most its turn: moveToActive lets only one claim run
-- and corrects the counter when the late worker shows up.
local function requeueLostListClaims(prefix, listActiveKey, timestamp, minIdleMs, workerLockDuration)
  local ids = redis.call('SMEMBERS', listActiveIdsKey(listActiveKey))
  local count = 0
  for i = 1, #ids do
    local jobId = ids[i]
    local jk = prefix .. 'job:' .. jobId
    if isUnstartedListClaim(jk) then
      local vals = redis.call('HMGET', jk, 'claimSeen', 'lastActive', 'opts', 'lifo', 'priority')
      local seen = tonumber(vals[1])
      local lastActive = tonumber(vals[2])
      local idle = extractLockDurationFromOpts(vals[3])
      if idle <= 0 then idle = workerLockDuration > 0 and workerLockDuration or minIdleMs end
      if not seen or (lastActive and lastActive >= seen) then
        redis.call('HSET', jk, 'claimSeen', tostring(timestamp))
      elseif timestamp - seen >= idle then
        redis.call('HDEL', jk, 'claimSeen')
        if vals[4] == '1' or (tonumber(vals[5]) or 0) > 0 then
          local listKey = prefix .. (vals[4] == '1' and 'lifo' or 'priority')
          redis.call('LREM', listKey, 0, jobId)
          redis.call('RPUSH', listKey, jobId)
        else
          xaddJob(prefix .. 'stream', jobId, redis.call('HGET', jk, 'name'))
        end
        decrListActive(listActiveKey, jobId)
        count = count + 1
      end
    end
  end
  return count
end

-- Reclaim stalled list-sourced jobs (LIFO/priority) that are invisible to XAUTOCLAIM.
-- Finds active list jobs with stale lastActive (see activeListIds), then applies
-- stall logic. A bounded SCAN may not see jobs past its bound on a very large
-- keyspace; it only acts on jobs it saw, so a partial scan never corrupts state.
-- KEYS: [streamKey, eventsKey]
-- ARGS: [minIdleMs, maxStalledCount, timestamp, failedKey, workerLockDuration?, returnIds?]
-- returnIds '1' replies {count, stalledId...} instead of the integer count.
redis.register_function('glidemq_reclaimStalledListJobs', function(keys, args)
  local streamKey = keys[1]
  local eventsKey = keys[2]
  local minIdleMs = tonumber(args[1])
  local maxStalledCount = tonumber(args[2]) or 1
  local timestamp = tonumber(args[3])
  local returnIds = args[6] == '1'
  local stalledIds = {}
  local function reply(count)
    if not returnIds then return count end
    local out = {count}
    for i = 1, #stalledIds do out[#out + 1] = stalledIds[i] end
    return out
  end
  if not minIdleMs or not timestamp then return reply(0) end
  local failedKey = args[4]
  -- Worker-level lockDuration; per-entry threshold when opts.lockDuration unset. (#213)
  local workerLockDuration = tonumber(args[5]) or 0
  local prefix = string.sub(streamKey, 1, #streamKey - 6)
  -- Paused list claims retain their list-active reservation until resume.
  -- Skip the scan entirely so the reclaimer cannot redispatch or fail
  -- a claim that was deliberately parked by a pause-race activation.
  if isQueuePaused(prefix) then return reply(0) end
  local listActiveKey = prefix .. 'list-active'
  local count = requeueLostListClaims(prefix, listActiveKey, timestamp, minIdleMs, workerLockDuration)
  local currentActive = tonumber(redis.call('GET', listActiveKey)) or 0
  if currentActive <= 0 and redis.call('SCARD', listActiveIdsKey(listActiveKey)) == 0 then
    return reply(count)
  end
  local ids = activeListIds(prefix, 1000, 500)
  for i = 1, #ids do
    local jobId = ids[i]
    local jk = prefix .. 'job:' .. jobId
    local vals = redis.call('HMGET', jk, 'lastActive', 'lifo', 'priority', 'opts')
    local lastActive = tonumber(vals[1])
    local jobLockDuration = extractLockDurationFromOpts(vals[4])
    local effectiveIdle
    if jobLockDuration > 0 then
      effectiveIdle = jobLockDuration
    elseif workerLockDuration > 0 then
      effectiveIdle = workerLockDuration
    else
      effectiveIdle = minIdleMs
    end
    if lastActive and (timestamp - lastActive) >= effectiveIdle then
      -- Claim this stalled check by refreshing lastActive. This preserves
      -- XAUTOCLAIM-like de-duplication semantics across worker schedulers
      -- so the same stale list job is counted at most once per interval.
      redis.call('HSET', jk, 'lastActive', tostring(timestamp))
      local shouldDecr = false
      if checkExpired(jk, jobId, prefix, timestamp) then
        shouldDecr = true
      else
        if applyStalledLogic(jk, jobId, prefix, eventsKey, failedKey, maxStalledCount, timestamp) then
          shouldDecr = true
        else
          -- Under threshold: re-queue the job onto its source list so a
          -- healthy worker picks it up. LIFO -> RPUSH lifo, priority ->
          -- LPUSH priority (RPOP returns highest priority first). Decrement
          -- the list-active counter because the job is no longer active.
          stalledIds[#stalledIds + 1] = jobId
          local isLifo = vals[2] == '1'
          local pri = tonumber(vals[3]) or 0
          retainOrderedSlot(jk)
          redis.call('HSET', jk, 'state', 'waiting')
          redis.call('HDEL', jk, 'processedOn', 'lastActive', 'claimSeen')
          if isLifo then
            redis.call('RPUSH', prefix .. 'lifo', jobId)
          elseif pri > 0 then
            redis.call('LPUSH', prefix .. 'priority', jobId)
          else
            -- Stream-sourced fallback (shouldn't normally hit this branch
            -- because XAUTOCLAIM handles stream entries, but redispatch
            -- safely if someone misclassifies).
            redis.call('XADD', streamKey, '*', 'jobId', jobId, 'name',
              redis.call('HGET', jk, 'name') or '')
          end
          shouldDecr = true
        end
      end
      if shouldDecr then
        decrListActive(listActiveKey, jobId)
      end
      count = count + 1
    end
  end
  return reply(count)
end)

redis.register_function('glidemq_pause', function(keys, args)
  local metaKey = keys[1]
  local eventsKey = keys[2]
  redis.call('HSET', metaKey, 'paused', '1')
  emitEvent(eventsKey, 'paused', '0', nil)
  return 1
end)

redis.register_function('glidemq_resume', function(keys, args)
  local metaKey = keys[1]
  local eventsKey = keys[2]
  redis.call('HSET', metaKey, 'paused', '0')
  emitEvent(eventsKey, 'resumed', '0', nil)
  return 1
end)

redis.register_function('glidemq_dedup', function(keys, args)
  local dedupKey = keys[1]
  local idKey = keys[2]
  local streamKey = keys[3]
  local scheduledKey = keys[4]
  local eventsKey = keys[5]
  local dedupId = args[1]
  local ttlMs = tonumber(args[2]) or 0
  local mode = args[3]
  local jobName = args[4]
  local jobData = args[5]
  local jobOpts = args[6]
  local timestamp = tonumber(args[7])
  local delay = tonumber(args[8]) or 0
  local priority = tonumber(args[9]) or 0
  local parentId = args[10] or ''
  local maxAttempts = tonumber(args[11]) or 0
  local orderingKey = args[12] or ''
  local groupConcurrency = tonumber(args[13]) or 0
  local lifo = tonumber(args[21]) or 0
  local groupRateMax = tonumber(args[14]) or 0
  local groupRateDuration = tonumber(args[15]) or 0
  local tbCapacity = tonumber(args[16]) or 0
  local tbRefillRate = tonumber(args[17]) or 0
  local jobCost = tonumber(args[18]) or 0
  local ttl = tonumber(args[19]) or 0
  local customJobId = args[20] or ''
  local parentQueue = args[22] or ''
  local skipEvents = args[23] or '0'
  checkPriority(args[9])
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local effectiveCost = (jobCost > 0) and jobCost or 1000
  if orderingKey ~= '' and tbCapacity > 0 and effectiveCost > tbCapacity then
    return 'ERR:COST_EXCEEDS_CAPACITY'
  end
  local existing = redis.call('HGET', dedupKey, dedupId)
  local replacedJobId = nil
  local replacedEdges = nil
  if mode == 'simple' then
    if existing then
      local sep = string.find(existing, ':')
      if sep then
        local existingJobId = string.sub(existing, 1, sep - 1)
        local jobKey = prefix .. 'job:' .. existingJobId
        local state = redis.call('HGET', jobKey, 'state')
        if state and state ~= 'completed' and state ~= 'failed' then
          return 'skipped'
        end
      end
    end
  elseif mode == 'throttle' then
    if existing and ttlMs > 0 then
      local sep = string.find(existing, ':')
      if sep then
        local storedTs = tonumber(string.sub(existing, sep + 1))
        if storedTs and (timestamp - storedTs) < ttlMs then
          return 'skipped'
        end
      end
    end
  elseif mode == 'debounce' then
    if existing then
      local sep = string.find(existing, ':')
      if sep then
        local existingJobId = string.sub(existing, 1, sep - 1)
        local jobKey = prefix .. 'job:' .. existingJobId
        local state = redis.call('HGET', jobKey, 'state')
        if state == 'delayed' or state == 'prioritized' then
          local delGroupKey = redis.call('HGET', jobKey, 'groupKey')
          local delOrderingSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
          redis.call('ZREM', scheduledKey, existingJobId)
          markOrderingDone(jobKey, existingJobId)
          if delGroupKey and delGroupKey ~= '' and delOrderingSeq > 0 then
            closeOrderingHoleAndPromote(jobKey, existingJobId, timestamp)
          end
          -- Resolve the replaced job's parents after the replacement is
          -- registered, so a parent cannot be released in between.
          replacedJobId = existingJobId
          replacedEdges = readChildParents(prefix, jobKey, existingJobId)
          redis.call('UNLINK', jobKey, prefix .. 'parents:' .. existingJobId)
          if skipEvents ~= '1' then emitEvent(eventsKey, 'removed', existingJobId, nil) end
        elseif state and state ~= 'completed' and state ~= 'failed' then
          return 'skipped'
        end
      end
    end
  end
  local jobIdStr
  local jobKey
  if customJobId ~= '' then
    jobKey = prefix .. 'job:' .. customJobId
    if redis.call('EXISTS', jobKey) == 1 then
      -- No replacement is registered, so the replaced job's parents must not wait for it.
      if replacedJobId then resolveRemovedChildParents(prefix, replacedJobId, eventsKey, replacedEdges) end
      return 'duplicate'
    end
    jobIdStr = customJobId
    advanceIdCounter(idKey, customJobId)
  else
    local jobId = redis.call('INCR', idKey)
    jobIdStr = tostring(jobId)
    jobKey = prefix .. 'job:' .. jobIdStr
  end
  local useGroupConcurrency = (orderingKey ~= '')
  local orderingSeq = 0
  if orderingKey ~= '' then
    local orderingMetaKey = prefix .. 'ordering'
    orderingSeq = redis.call('HINCRBY', orderingMetaKey, orderingKey, 1)
  end
  if useGroupConcurrency then
    upsertGroupConfig(prefix, orderingKey, orderingSeq, groupConcurrency, groupRateMax, groupRateDuration,
      tbCapacity, tbRefillRate)
  end
  local hashFields = {
    'id', jobIdStr,
    'name', jobName,
    'data', jobData,
    'opts', jobOpts,
    'timestamp', tostring(timestamp),
    'attemptsMade', '0',
    'delay', tostring(delay),
    'priority', tostring(priority),
    'maxAttempts', tostring(maxAttempts)
  }
  if useGroupConcurrency then
    hashFields[#hashFields + 1] = 'groupKey'
    hashFields[#hashFields + 1] = orderingKey
    if orderingSeq > 0 then
      hashFields[#hashFields + 1] = 'orderingSeq'
      hashFields[#hashFields + 1] = tostring(orderingSeq)
    end
  end
  if jobCost > 0 then
    hashFields[#hashFields + 1] = 'cost'
    hashFields[#hashFields + 1] = tostring(jobCost)
  end
  if ttl > 0 then
    hashFields[#hashFields + 1] = 'expireAt'
    hashFields[#hashFields + 1] = tostring(timestamp + ttl)
  end
  if parentId ~= '' then
    hashFields[#hashFields + 1] = 'parentId'
    hashFields[#hashFields + 1] = parentId
    if parentQueue ~= '' then
      hashFields[#hashFields + 1] = 'parentQueue'
      hashFields[#hashFields + 1] = parentQueue
    end
  end
  -- The caller registers a cross-queue replacement in its parent's deps only
  -- after this FCALL. Resolving the replaced child now could release the
  -- parent in between, so the replacement inherits that dependency and
  -- resolves it when it finishes.
  if replacedJobId and parentId ~= '' and parentQueue ~= '' and
     parentQueue ~= extractQueueTag(string.sub(prefix, 1, #prefix - 1)) and
     replacedEdges.parentQueue == parentQueue and replacedEdges.parentId == parentId then
    local inherited = decodeReplacedIds(replacedEdges.replacedIds) or {}
    -- A same-id replacement already owns the replaced deps member.
    if replacedJobId ~= jobIdStr then inherited[#inherited + 1] = replacedJobId end
    if #inherited > 0 then
      hashFields[#hashFields + 1] = 'replacedIds'
      hashFields[#hashFields + 1] = cjson.encode(inherited)
    end
    replacedEdges.parentId = nil
    replacedEdges.replacedIds = nil
  end
  if lifo > 0 then
    hashFields[#hashFields + 1] = 'lifo'
    hashFields[#hashFields + 1] = '1'
  end
  if delay > 0 or priority > 0 then
    hashFields[#hashFields + 1] = 'state'
    hashFields[#hashFields + 1] = delay > 0 and 'delayed' or 'prioritized'
  else
    hashFields[#hashFields + 1] = 'state'
    hashFields[#hashFields + 1] = 'waiting'
  end
  redis.call('HSET', jobKey, unpack(hashFields))
  -- Register child in parent's deps set when parentDepsKey is provided (keys[6])
  if parentId ~= '' and parentQueue ~= '' and #keys >= 6 then
    local parentDepsKey = keys[6]
    local queuePrefix = string.sub(prefix, 1, #prefix - 1)
    local depsMember = queuePrefix .. ':' .. jobIdStr
    redis.call('SADD', parentDepsKey, depsMember)
  end
  if replacedJobId then
    -- A replacement under the same id and parent reuses the same deps member,
    -- so that edge now belongs to the new job and must stay pending.
    if jobIdStr == replacedJobId then
      if replacedEdges.parentId == parentId and replacedEdges.parentQueue == parentQueue then
        replacedEdges.parentId = nil
      end
      -- DAG parents wait on the same member too: carry their edges over so the
      -- replacement's completion notifies them.
      if #replacedEdges.dagParents > 0 then
        redis.call('SADD', prefix .. 'parents:' .. jobIdStr, unpack(replacedEdges.dagParents))
        replacedEdges.dagParents = {}
      end
    end
    -- Cross-queue parents are delivered by the scheduler from xq-pending.
    resolveRemovedChildParents(prefix, replacedJobId, eventsKey, replacedEdges)
  end
  if delay > 0 then
    local score = priority * PRIORITY_SHIFT + (timestamp + delay)
    redis.call('ZADD', scheduledKey, score, jobIdStr)
  elseif priority > 0 then
    local score = priority * PRIORITY_SHIFT
    redis.call('ZADD', scheduledKey, score, jobIdStr)
  elseif lifo > 0 then
    local lifoKey = prefix .. 'lifo'
    redis.call('RPUSH', lifoKey, jobIdStr)
  else
    xaddJob(streamKey, jobIdStr, jobName)
  end
  redis.call('HSET', dedupKey, dedupId, jobIdStr .. ':' .. tostring(timestamp))
  if skipEvents ~= '1' then emitEvent(eventsKey, 'added', jobIdStr, {'name', jobName}) end
  return jobIdStr
end)

redis.register_function('glidemq_rateLimit', function(keys, args)
  local rateKey = keys[1]
  local metaKey = keys[2]
  local maxPerWindow = tonumber(args[1])
  local windowDuration = tonumber(args[2])
  local now = tonumber(args[3])
  -- Fallback: read rate limit config from meta if not provided inline
  if maxPerWindow <= 0 then
    maxPerWindow = tonumber(redis.call('HGET', metaKey, 'rateLimitMax')) or 0
    windowDuration = tonumber(redis.call('HGET', metaKey, 'rateLimitDuration')) or 0
    if maxPerWindow <= 0 then return 0 end
  end
  local windowStart = tonumber(redis.call('HGET', rateKey, 'windowStart')) or 0
  local count = tonumber(redis.call('HGET', rateKey, 'count')) or 0
  if now - windowStart >= windowDuration then
    redis.call('HSET', rateKey, 'windowStart', tostring(now), 'count', '1')
    return 0
  end
  if count >= maxPerWindow then
    local delayMs = windowDuration - (now - windowStart)
    return delayMs
  end
  redis.call('HSET', rateKey, 'count', tostring(count + 1))
  return 0
end)

redis.register_function('glidemq_promoteRateLimited', function(keys, args)
  local rateLimitedKey = keys[1]
  local streamKey = keys[2]
  local now = tonumber(args[1])
  -- Derive prefix from the server-validated key instead of caller-supplied arg
  local prefix = string.sub(rateLimitedKey, 1, #rateLimitedKey - #'ratelimited')
  local expired = redis.call('ZRANGEBYSCORE', rateLimitedKey, '0', string.format('%.0f', now), 'LIMIT', 0, 100)
  if not expired or #expired == 0 then return 0 end
  local promoted = 0
  for i = 1, #expired do
    local gk = expired[i]
    redis.call('ZREM', rateLimitedKey, gk)
    local groupHashKey = groupHashKey(prefix, gk)
    local waitListKey = prefix .. 'groupq:' .. gk
    -- Load all group fields in one call for rate limit + token bucket checks
    local prGrpFields = redis.call('HGETALL', groupHashKey)
    local prGrp = {}
    for pf = 1, #prGrpFields, 2 do prGrp[prGrpFields[pf]] = prGrpFields[pf + 1] end
    local rateMax = tonumber(prGrp.rateMax) or 0
    local maxConc = tonumber(prGrp.maxConcurrency) or 0
    local active = tonumber(prGrp.active) or 0
    -- Token bucket pre-check: peek head job cost before promoting
    local prTbCap = tonumber(prGrp.tbCapacity) or 0
    local prTbTokens = 0
    local tbCheckPassed = true
    if prTbCap > 0 then
      prTbTokens = tbRefill(groupHashKey, prGrp, now)
      local tbHeadReady = false
      local tbChecks = 0
      local tbNextSeq = tonumber(prGrp.nextSeq) or 0
      while tbChecks < 100 do
        tbChecks = tbChecks + 1
        local headMembers = redis.call('ZRANGE', waitListKey, 0, 0)
        local headJobId = headMembers[1]
        if not headJobId then break end
        local headJobKey = prefix .. 'job:' .. headJobId
        if redis.call('EXISTS', headJobKey) == 0 then
          local tombstoneSeq = tonumber(redis.call('ZSCORE', waitListKey, headJobId)) or 0
          redis.call('ZREM', waitListKey, headJobId)
          tbNextSeq = consumeOrderedTombstone(prefix, groupHashKey, gk, tbNextSeq, headJobId, tombstoneSeq)
          prGrp.nextSeq = tostring(tbNextSeq)
        else
          local headCost = tonumber(redis.call('HGET', headJobKey, 'cost')) or 1000
          -- A head over the capacity is promoted too: its own claim fails and reports it.
          if headCost <= prTbCap and prTbTokens < headCost then
            local prTbRate = math.max(tonumber(prGrp.tbRefillRate) or 0, 1)
            local prTbDelay = math.ceil((headCost - prTbTokens) * 1000 / prTbRate)
            redis.call('ZADD', rateLimitedKey, now + prTbDelay, gk)
            tbCheckPassed = false
            break
          else
            tbHeadReady = true
            break
          end
        end
      end
      if tbCheckPassed and not tbHeadReady and redis.call('ZCARD', waitListKey) > 0 then
        redis.call('ZADD', rateLimitedKey, now, gk)
        tbCheckPassed = false
      end
    end
    if tbCheckPassed then
      -- Promote up to min(rateMax, available concurrency) jobs.
      -- Do NOT touch rateCount/rateWindowStart here - moveToActive handles
      -- window reset and counting when the worker picks up the promoted jobs.
      local canPromote = 1000
      if rateMax > 0 then
        canPromote = math.min(canPromote, rateMax)
      end
      if maxConc > 0 then
        canPromote = math.min(canPromote, math.max(0, maxConc - active))
      end
      local prNextSeq = tonumber(prGrp.nextSeq) or 0
      if prNextSeq > 0 then
        local prAdv = advancePastSkips(groupHashKey, prNextSeq)
        if prAdv > prNextSeq then
          redis.call('HSET', groupHashKey, 'nextSeq', tostring(prAdv))
          prNextSeq = prAdv
        end
      end
      -- Each rate-limited ordered job retains its own slot. Track all of them
      -- in a per-group ZSET so concurrent requeues cannot overwrite one marker.
      migrateLegacyReturningSlots(prefix, gk)
      local returningKey = returningSlotsKey(prefix, gk)
      local returningJobIds = redis.call('ZRANGE', returningKey, 0, 999)
      local readyReturners = {}
      for rri = 1, #returningJobIds do
        local returningJobId = returningJobIds[rri]
        local returningJobKey = prefix .. 'job:' .. returningJobId
        local returningState = redis.call('HGET', returningJobKey, 'state')
        local returningSeq = tonumber(redis.call('HGET', returningJobKey, 'orderingSeq')) or 0
        if returningState == 'group-waiting' and returningSeq > 0 and
           redis.call('ZSCORE', waitListKey, returningJobId) then
          readyReturners[#readyReturners + 1] = returningJobId
        else
          redis.call('ZREM', returningKey, returningJobId)
        end
      end
      local promotableReturners = {}
      local returnerResumeAt = nil
      for rri = 1, #readyReturners do
        local returningJobId = readyReturners[rri]
        local returningJobKey = prefix .. 'job:' .. returningJobId
        local returningCost = tonumber(redis.call('HGET', returningJobKey, 'cost')) or 1000
        if prTbCap > 0 and returningCost <= prTbCap and prTbTokens < returningCost then
          local prTbRate = math.max(tonumber(prGrp.tbRefillRate) or 0, 1)
          local resumeAt = now + math.ceil((returningCost - prTbTokens) * 1000 / prTbRate)
          if not returnerResumeAt or resumeAt < returnerResumeAt then
            returnerResumeAt = resumeAt
          end
        else
          promotableReturners[#promotableReturners + 1] = returningJobId
          if prTbCap > 0 and returningCost <= prTbCap then
            prTbTokens = prTbTokens - returningCost
          end
        end
      end
      if returnerResumeAt then
        redis.call('ZADD', rateLimitedKey, returnerResumeAt, gk)
      end
      local returningCount = #promotableReturners
      -- Returning jobs already hold their slots, so they can resume even when
      -- active equals maxConcurrency. Leave ordinary successors parked until
      -- those retained slots are released by a terminal transition.
      if returningCount > 0 then
        canPromote = math.min(1000, canPromote + returningCount)
      elseif canPromote == 0 and prNextSeq > 0 and not returnerResumeAt then
        local waitMembers = redis.call('ZRANGE', waitListKey, 0, 127)
        for wmi = 1, #waitMembers do
          local waitJobId = waitMembers[wmi]
          local waitMeta = redis.call('HMGET', prefix .. 'job:' .. waitJobId, 'orderingSeq', 'retainedSlot')
          local waitSeq = tonumber(waitMeta[1]) or 0
          if isReturningJob(waitSeq, prNextSeq, waitMeta[2]) then
            if wmi > 1 then
              redis.call('ZADD', waitListKey, waitSeq, waitJobId)
            end
            canPromote = 1
            break
          end
        end
      end
      local groupPromoted = 0
      local turnTaken = false -- as in releaseGroupSlotAndPromote
      local prIter = 0
      local prMaxIter = canPromote + 20
      for rri = 1, returningCount do
        local returningJobId = promotableReturners[rri]
        local returningJobKey = prefix .. 'job:' .. returningJobId
        redis.call('ZREM', waitListKey, returningJobId)
        xaddJob(streamKey, returningJobId, redis.call('HGET', returningJobKey, 'name'))
        redis.call('HSET', returningJobKey, 'state', 'waiting')
        redis.call('ZREM', returningKey, returningJobId)
        promoted = promoted + 1
        groupPromoted = groupPromoted + 1
      end
      while groupPromoted < canPromote and prIter < prMaxIter do
        prIter = prIter + 1
        local zpResult = redis.call('ZPOPMIN', waitListKey, 1)
        local nextJobId = zpResult[1]
        local nextJobScore = tonumber(zpResult[2]) or 0
        if not nextJobId then break end
        local nextJobKey = prefix .. 'job:' .. nextJobId
        local nextState = redis.call('HGET', nextJobKey, 'state')
        if returnerResumeAt and redis.call('ZSCORE', returningKey, nextJobId) then
          redis.call('ZADD', waitListKey, groupqScore(nextJobKey, nextJobId), nextJobId)
          break
        elseif nextState ~= 'group-waiting' then
          -- A deleted ordered head is a tombstone. Consume its sequence so
          -- the next ordered job is not left behind the missing hash forever.
          if nextState == nil and prNextSeq > 0 and nextJobScore == prNextSeq then
            prNextSeq = consumeOrderedTombstone(prefix, groupHashKey, gk, prNextSeq, nextJobId, nextJobScore)
          end
        elseif checkExpired(nextJobKey, nextJobId, prefix, now) then
          -- Expired: skip
        else
          local jobMeta = redis.call('HMGET', nextJobKey, 'orderingSeq', 'retainedSlot')
          local jobSeq = tonumber(jobMeta[1]) or 0
          local returning = isReturningJob(jobSeq, prNextSeq, jobMeta[2])
          if prNextSeq > 0 and jobSeq > prNextSeq and not returning then
            redis.call('ZADD', waitListKey, jobSeq, nextJobId)
            if not turnTaken then continueSkipsLater(prefix, groupHashKey, gk, prNextSeq, now) end
            break
          end
          xaddJob(streamKey, nextJobId, redis.call('HGET', nextJobKey, 'name'))
          redis.call('HSET', nextJobKey, 'state', 'waiting')
          promoted = promoted + 1
          groupPromoted = groupPromoted + 1
          if prNextSeq > 0 and not returning then
            prNextSeq = prNextSeq + 1
            turnTaken = true
          end
        end
      end
    end
  end
  return promoted
end)

redis.register_function('glidemq_checkConcurrency', function(keys, args)
  local metaKey = keys[1]
  local streamKey = keys[2]
  local listActiveKey = keys[3]
  local group = args[1]
  local gc = tonumber(redis.call('HGET', metaKey, 'globalConcurrency')) or 0
  if gc <= 0 then
    return -1
  end
  local ok_cc, pending = pcall(redis.call, 'XPENDING', streamKey, group)
  local pendingCount = (ok_cc and pending and tonumber(pending[1])) or 0
  local listActive = tonumber(redis.call('GET', listActiveKey)) or 0
  local remaining = gc - pendingCount - listActive
  if remaining <= 0 then
    return 0
  end
  return remaining
end)

-- Atomically check global concurrency capacity, then RPOP up to count jobs from a list and INCRBY list-active counter.
-- Returns an array of popped jobIds (may be empty if at capacity or list is empty).
-- KEYS: [metaKey, streamKey, listActiveKey, listKey]
-- ARGS: [group, count]
redis.register_function('glidemq_rpopAndReserve', function(keys, args)
  local metaKey = keys[1]
  local streamKey = keys[2]
  local listActiveKey = keys[3]
  local listKey = keys[4]
  local group = args[1]
  local requested = tonumber(args[2]) or 1
  local maxPop = requested
  if redis.call('HGET', metaKey, 'paused') == '1' then
    return {}
  end
  local gc = tonumber(redis.call('HGET', metaKey, 'globalConcurrency')) or 0
  if gc > 0 then
    local ok_ra, pending = pcall(redis.call, 'XPENDING', streamKey, group)
    local pendingCount = (ok_ra and pending and tonumber(pending[1])) or 0
    local listActive = tonumber(redis.call('GET', listActiveKey)) or 0
    local available = gc - pendingCount - listActive
    if available <= 0 then
      return {}
    end
    if available < maxPop then
      maxPop = available
    end
  end
  local results = {}
  for i = 1, maxPop do
    local jobId = redis.call('RPOP', listKey)
    if not jobId then break end
    results[#results + 1] = jobId
  end
  if #results > 0 then
    incrListActive(listActiveKey, results)
  end
  return results
end)

local function moveToActiveClaim(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2] or ''
  local timestamp = args[1]
  local entryId = args[2] or ''
  local group = args[3] or ''
  local jobId = args[4] or ''
  local broadcastMode = args[5] or '0'
  local ts = tonumber(timestamp) or 0
  local timestampStr = tostring(ts)
  local fields = redis.call('HGETALL', jobKey)
  if not fields or #fields == 0 then
    return ''
  end
  local revoked = ''
  local expireAt = 0
  local curState = ''
  local orderingKey = ''
  local orderingSeq = ''
  local groupKey = ''
  local costVal = ''
  local retainedSlot = ''
  local stateValueIndex = nil
  local processedOnValueIndex = nil
  local lastActiveValueIndex = nil
  for f = 1, #fields, 2 do
    local field = fields[f]
    local value = fields[f + 1]
    if field == 'revoked' then
      revoked = value
    elseif field == 'expireAt' then
      expireAt = tonumber(value) or 0
    elseif field == 'state' then
      curState = value
      stateValueIndex = f + 1
    elseif field == 'orderingKey' then
      orderingKey = value
    elseif field == 'orderingSeq' then
      orderingSeq = value
    elseif field == 'groupKey' then
      groupKey = value
    elseif field == 'cost' then
      costVal = value
    elseif field == 'retainedSlot' then
      retainedSlot = value
    elseif field == 'processedOn' then
      processedOnValueIndex = f + 1
    elseif field == 'lastActive' then
      lastActiveValueIndex = f + 1
    end
  end
  -- Broadcast subscriptions share one job hash, so its state is not per claim.
  if broadcastMode ~= '1' and not isActivatableState(curState) then
    if streamKey ~= '' and entryId ~= '' and group ~= '' then
      redis.call('XACK', streamKey, group, entryId)
      redis.call('XDEL', streamKey, entryId)
    end
    return 'STALE'
  end
  if revoked == '1' then
    return 'REVOKED'
  end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  if isQueuePaused(prefix) then
    return 'PAUSED'
  end
  if expireAt > 0 and ts > expireAt then
    expireJob(jobKey, jobId, prefix, ts, curState, orderingKey, orderingSeq, groupKey)
    if streamKey ~= '' and entryId ~= '' and group ~= '' then
      redis.call('XACK', streamKey, group, entryId)
      if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
    end
    return 'EXPIRED'
  end
  -- Global concurrency for stream claims (optional arg 6, library 132). The
  -- XREADGROUP claim already counts in XPENDING, so the cap is decided here:
  -- the oldest claims within the cap keep their slots, a newer one is handed
  -- back by the worker (deferActive). List claims reserve in rpopAndReserve.
  if (args[6] or '0') == '1' and streamKey ~= '' and entryId ~= '' and group ~= '' and broadcastMode ~= '1' then
    local gc = tonumber(redis.call('HGET', prefix .. 'meta', 'globalConcurrency')) or 0
    if gc > 0 then
      local allowed = gc - (tonumber(redis.call('GET', prefix .. 'list-active')) or 0)
      if allowed <= 0 then return 'GLOBAL_FULL' end
      local ok_gp, pendingSummary = pcall(redis.call, 'XPENDING', streamKey, group)
      local pendingCount = (ok_gp and pendingSummary and tonumber(pendingSummary[1])) or 0
      if pendingCount > allowed then
        local oldest = redis.call('XPENDING', streamKey, group, '-', '+', allowed)
        local within = false
        for oi = 1, #oldest do
          if oldest[oi][1] == entryId then within = true break end
        end
        if not within then return 'GLOBAL_FULL' end
      end
    end
  end
  if groupKey and groupKey ~= '' then
    local groupHashKey = prefix .. 'group:' .. groupKey
    -- Load all group fields in one call
    local grpFields = redis.call('HGETALL', groupHashKey)
    local grp = {}
    for f = 1, #grpFields, 2 do grp[grpFields[f]] = grpFields[f + 1] end
    local maxConc = tonumber(grp.maxConcurrency) or 0
    local active = tonumber(grp.active) or 0
    local waitListKey = prefix .. 'groupq:' .. groupKey
    -- Ordering gate: park future jobs (seq > nextSeq) in sorted groupq.
    -- Returning jobs are allowed through.
    local jobOrderingSeq = tonumber(orderingSeq) or 0
    local isReturningStepJob = false
    local nextSeq = tonumber(grp.nextSeq) or 0
    if jobOrderingSeq > 0 then
      if nextSeq > 0 then
        local mAdv = advancePastSkips(groupHashKey, nextSeq)
        if mAdv > nextSeq then
          redis.call('HSET', groupHashKey, 'nextSeq', tostring(mAdv))
          nextSeq = mAdv
        end
      end
      isReturningStepJob = isReturningJob(jobOrderingSeq, nextSeq, retainedSlot)
      if nextSeq > 0 and jobOrderingSeq > nextSeq and not isReturningStepJob then
        if streamKey ~= '' and entryId ~= '' and group ~= '' then
          redis.call('XACK', streamKey, group, entryId)
          if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
        end
        redis.call('ZADD', waitListKey, jobOrderingSeq, jobId)
        redis.call('HSET', jobKey, 'state', 'group-waiting')
        wakeAfterOrderedPark(jobKey, jobId, ts, groupKey, groupHashKey, waitListKey, nextSeq)
        return 'GROUP_ORDERED'
      end
    end
    -- Concurrency gate (skip for returning step-jobs that already hold the slot)
    if maxConc > 0 and active >= maxConc and not isReturningStepJob then
      if streamKey ~= '' and entryId ~= '' and group ~= '' then
        redis.call('XACK', streamKey, group, entryId)
        if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
      end
      redis.call('ZADD', waitListKey, groupqScore(jobKey, jobId), jobId)
      redis.call('HSET', jobKey, 'state', 'group-waiting')
      return 'GROUP_FULL'
    end
    -- Token bucket gate (read-only)
    local tbCapacity = tonumber(grp.tbCapacity) or 0
    local tbBlocked = false
    local tbDelay = 0
    local tbTokens = 0
    local jobCostVal = 0
    if tbCapacity > 0 then
      tbTokens = tbRefill(groupHashKey, grp, ts)
      jobCostVal = tonumber(costVal) or 1000
      -- DLQ guard: cost > capacity
      if jobCostVal > tbCapacity then
        if streamKey ~= '' and entryId ~= '' and group ~= '' then
          redis.call('XACK', streamKey, group, entryId)
          if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
        end
        redis.call('ZADD', prefix .. 'failed', ts, jobId)
        markOrderingDone(jobKey, jobId, groupKey, tonumber(orderingSeq) or 0)
        redis.call('HSET', jobKey,
          'state', 'failed',
          'failedReason', 'cost exceeds token bucket capacity',
          'finishedOn', timestampStr)
        advanceRepeatAfterComplete(jobKey, prefix, ts)
        emitEvent(prefix .. 'events', 'failed', jobId, {'failedReason', 'cost exceeds token bucket capacity'})
        local processedOn = tonumber(redis.call('HGET', jobKey, 'processedOn')) or ts
        recordMetrics(prefix .. 'metrics:failed', ts, ts - processedOn)
        closeOrderingHoleAndPromote(jobKey, jobId, ts)
        return 'ERR:COST_EXCEEDS_CAPACITY'
      end
      if tbTokens < jobCostVal then
        tbBlocked = true
        local tbRefillRateVal = tonumber(grp.tbRefillRate) or 0
        if tbRefillRateVal <= 0 then tbRefillRateVal = 1 end
        tbDelay = math.ceil((jobCostVal - tbTokens) * 1000 / tbRefillRateVal)
      end
    end
    -- Sliding window gate (read-only)
    local rateMax = tonumber(grp.rateMax) or 0
    local rlBlocked = false
    local rlDelay = 0
    if rateMax > 0 then
      local rateDuration = tonumber(grp.rateDuration) or 0
      local rateWindowStart = tonumber(grp.rateWindowStart) or 0
      local rateCount = tonumber(grp.rateCount) or 0
      local now = ts
      if rateDuration > 0 and now - rateWindowStart < rateDuration and rateCount >= rateMax then
        rlBlocked = true
        rlDelay = (rateWindowStart + rateDuration) - now
      end
    end
    -- If ANY gate blocked: park + register (skip for returning step-jobs)
    if (tbBlocked or rlBlocked) and not isReturningStepJob then
      if streamKey ~= '' and entryId ~= '' and group ~= '' then
        redis.call('XACK', streamKey, group, entryId)
        if broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
      end
      local waitListKey = prefix .. 'groupq:' .. groupKey
      redis.call('ZADD', waitListKey, groupqScore(jobKey, jobId), jobId)
      redis.call('HSET', jobKey, 'state', 'group-waiting')
      local maxDelay = math.max(tbDelay, rlDelay)
      local rateLimitedKey = prefix .. 'ratelimited'
      redis.call('ZADD', rateLimitedKey, ts + maxDelay, groupKey)
      if tbBlocked then return 'GROUP_TOKEN_LIMITED' end
      return 'GROUP_RATE_LIMITED'
    end
    -- All gates passed: mutate state
    if tbCapacity > 0 then
      redis.call('HINCRBY', groupHashKey, 'tbTokens', -jobCostVal)
    end
    if rateMax > 0 then
      local rateDuration = tonumber(grp.rateDuration) or 0
      if rateDuration > 0 then
        local rateWindowStart = tonumber(grp.rateWindowStart) or 0
        local now = ts
        if now - rateWindowStart >= rateDuration then
          redis.call('HSET', groupHashKey, 'rateWindowStart', tostring(now), 'rateCount', '1')
        else
          redis.call('HINCRBY', groupHashKey, 'rateCount', 1)
        end
      end
    end
    if not isReturningStepJob then
      redis.call('HINCRBY', groupHashKey, 'active', 1)
    end
    if jobOrderingSeq > 0 then
      if not isReturningStepJob then
        redis.call('HSET', groupHashKey, 'nextSeq', tostring(jobOrderingSeq + 1))
      end
      -- Remove from groupq in case job was parked earlier and re-delivered via priority list
      redis.call('ZREM', waitListKey, jobId)
      if not isReturningStepJob then
        promoteSuccessorAfterActivation(jobKey, jobId, ts, groupKey, waitListKey, jobOrderingSeq + 1, active + 1, maxConc)
      elseif rateMax > 0 or tbCapacity > 0 then
        wakeAfterReturningStart(jobKey, jobId, ts, groupKey, waitListKey, nextSeq, active, maxConc)
      end
    end
  end
  -- A stream claim carries an entryId; list claims (popLists/rpopAndReserve) do not.
  redis.call('HSET', jobKey, 'state', 'active', 'processedOn', timestampStr, 'lastActive', timestampStr,
    'listSourced', entryId == '' and '1' or '0')
  if stateValueIndex ~= nil then
    fields[stateValueIndex] = 'active'
  else
    fields[#fields + 1] = 'state'
    fields[#fields + 1] = 'active'
  end
  if processedOnValueIndex ~= nil then
    fields[processedOnValueIndex] = timestampStr
  else
    fields[#fields + 1] = 'processedOn'
    fields[#fields + 1] = timestampStr
  end
  if lastActiveValueIndex ~= nil then
    fields[lastActiveValueIndex] = timestampStr
  else
    fields[#fields + 1] = 'lastActive'
    fields[#fields + 1] = timestampStr
  end
  return fields
end

-- Results after which the worker releases a list reservation itself (typed
-- DECRBY on list-active), so the claim leaves list-active-ids here.
local RELEASED_LIST_CLAIM = {
  [''] = true, STALE = true, EXPIRED = true, GROUP_ORDERED = true, GROUP_FULL = true,
  GROUP_RATE_LIMITED = true, GROUP_TOKEN_LIMITED = true, ['ERR:COST_EXCEEDS_CAPACITY'] = true,
}

redis.register_function('glidemq_moveToActive', function(keys, args)
  local result = moveToActiveClaim(keys, args)
  local jobId = args[4] or ''
  -- Broadcast: the heartbeat is per subscription (job:<id>:sub:<group> 'la'),
  -- so a stall in one subscription is not masked by another still running
  -- the same message. Activation also clears the hand-back mark (hb).
  if type(result) == 'table' and (args[5] or '0') == '1' and (args[3] or '') ~= '' then
    local subKey = keys[1] .. ':sub:' .. args[3]
    redis.call('HSET', subKey, 'la', tostring(tonumber(args[1]) or 0))
    redis.call('HDEL', subKey, 'hb')
    if redis.call('PTTL', subKey) < 86400000 then redis.call('PEXPIRE', subKey, 86400000) end
  end
  -- List claims carry no entryId. Activation also tracks claims popped by the
  -- legacy non-reserving glidemq_popLists.
  if (args[2] or '') == '' and jobId ~= '' then
    local jobKey = keys[1]
    local listActiveKey = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active'
    local idsKey = listActiveIdsKey(listActiveKey)
    if type(result) == 'table' then
      if redis.call('SADD', idsKey, jobId) == 1 then raiseListActive(listActiveKey, 0) end
    elseif RELEASED_LIST_CLAIM[result] then
      -- STALE can mean that another worker runs the job from the list: the set entry is its.
      if result ~= 'STALE' or not isActiveListClaim(jobKey) then redis.call('SREM', idsKey, jobId) end
      raiseListActive(listActiveKey, 1)
    end
  end
  return result
end)

-- Put seq back in line. Everything below nextSeq has started or will never run, except
-- jobs handed back before, and those already moved nextSeq below their own sequence. So
-- the sequences between seq and nextSeq get skip markers, and nextSeq returns to seq.
-- When an earlier job was handed back first, nextSeq is already lower and seq has such a
-- marker: drop it.
local function rewindOrderedClaim(groupHashKey, seq, nextSeq)
  if seq >= nextSeq then
    redis.call('HDEL', groupHashKey, 'skip:' .. tostring(seq))
    return
  end
  local markers = {}
  for passed = seq + 1, nextSeq - 1 do
    markers[#markers + 1] = 'skip:' .. tostring(passed)
    markers[#markers + 1] = '1'
    if #markers == 2000 then
      redis.call('HSET', groupHashKey, unpack(markers))
      markers = {}
    end
  end
  if #markers > 0 then redis.call('HSET', groupHashKey, unpack(markers)) end
  redis.call('HSET', groupHashKey, 'nextSeq', tostring(seq))
end

redis.register_function('glidemq_deferActive', function(keys, args)
  local streamKey = keys[1]
  local jobKey = keys[2]
  local listActiveKey = keys[3] or ''
  local jobId = args[1]
  local entryId = args[2]
  local group = args[3]
  local broadcastMode = args[4] or '0'
  local pausedRestore = args[5] or '0'
  -- Broadcast + pause: leave the PEL claim on this subscription. XADD would
  -- duplicate the message for every other consumer group. Mark the claim as
  -- handed back (hb) so the next stalled reclaim does not count a stall; with
  -- the optional consumer arg only a claim this consumer still owns is marked.
  if pausedRestore == '1' and broadcastMode == '1' then
    local consumer = args[7] or ''
    local owned = true
    if consumer ~= '' and entryId ~= '' then
      local okP, pend = pcall(redis.call, 'XPENDING', streamKey, group, entryId, entryId, 1)
      owned = okP and type(pend) == 'table' and #pend > 0 and pend[1][2] == consumer
    end
    if owned and redis.call('EXISTS', jobKey) == 1 then
      local subKey = jobKey .. ':sub:' .. group
      redis.call('HSET', subKey, 'hb', '1')
      if redis.call('PTTL', subKey) < 86400000 then redis.call('PEXPIRE', subKey, 86400000) end
    end
    return 0
  end
  local exists = redis.call('EXISTS', jobKey)
  -- A list claim handed back before activation may be late: the stalled sweep returned the
  -- job meanwhile. Leave it alone when another worker started, finished or parked it, or
  -- when it is still in its list. Workers older than the undoGroupClaim arg do not say
  -- whether they activated the job.
  if exists == 1 and entryId == '' and pausedRestore == '1' and args[6] == '0' then
    local vals = redis.call('HMGET', jobKey, 'state', 'lifo', 'priority')
    if vals[1] == 'group-waiting' or not isActivatableState(vals[1]) then return 0 end
    if redis.call('SISMEMBER', listActiveIdsKey(listActiveKey), jobId) == 0 then
      local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
      local listKey = vals[2] == '1' and 'lifo' or ((tonumber(vals[3]) or 0) > 0 and 'priority')
      if listKey and redis.call('LPOS', prefix .. listKey, jobId) then return 0 end
    end
  end
  if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  -- List-sourced jobs (entryId='') were counted in list-active; DECR to stay balanced.
  if entryId == '' then
    decrListActive(listActiveKey, jobId)
    redis.call('SREM', string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active-ids', jobId)
    if exists == 1 then redis.call('HDEL', jobKey, 'claimSeen') end
    if listActiveKey ~= '' then raiseListActive(listActiveKey, 0) end
  end
  if exists == 0 then
    return 0
  end
  if pausedRestore == '1' and entryId == '' then
    local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
    local jobLifo = redis.call('HGET', jobKey, 'lifo')
    local jobPriority = tonumber(redis.call('HGET', jobKey, 'priority')) or 0
    if jobLifo == '1' then
      redis.call('RPUSH', prefix .. 'lifo', jobId)
    elseif jobPriority > 0 then
      redis.call('RPUSH', prefix .. 'priority', jobId)
    else
      xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
    end
  else
    xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
  end
  redis.call('HSET', jobKey, 'state', 'waiting')
  local undoGroupClaim = args[6] or '0'
  if undoGroupClaim == '1' then
    local gk = redis.call('HGET', jobKey, 'groupKey')
    if gk and gk ~= '' then
      local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
      local ghk = prefix .. 'group:' .. gk
      local seq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
      local nextSeq = tonumber(redis.call('HGET', ghk, 'nextSeq')) or 0
      -- retainedSlot jobs started before and keep their slot; the claim did not take one.
      if redis.call('HGET', jobKey, 'retainedSlot') ~= '1' then
        local active = tonumber(redis.call('HGET', ghk, 'active')) or 0
        if active > 0 then redis.call('HSET', ghk, 'active', tostring(active - 1)) end
        if seq > 0 and nextSeq > 0 then rewindOrderedClaim(ghk, seq, nextSeq) end
      end
      local tbCap = tonumber(redis.call('HGET', ghk, 'tbCapacity')) or 0
      if tbCap > 0 then
        local cost = tonumber(redis.call('HGET', jobKey, 'cost')) or 1000
        local tokens = tonumber(redis.call('HGET', ghk, 'tbTokens')) or 0
        redis.call('HSET', ghk, 'tbTokens', tostring(math.min(tbCap, tokens + cost)))
      end
      local rateCount = tonumber(redis.call('HGET', ghk, 'rateCount')) or 0
      if rateCount > 0 then redis.call('HSET', ghk, 'rateCount', tostring(rateCount - 1)) end
    end
  end
  return 1
end)

-- Re-take broadcast entries this worker parked (pause or redispatch) that it
-- still owns. An entry another consumer reclaimed meanwhile is skipped, so
-- the message is not run twice in one subscription. Clears the hb mark.
-- KEYS: [streamKey]  ARGS: [group, consumer, entryId...]
-- Reply: { {entryId, {field, value, ...}}, ... } for the entries re-taken.
redis.register_function('glidemq_recoverBroadcastClaims', function(keys, args)
  local streamKey = keys[1]
  local group = args[1]
  local consumer = args[2]
  local prefix = string.sub(streamKey, 1, #streamKey - 6)
  local out = {}
  for i = 3, #args do
    local entryId = args[i]
    local okP, pend = pcall(redis.call, 'XPENDING', streamKey, group, entryId, entryId, 1)
    if okP and type(pend) == 'table' and #pend > 0 and pend[1][2] == consumer then
      local claimed = redis.call('XCLAIM', streamKey, group, consumer, 0, entryId)
      for c = 1, #claimed do
        local entry = claimed[c]
        if type(entry) == 'table' and entry[2] then
          out[#out + 1] = entry
          local fields = entry[2]
          for f = 1, #fields, 2 do
            if fields[f] == 'jobId' then
              redis.call('HDEL', prefix .. 'job:' .. fields[f + 1] .. ':sub:' .. group, 'hb')
              break
            end
          end
        end
      end
    end
  end
  return out
end)

redis.register_function('glidemq_addFlow', function(keys, args)
  local parentIdKey = keys[1]
  local parentStreamKey = keys[2]
  local parentScheduledKey = keys[3]
  local parentEventsKey = keys[4]
  local parentName = args[1]
  local parentData = args[2]
  local parentOpts = args[3]
  local timestamp = tonumber(args[4])
  local parentDelay = tonumber(args[5]) or 0
  local parentPriority = tonumber(args[6]) or 0
  local parentMaxAttempts = tonumber(args[7]) or 0
  local numChildren = tonumber(args[8])
  local parentCustomId = args[9] or ''
  -- Optional trailing arg after the extra deps: budget hash key written on
  -- every job hash created here.
  local extraDepsCount = tonumber(args[9 + numChildren * 9 + 1]) or 0
  local budgetKey = args[9 + numChildren * 9 + 1 + extraDepsCount + 1] or ''
  local parentPrefix = string.sub(parentIdKey, 1, #parentIdKey - 2)
  local parentOrderingKey = extractOrderingKeyFromOpts(parentOpts)
  local parentGroupConc = extractGroupConcurrencyFromOpts(parentOpts)
  local parentRateMax, parentRateDuration = extractGroupRateLimitFromOpts(parentOpts)
  local parentTbCapacity, parentTbRefillRate = extractTokenBucketFromOpts(parentOpts)
  local parentCost = extractCostFromOpts(parentOpts)
  local parentUseGroup = (parentOrderingKey ~= '')
  local parentEffectiveCost = (parentCost > 0) and parentCost or 1000
  if parentUseGroup and parentTbCapacity > 0 and parentEffectiveCost > parentTbCapacity then
    return cjson.encode({'ERR:COST_EXCEEDS_CAPACITY'})
  end
  checkPriority(args[6])
  -- Validate every child before allocating IDs or mutating ordering/group state.
  for i = 1, numChildren do
    local base = 9 + (i - 1) * 9
    checkPriority(args[base + 5])
    local preChildOpts = args[base + 3]
    local preChildOrderingKey = extractOrderingKeyFromOpts(preChildOpts)
    local preChildTbCap, _ = extractTokenBucketFromOpts(preChildOpts)
    if preChildOrderingKey ~= '' and preChildTbCap > 0 then
      local preChildCost = extractCostFromOpts(preChildOpts)
      local preEffectiveCost = (preChildCost > 0) and preChildCost or 1000
      if preEffectiveCost > preChildTbCap then
        return cjson.encode({'ERR:COST_EXCEEDS_CAPACITY'})
      end
    end
  end
  local parentJobIdStr
  local parentJobKey
  if parentCustomId ~= '' then
    parentJobKey = parentPrefix .. 'job:' .. parentCustomId
    if redis.call('EXISTS', parentJobKey) == 1 then
      return cjson.encode({'duplicate'})
    end
    parentJobIdStr = parentCustomId
    advanceIdCounter(parentIdKey, parentCustomId)
  else
    local parentJobId = redis.call('INCR', parentIdKey)
    parentJobIdStr = tostring(parentJobId)
    parentJobKey = parentPrefix .. 'job:' .. parentJobIdStr
    -- Skip auto-INCR'd IDs that collide with previously-created custom-ID jobs.
    local retries = 0
    while redis.call('EXISTS', parentJobKey) == 1 do
      retries = retries + 1
      if retries >= 1000 then return cjson.encode({'ERR:ID_EXHAUSTED'}) end
      parentJobId = redis.call('INCR', parentIdKey)
      parentJobIdStr = tostring(parentJobId)
      parentJobKey = parentPrefix .. 'job:' .. parentJobIdStr
    end
  end
  -- Pre-validate all children's custom IDs for duplicates before any writes
  local seenChildKeys = {}
  for i = 1, numChildren do
    local base = 9 + (i - 1) * 9
    local preChildCustomId = args[base + 9] or ''
    if preChildCustomId ~= '' then
      local ckBase = 4 + (i - 1) * 4
      local preChildIdKey = keys[ckBase + 1]
      local preChildPrefix = string.sub(preChildIdKey, 1, #preChildIdKey - 2)
      local preChildJobKey = preChildPrefix .. 'job:' .. preChildCustomId
      if preChildJobKey == parentJobKey or seenChildKeys[preChildJobKey] then
        return cjson.encode({'duplicate'})
      end
      seenChildKeys[preChildJobKey] = true
      if redis.call('EXISTS', preChildJobKey) == 1 then
        return cjson.encode({'duplicate'})
      end
    end
  end
  local depsKey = parentPrefix .. 'deps:' .. parentJobIdStr
  local parentOrderingSeq = 0
  if parentOrderingKey ~= '' then
    local parentOrderingMetaKey = parentPrefix .. 'ordering'
    parentOrderingSeq = redis.call('HINCRBY', parentOrderingMetaKey, parentOrderingKey, 1)
  end
  local parentHash = {
    'id', parentJobIdStr,
    'name', parentName,
    'data', parentData,
    'opts', parentOpts,
    'timestamp', tostring(timestamp),
    'attemptsMade', '0',
    'delay', tostring(parentDelay),
    'priority', tostring(parentPriority),
    'maxAttempts', tostring(parentMaxAttempts),
    'state', 'waiting-children'
  }
  if parentUseGroup then
    parentHash[#parentHash + 1] = 'groupKey'
    parentHash[#parentHash + 1] = parentOrderingKey
    if parentOrderingSeq > 0 then
      parentHash[#parentHash + 1] = 'orderingSeq'
      parentHash[#parentHash + 1] = tostring(parentOrderingSeq)
    end
    if parentGroupConc < 1 then parentGroupConc = 1 end
    local groupHashKey = parentPrefix .. 'group:' .. parentOrderingKey
    redis.call('HSET', groupHashKey, 'maxConcurrency', tostring(parentGroupConc))
    redis.call('HSETNX', groupHashKey, 'active', '0')
    if parentOrderingSeq > 0 and redis.call('HEXISTS', groupHashKey, 'nextSeq') == 0 then
      redis.call('HSET', groupHashKey, 'nextSeq', '1')
    end
    if parentRateMax > 0 then
      redis.call('HSET', groupHashKey, 'rateMax', tostring(parentRateMax))
      redis.call('HSET', groupHashKey, 'rateDuration', tostring(parentRateDuration))
    end
    if parentTbCapacity > 0 then
      redis.call('HSET', groupHashKey, 'tbCapacity', tostring(parentTbCapacity), 'tbRefillRate', tostring(parentTbRefillRate))
      redis.call('HSETNX', groupHashKey, 'tbTokens', tostring(parentTbCapacity))
      redis.call('HSETNX', groupHashKey, 'tbLastRefill', tostring(redisNowMs()))
      redis.call('HSETNX', groupHashKey, 'tbRefillRemainder', '0')
    end
  end
  if parentCost > 0 then
    parentHash[#parentHash + 1] = 'cost'
    parentHash[#parentHash + 1] = tostring(parentCost)
  end
  local parentTtl = extractTtlFromOpts(parentOpts)
  if parentTtl > 0 then
    parentHash[#parentHash + 1] = 'expireAt'
    parentHash[#parentHash + 1] = tostring(timestamp + parentTtl)
  end
  if budgetKey ~= '' then
    parentHash[#parentHash + 1] = 'budgetKey'
    parentHash[#parentHash + 1] = budgetKey
  end
  redis.call('HSET', parentJobKey, unpack(parentHash))
  local childArgOffset = 9
  local childKeyOffset = 4
  local childIds = {}
  for i = 1, numChildren do
    local base = childArgOffset + (i - 1) * 9
    local childName = args[base + 1]
    local childData = args[base + 2]
    local childOpts = args[base + 3]
    local childDelay = tonumber(args[base + 4]) or 0
    local childPriority = tonumber(args[base + 5]) or 0
    local childMaxAttempts = tonumber(args[base + 6]) or 0
    local childQueuePrefix = args[base + 7]
    local childParentQueue = args[base + 8]
    local childCustomId = args[base + 9] or ''
    local ckBase = childKeyOffset + (i - 1) * 4
    local childIdKey = keys[ckBase + 1]
    local childStreamKey = keys[ckBase + 2]
    local childScheduledKey = keys[ckBase + 3]
    local childEventsKey = keys[ckBase + 4]
    local childPrefix = string.sub(childIdKey, 1, #childIdKey - 2)
    local childJobIdStr
    local childJobKey
    if childCustomId ~= '' then
      childJobKey = childPrefix .. 'job:' .. childCustomId
      if redis.call('EXISTS', childJobKey) == 1 then
        return cjson.encode({'duplicate'})
      end
      childJobIdStr = childCustomId
      advanceIdCounter(childIdKey, childCustomId)
    else
      local childJobId = redis.call('INCR', childIdKey)
      childJobIdStr = tostring(childJobId)
      childJobKey = childPrefix .. 'job:' .. childJobIdStr
      -- Skip over IDs that collide with custom-ID jobs (parent or sibling),
      -- mirroring glidemq_addJob's auto-ID collision guard.
      local retries = 0
      while redis.call('EXISTS', childJobKey) == 1 do
        retries = retries + 1
        if retries >= 1000 then return cjson.encode({'ERR:ID_EXHAUSTED'}) end
        childJobId = redis.call('INCR', childIdKey)
        childJobIdStr = tostring(childJobId)
        childJobKey = childPrefix .. 'job:' .. childJobIdStr
      end
    end
    local childOrderingKey = extractOrderingKeyFromOpts(childOpts)
    local childLifo = extractLifoFromOpts(childOpts)
    local childGroupConc = extractGroupConcurrencyFromOpts(childOpts)
    local childRateMax, childRateDuration = extractGroupRateLimitFromOpts(childOpts)
    local childTbCapacity, childTbRefillRate = extractTokenBucketFromOpts(childOpts)
    local childCost = extractCostFromOpts(childOpts)
    local childUseGroup = (childOrderingKey ~= '')
    local childOrderingSeq = 0
    if childOrderingKey ~= '' then
      local childOrderingMetaKey = childPrefix .. 'ordering'
      childOrderingSeq = redis.call('HINCRBY', childOrderingMetaKey, childOrderingKey, 1)
    end
    local childHash = {
      'id', childJobIdStr,
      'name', childName,
      'data', childData,
      'opts', childOpts,
      'timestamp', tostring(timestamp),
      'attemptsMade', '0',
      'delay', tostring(childDelay),
      'priority', tostring(childPriority),
      'maxAttempts', tostring(childMaxAttempts),
      'parentId', parentJobIdStr,
      'parentQueue', childParentQueue
    }
    if childUseGroup then
      childHash[#childHash + 1] = 'groupKey'
      childHash[#childHash + 1] = childOrderingKey
      if childOrderingSeq > 0 then
        childHash[#childHash + 1] = 'orderingSeq'
        childHash[#childHash + 1] = tostring(childOrderingSeq)
      end
      if childGroupConc < 1 then childGroupConc = 1 end
      local childGroupHashKey = childPrefix .. 'group:' .. childOrderingKey
      redis.call('HSETNX', childGroupHashKey, 'maxConcurrency', tostring(childGroupConc))
      redis.call('HSETNX', childGroupHashKey, 'active', '0')
      if childOrderingSeq > 0 and redis.call('HEXISTS', childGroupHashKey, 'nextSeq') == 0 then
        redis.call('HSET', childGroupHashKey, 'nextSeq', '1')
      end
      if childRateMax > 0 then
        redis.call('HSET', childGroupHashKey, 'rateMax', tostring(childRateMax))
        redis.call('HSET', childGroupHashKey, 'rateDuration', tostring(childRateDuration))
      end
      if childTbCapacity > 0 then
        redis.call('HSET', childGroupHashKey, 'tbCapacity', tostring(childTbCapacity), 'tbRefillRate', tostring(childTbRefillRate))
        redis.call('HSETNX', childGroupHashKey, 'tbTokens', tostring(childTbCapacity))
        redis.call('HSETNX', childGroupHashKey, 'tbLastRefill', tostring(redisNowMs()))
        redis.call('HSETNX', childGroupHashKey, 'tbRefillRemainder', '0')
      end
    end
    if childCost > 0 then
      childHash[#childHash + 1] = 'cost'
      childHash[#childHash + 1] = tostring(childCost)
    end
    local childTtl = extractTtlFromOpts(childOpts)
    if childTtl > 0 then
      childHash[#childHash + 1] = 'expireAt'
      childHash[#childHash + 1] = tostring(timestamp + childTtl)
    end
    if childLifo > 0 then
      childHash[#childHash + 1] = 'lifo'
      childHash[#childHash + 1] = '1'
    end
    if budgetKey ~= '' then
      childHash[#childHash + 1] = 'budgetKey'
      childHash[#childHash + 1] = budgetKey
    end
    if childDelay > 0 or childPriority > 0 then
      childHash[#childHash + 1] = 'state'
      childHash[#childHash + 1] = childDelay > 0 and 'delayed' or 'prioritized'
    else
      childHash[#childHash + 1] = 'state'
      childHash[#childHash + 1] = 'waiting'
    end
    redis.call('HSET', childJobKey, unpack(childHash))
    local depsMember = childQueuePrefix .. ':' .. childJobIdStr
    redis.call('SADD', depsKey, depsMember)
    if childDelay > 0 then
      local score = childPriority * PRIORITY_SHIFT + (timestamp + childDelay)
      redis.call('ZADD', childScheduledKey, score, childJobIdStr)
    elseif childPriority > 0 then
      local score = childPriority * PRIORITY_SHIFT
      redis.call('ZADD', childScheduledKey, score, childJobIdStr)
    elseif childLifo > 0 then
      redis.call('RPUSH', childPrefix .. 'lifo', childJobIdStr)
    else
      xaddJob(childStreamKey, childJobIdStr, childName)
    end
    emitEvent(childEventsKey, 'added', childJobIdStr, {'name', childName})
    childIds[#childIds + 1] = childJobIdStr
  end
  local extraDepsOffset = childArgOffset + numChildren * 9
  local numExtraDeps = tonumber(args[extraDepsOffset + 1]) or 0
  for i = 1, numExtraDeps do
    local extraMember = args[extraDepsOffset + 1 + i]
    redis.call('SADD', depsKey, extraMember)
  end
  emitEvent(parentEventsKey, 'added', parentJobIdStr, {'name', parentName})
  local result = {parentJobIdStr}
  for i = 1, #childIds do
    result[#result + 1] = childIds[i]
  end
  return cjson.encode(result)
end)

-- Write a scheduler entry only if it still holds the value the caller read
-- ('' = absent). Completion advances repeatAfterComplete entries without the
-- TS mutation lock, so upsert must not overwrite a concurrent advance.
redis.register_function('glidemq_casSchedulerEntry', function(keys, args)
  local current = redis.call('HGET', keys[1], args[1])
  if not current then current = '' end
  if current ~= args[2] then return 0 end
  redis.call('HSET', keys[1], args[1], args[3])
  return 1
end)

-- Return the complete scheduler hash only when it fits the requested bound.
-- The HLEN check and HGETALL share one FCALL, so an insert cannot make the
-- result exceed the caller's limit between the check and read.
-- KEYS: [schedulerHash]; ARGS: [maxEntries]
-- Reply: {'over_limit', count} or {'ok', count, {field, value, ...}}.
redis.register_function('glidemq_getSchedulersBounded', function(keys, args)
  local maxEntries = tonumber(args[1])
  if not maxEntries or maxEntries < 1 or maxEntries ~= math.floor(maxEntries) or maxEntries > 9007199254740991 then
    return redis.error_reply('maxEntries must be a positive safe integer')
  end
  local count = redis.call('HLEN', keys[1])
  if count > maxEntries then
    return {'over_limit', tostring(count)}
  end
  if count == 0 then return {'ok', '0'} end
  return {'ok', tostring(count), redis.call('HGETALL', keys[1])}
end)

-- Mode switch to repeatAfterComplete while the job the old mode fired is
-- still running: park the entry (nextRun 0) so that job's completion starts
-- the chain. Check and write happen in one step, so a completion that landed
-- first (and left the held nextRun alone) reads as terminal and the tick fires.
-- keys: schedulers, in-flight job hash. args: name, entry as read.
-- Reply: 1 parked, 0 job finished or gone (fire normally), -1 entry changed.
redis.register_function('glidemq_schedulerAwaitInflight', function(keys, args)
  local current = redis.call('HGET', keys[1], args[1])
  if not current or current ~= args[2] then return -1 end
  local state = redis.call('HGET', keys[2], 'state')
  if not state or state == 'completed' or state == 'failed' then return 0 end
  local updated = replaceTopLevelJsonNumber(current, 'nextRun', '0')
  if not updated then return -1 end
  redis.call('HSET', keys[1], args[1], updated)
  return 1
end)

redis.register_function('glidemq_completeChild', function(keys, args)
  local depsKey = keys[1]
  local parentJobKey = keys[2]
  local parentStreamKey = keys[3]
  local parentEventsKey = keys[4]
  local depsMember = args[1]
  local parentId = args[2]
  return completeParentDependency(depsKey, parentJobKey, parentStreamKey, parentEventsKey, depsMember, parentId)
end)

-- Register a cross-queue child in its parent's deps after the child was added.
-- A completion that arrived first was parked as depearly and is counted now.
-- KEYS: [parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey]
-- ARGS: [depsMember, parentId]
-- Returns the parent's remaining dependency count, or -1 if the parent is gone.
redis.register_function('glidemq_registerChildDep', function(keys, args)
  local depsKey = keys[1]
  local parentJobKey = keys[2]
  local depsMember = args[1]
  local parentId = args[2]
  redis.call('SADD', depsKey, depsMember)
  -- A parent that does not exist yet (children added first, parent later
  -- calling moveToWaitingChildren) keeps the plain registration; early
  -- completions are only parked on an existing parent hash.
  if redis.call('EXISTS', parentJobKey) == 0 then return redis.call('SCARD', depsKey) end
  if countEarlyDeps(depsKey, parentJobKey) then
    return releaseParentIfReady(depsKey, parentJobKey, keys[3], keys[4], parentId)
  end
  local doneCount = tonumber(redis.call('HGET', parentJobKey, 'depsCompleted')) or 0
  return redis.call('SCARD', depsKey) - doneCount
end)

redis.register_function('glidemq_registerParent', function(keys, args)
  -- Register an additional parent for an existing child job (DAG multi-parent).
  -- Keys: [childJobKey, childParentsKey, parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey]
  -- Args: [childJobId, parentId, parentQueue, depsMember]
  local childJobKey = keys[1]
  local childParentsKey = keys[2]
  local parentDepsKey = keys[3]
  local parentJobKey = keys[4]
  local parentStreamKey = keys[5]
  local parentEventsKey = keys[6]
  local childJobId = args[1]
  local parentId = args[2]
  local parentQueue = args[3]
  local depsMember = args[4]
  -- Verify child exists
  if redis.call('EXISTS', childJobKey) == 0 then
    return 'error:child_not_found'
  end
  -- Add parent entry to child's parents SET (idempotent)
  redis.call('SADD', childParentsKey, parentQueue .. ':' .. parentId)
  -- Add child as dependency in parent's deps SET (idempotent)
  redis.call('SADD', parentDepsKey, depsMember)
  -- Race condition check: if child already completed, trigger parent notification immediately
  local childState = redis.call('HGET', childJobKey, 'state')
  if childState == 'completed' then
    completeParentDependency(parentDepsKey, parentJobKey, parentStreamKey, parentEventsKey, depsMember, parentId)
    return 'already_completed'
  end
  return 'ok'
end)

-- Names of the consumer groups of a stream (none if the stream is missing).
-- Consumer group names of a stream, plus each group's last-delivered-id.
local function streamGroupNames(streamKey)
  local names = {}
  local lastDelivered = {}
  local ok, groups = pcall(redis.call, 'XINFO', 'GROUPS', streamKey)
  if not ok or type(groups) ~= 'table' then return names, lastDelivered end
  for gi = 1, #groups do
    local info = groups[gi]
    if type(info) == 'table' then
      local name, last = nil, '0-0'
      for f = 1, #info, 2 do
        if info[f] == 'name' then name = info[f + 1] end
        if info[f] == 'last-delivered-id' then last = info[f + 1] end
      end
      if name then
        names[#names + 1] = name
        lastDelivered[name] = last
      end
    end
  end
  return names, lastDelivered
end

-- True when stream id a is newer than b ('ms-seq' strings).
local function streamIdGreater(a, b)
  local aMs, aSeq = string.match(a, '^(%d+)%-(%d+)$')
  local bMs, bSeq = string.match(b, '^(%d+)%-(%d+)$')
  if not aMs or not bMs then return false end
  aMs, aSeq, bMs, bSeq = tonumber(aMs), tonumber(aSeq), tonumber(bMs), tonumber(bSeq)
  if aMs ~= bMs then return aMs > bMs end
  return aSeq > bSeq
end

local function entryPendingInAnyGroup(streamKey, groups, entryId)
  for i = 1, #groups do
    if #redis.call('XPENDING', streamKey, groups[i], entryId, entryId, 1) > 0 then return true end
  end
  return false
end

-- States parked outside the stream (groupq, suspended set, parent deps,
-- scheduled set): the message still comes back, so trimming keeps it.
local TRIM_KEEP_STATES = {
  ['delayed'] = true, ['group-waiting'] = true, ['suspended'] = true, ['waiting-children'] = true,
}

-- Delete a broadcast message whose stream entries are all trimmed, once no
-- claim (bcastHeld), scheduled retry or newer retry entry still needs it.
-- A retry entry promoted by a library before 130 was not recorded in
-- bcastEntry. When some subscription retried this message, look for its
-- retry entry among the oldest stream entries (bounded) before deleting.
-- Retry entries among the oldest 1000 stream entries, indexed by job id. Read
-- once per trim call (lazily, only when a candidate needs it), so the work is
-- O(range) per call and not per candidate.
local function legacyRetryIndex(streamKey)
  local index = {}
  local entries = redis.call('XRANGE', streamKey, '-', '+', 'COUNT', 1000)
  for i = 1, #entries do
    local fields = entries[i][2]
    local entryJobId, isRetry = nil, false
    for f = 1, #fields, 2 do
      if fields[f] == 'jobId' then entryJobId = fields[f + 1] end
      if fields[f] == 'retryGroup' then isRetry = true end
    end
    if isRetry and entryJobId and not index[entryJobId] then index[entryJobId] = entries[i][1] end
  end
  return index
end

local function findLegacyRetryEntry(jobId, groups, jobKey, legacyRetries)
  local retried = false
  for i = 1, #groups do
    if (tonumber(redis.call('HGET', jobKey .. ':sub:' .. groups[i], 'a')) or 0) > 0 then
      retried = true
      break
    end
  end
  if not retried then return nil end
  return legacyRetries()[jobId]
end

local function deleteTrimmedBroadcastJob(prefix, streamKey, keys, groups, jobId, legacyRetries)
  local jobKey = prefix .. 'job:' .. jobId
  local vals = redis.call('HMGET', jobKey, 'state', 'bcastHeld', 'bcastEntry')
  if not vals[1] or TRIM_KEEP_STATES[vals[1]] then return end
  if (tonumber(vals[2]) or 0) > 0 then return end
  if vals[3] and #redis.call('XRANGE', streamKey, vals[3], vals[3]) > 0 then return end
  if not vals[3] then
    local legacyRetry = findLegacyRetryEntry(jobId, groups, jobKey, legacyRetries)
    if legacyRetry then
      redis.call('HSET', jobKey, 'bcastEntry', legacyRetry)
      return
    end
  end
  local scheduledKey = keys[4]
  if redis.call('ZSCORE', scheduledKey, jobId) then return end
  local subKeys = {}
  for i = 1, #groups do
    if redis.call('ZSCORE', scheduledKey, jobId .. '||' .. groups[i]) then return end
    subKeys[#subKeys + 1] = jobKey .. ':sub:' .. groups[i]
  end
  redis.call('ZREM', keys[2], jobId)
  redis.call('ZREM', keys[3], jobId)
  redis.call('UNLINK', jobKey, prefix .. 'log:' .. jobId)
  for i = 1, #subKeys, 1000 do
    redis.call('UNLINK', unpack(subKeys, i, math.min(i + 999, #subKeys)))
  end
end

-- Trim a broadcast stream to maxLen entries (a hard cap: entries a
-- subscription has not read yet are dropped too) and delete the job hashes,
-- per-subscription hashes and completed/failed members of the trimmed
-- messages. A trimmed entry still pending in some subscription keeps its
-- message until that claim settles; later calls re-check those claims.
-- KEYS: [streamKey, completedKey, failedKey, scheduledKey]
-- ARGS: [maxLen, timestamp]
-- Returns {trimmed, unread}: the number of trimmed entries and the number of
-- (entry, subscription) pairs dropped before that subscription read them.
redis.register_function('glidemq_trimBroadcast', function(keys, args)
  local streamKey = keys[1]
  local maxLen = tonumber(args[1]) or 0
  local timestamp = tonumber(args[2]) or 0
  local prefix = string.sub(streamKey, 1, #streamKey - 6)
  local heldKey = prefix .. 'bcast-held'
  local excess = redis.call('XLEN', streamKey) - maxLen
  local held = redis.call('ZRANGE', heldKey, 0, 99)
  if excess <= 0 and #held == 0 then return {0, 0} end
  local groups, lastDelivered = streamGroupNames(streamKey)
  local trimmed = 0
  local unread = 0
  local candidates = {}
  if excess > 0 then
    -- Bounded per call; each publish trims again, so a backlog converges.
    local batch = math.min(excess, 1000)
    local entries = redis.call('XRANGE', streamKey, '-', '+', 'COUNT', batch + 1)
    local last = math.min(batch, #entries)
    if #entries > batch then
      redis.call('XTRIM', streamKey, 'MINID', entries[batch + 1][1])
    else
      redis.call('XTRIM', streamKey, 'MAXLEN', maxLen)
    end
    trimmed = last
    for i = 1, last do
      local entryId = entries[i][1]
      local fields = entries[i][2]
      for g = 1, #groups do
        if streamIdGreater(entryId, lastDelivered[groups[g]] or '0-0') then unread = unread + 1 end
      end
      local jobId = nil
      for j = 1, #fields, 2 do
        if fields[j] == 'jobId' then
          jobId = fields[j + 1]
          break
        end
      end
      if jobId and redis.call('EXISTS', prefix .. 'job:' .. jobId) == 1 then
        if entryPendingInAnyGroup(streamKey, groups, entryId) then
          redis.call('HINCRBY', prefix .. 'job:' .. jobId, 'bcastHeld', 1)
          redis.call('ZADD', heldKey, timestamp, entryId .. '|' .. jobId)
        else
          candidates[#candidates + 1] = jobId
        end
      end
    end
  end
  -- Re-check claims held by earlier trims. A claim that is still pending
  -- moves to the back so a stuck one does not block the rest.
  for i = 1, #held do
    local member = held[i]
    local sep = string.find(member, '|', 1, true)
    local entryId = string.sub(member, 1, sep - 1)
    local jobId = string.sub(member, sep + 1)
    if entryPendingInAnyGroup(streamKey, groups, entryId) then
      redis.call('ZADD', heldKey, timestamp, member)
    else
      redis.call('ZREM', heldKey, member)
      local jobKey = prefix .. 'job:' .. jobId
      if redis.call('EXISTS', jobKey) == 1 then
        if redis.call('HINCRBY', jobKey, 'bcastHeld', -1) <= 0 then redis.call('HDEL', jobKey, 'bcastHeld') end
        candidates[#candidates + 1] = jobId
      end
    end
  end
  local legacyIndex = nil
  local function legacyRetries()
    if not legacyIndex then legacyIndex = legacyRetryIndex(streamKey) end
    return legacyIndex
  end
  for i = 1, #candidates do
    deleteTrimmedBroadcastJob(prefix, streamKey, keys, groups, candidates[i], legacyRetries)
  end
  return {trimmed, unread}
end)

redis.register_function('glidemq_removeJob', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local completedKey = keys[4]
  local failedKey = keys[5]
  local eventsKey = keys[6]
  local logKey = keys[7]
  local jobId = args[1]
  local exists = redis.call('EXISTS', jobKey)
  if exists == 0 then
    return 0
  end
  local state = redis.call('HGET', jobKey, 'state')
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local groupKey = redis.call('HGET', jobKey, 'groupKey')
  if groupKey and groupKey ~= '' then
    if state == 'active' then
      releaseGroupSlotAndPromote(jobKey, jobId, 0)
    else
      if state == 'group-waiting' then
        redis.call('ZREM', prefix .. 'groupq:' .. groupKey, jobId)
      end
      closeOrderingHoleAndPromote(jobKey, jobId, 0)
    end
  end
  -- DECR list-active if the job was active and list-sourced (LIFO or priority-list)
  local activeListClaim = false
  if state == 'active' then
    local src = redis.call('HMGET', jobKey, 'listSourced', 'lifo', 'priority')
    activeListClaim = isListSourced(src[1], src[2], src[3])
    if activeListClaim then
      decrListActive(prefix .. 'list-active', jobId)
    end
  end
  redis.call('ZREM', scheduledKey, jobId)
  redis.call('ZREM', completedKey, jobId)
  redis.call('ZREM', failedKey, jobId)
  -- Derive list keys from the job key so the pre-108 seven-key call shape
  -- remains valid during rolling upgrades.
  local removedLifo = redis.call('LREM', prefix .. 'lifo', 0, jobId)
  local removedPriority = redis.call('LREM', prefix .. 'priority', 0, jobId)
  markOrderingDone(jobKey, jobId)
  -- An active stream job also has a PEL entry. Clear it so stalled recovery
  -- cannot redispatch the removed job.
  if (state == 'waiting' or (state == 'active' and not activeListClaim)) and removedLifo == 0 and removedPriority == 0 then
    local cursor = '-'
    local found = false
    while not found do
      local entries = redis.call('XRANGE', streamKey, cursor, '+', 'COUNT', 1000)
      if #entries == 0 then break end
      for i = 1, #entries do
        local entryId = entries[i][1]
        local fields = entries[i][2]
        for j = 1, #fields, 2 do
          if fields[j] == 'jobId' and fields[j + 1] == jobId then
            -- A stream entry can be pending in the default worker group or in
            -- multiple BroadcastWorker subscription groups. Job.remove() does
            -- not carry a consumer-group identity, so clear this entry from
            -- every group before deleting it from the stream.
            local groupsOk, groups = pcall(redis.call, 'XINFO', 'GROUPS', streamKey)
            if groupsOk and type(groups) == 'table' then
              for gi = 1, #groups do
                local groupInfo = groups[gi]
                if type(groupInfo) == 'table' then
                  for gf = 1, #groupInfo, 2 do
                    if groupInfo[gf] == 'name' and groupInfo[gf + 1] then
                      redis.call('XACK', streamKey, groupInfo[gf + 1], entryId)
                      break
                    end
                  end
                end
              end
            end
            redis.call('XDEL', streamKey, entryId)
            found = true
            break
          end
        end
        if found then break end
      end
      if not found then
        local lastId = entries[#entries][1]
        local dashPos = lastId:find('-')
        cursor = lastId:sub(1, dashPos) .. tostring(tonumber(lastId:sub(dashPos + 1)) + 1)
      end
    end
  end
  local parentsKey = prefix .. 'parents:' .. jobId
  -- A removed child counts as resolved for its parents. Completed children
  -- were already counted, and the depdone marker keeps this idempotent.
  local parentNotifications = {}
  if state ~= 'completed' then
    parentNotifications = resolveRemovedChildParents(prefix, jobId, eventsKey, readChildParents(prefix, jobKey, jobId))
  end
  -- Clean up deps and DAG parents SETs, per-job streaming channel, and signals.
  -- Job hash + log can be MB-sized; parents/jstream/signals carry per-step
  -- data. Use UNLINK so the server reclaims memory off the main thread.
  local jstreamKey = prefix .. 'jstream:' .. jobId
  local signalsKey = prefix .. 'signals:' .. jobId
  local suspendedKey = prefix .. 'suspended'
  redis.call('UNLINK', parentsKey, prefix .. 'deps:' .. jobId, jstreamKey, signalsKey, jobKey, logKey)
  redis.call('ZREM', suspendedKey, jobId)
  emitEvent(eventsKey, 'removed', jobId, nil)
  -- Cross-queue parents cannot be updated here (different slot). The member
  -- stays in xq-pending until the caller or the scheduler delivers it.
  if #parentNotifications > 0 then return cjson.encode(parentNotifications) end
  return 1
end)

redis.register_function('glidemq_clean', function(keys, args)
  local setKey = keys[1]
  local eventsKey = keys[2]
  local idKey = keys[3]
  local cutoff = tonumber(args[1])
  local limit = tonumber(args[2])
  if not limit or limit <= 0 then return {} end
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local ids = redis.call('ZRANGEBYSCORE', setKey, '-inf', string.format('%.0f', cutoff), 'LIMIT', 0, limit)
  if #ids == 0 then
    return {}
  end
  for i = 1, #ids do
    redis.call('UNLINK', prefix .. 'job:' .. ids[i], prefix .. 'log:' .. ids[i], prefix .. 'deps:' .. ids[i], prefix .. 'parents:' .. ids[i], prefix .. 'jstream:' .. ids[i], prefix .. 'signals:' .. ids[i])
  end
  for i = 1, #ids, 1000 do
    redis.call('ZREM', setKey, unpack(ids, i, math.min(i + 999, #ids)))
  end
  emitEvent(eventsKey, 'cleaned', tostring(#ids), nil)
  return ids
end)

redis.register_function('glidemq_revoke', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local failedKey = keys[4]
  local eventsKey = keys[5]
  local jobId = args[1]
  local timestamp = tonumber(args[2])
  local group = args[3]
  local exists = redis.call('EXISTS', jobKey)
  if exists == 0 then
    return 'not_found'
  end
  redis.call('HSET', jobKey, 'revoked', '1')
  local state = redis.call('HGET', jobKey, 'state')
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  if state == 'group-waiting' then
    local gk = redis.call('HGET', jobKey, 'groupKey')
    if gk and gk ~= '' then
      local waitListKey = prefix .. 'groupq:' .. gk
      redis.call('ZREM', waitListKey, jobId)
    end
    markOrderingDone(jobKey, jobId)
    closeOrderingHoleAndPromote(jobKey, jobId, timestamp)
    redis.call('ZADD', failedKey, timestamp, jobId)
    redis.call('HSET', jobKey,
      'state', 'failed',
      'failedReason', 'revoked',
      'finishedOn', tostring(timestamp)
    )
    emitEvent(eventsKey, 'revoked', jobId, nil)
    return 'revoked'
  end
  if state == 'waiting' or state == 'delayed' or state == 'prioritized' then
    redis.call('ZREM', scheduledKey, jobId)
    local removedLifo = redis.call('LREM', prefix .. 'lifo', 0, jobId)
    local removedPriority = redis.call('LREM', prefix .. 'priority', 0, jobId)
    if state == 'waiting' and removedLifo == 0 and removedPriority == 0 then
      local cursor = '-'
      local found = false
      while not found do
        local entries = redis.call('XRANGE', streamKey, cursor, '+', 'COUNT', 1000)
        if #entries == 0 then break end
        for i = 1, #entries do
          local entryId = entries[i][1]
          local fields = entries[i][2]
          for j = 1, #fields, 2 do
            if fields[j] == 'jobId' and fields[j+1] == jobId then
              if entryId ~= '' then redis.call('XACK', streamKey, group, entryId) end
              if entryId ~= '' then redis.call('XDEL', streamKey, entryId) end
              found = true
              break
            end
          end
          if found then break end
        end
        if not found then
          local lastId = entries[#entries][1]
          local dashPos = lastId:find('-')
          cursor = lastId:sub(1, dashPos) .. tostring(tonumber(lastId:sub(dashPos + 1)) + 1)
        end
      end
    end
    redis.call('ZADD', failedKey, timestamp, jobId)
    redis.call('HSET', jobKey,
      'state', 'failed',
      'failedReason', 'revoked',
      'finishedOn', tostring(timestamp)
    )
    markOrderingDone(jobKey, jobId)
    closeOrderingHoleAndPromote(jobKey, jobId, timestamp)
    emitEvent(eventsKey, 'revoked', jobId, nil)
    return 'revoked'
  end
  emitEvent(eventsKey, 'revoked', jobId, nil)
  return 'flagged'
end)

-- Detach a waiting job from the priority list, the LIFO list or the stream.
-- Returns 'priority', 'lifo', 'stream', or nil when it is in none of them
-- (a worker popped it and has not activated it yet).
local function detachWaitingJob(prefix, streamKey, group, jobId)
  if redis.call('LREM', prefix .. 'priority', 0, jobId) > 0 then return 'priority' end
  if redis.call('LREM', prefix .. 'lifo', 0, jobId) > 0 then return 'lifo' end
  local cursor = '-'
  while true do
    local entries = redis.call('XRANGE', streamKey, cursor, '+', 'COUNT', 1000)
    if #entries == 0 then return nil end
    for i = 1, #entries do
      local entryId = entries[i][1]
      local fields = entries[i][2]
      for j = 1, #fields, 2 do
        if fields[j] == 'jobId' and fields[j + 1] == jobId then
          pcall(redis.call, 'XACK', streamKey, group, entryId)
          redis.call('XDEL', streamKey, entryId)
          return 'stream'
        end
      end
    end
    cursor = '(' .. entries[#entries][1]
  end
end

redis.register_function('glidemq_changePriority', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobId = args[1]
  local newPriority = tonumber(args[2])
  if newPriority == nil or newPriority ~= newPriority or newPriority < 0 or newPriority > MAX_PRIORITY
    or newPriority ~= math.floor(newPriority) then
    return 'error:invalid_priority'
  end
  local group = args[3]
  local exists = redis.call('EXISTS', jobKey)
  if exists == 0 then
    return 'error:not_found'
  end
  local state = redis.call('HGET', jobKey, 'state')
  if state == 'waiting' then
    local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
    if newPriority == 0 then
      -- Only a job in the priority list is ordered by priority. Move it to
      -- where an unprioritized job waits (LIFO list or stream).
      if redis.call('LREM', prefix .. 'priority', 0, jobId) > 0 then
        if redis.call('HGET', jobKey, 'lifo') == '1' then
          redis.call('RPUSH', prefix .. 'lifo', jobId)
        else
          xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
        end
      elseif (tonumber(redis.call('HGET', jobKey, 'priority')) or 0) == 0 then
        return 'no_op'
      end
      redis.call('HSET', jobKey, 'priority', '0')
      emitEvent(eventsKey, 'priority-changed', jobId, {'priority', '0'})
      return 'ok'
    end
    if not detachWaitingJob(prefix, streamKey, group, jobId) then
      return 'error:not_in_stream'
    end
    redis.call('ZADD', scheduledKey, string.format('%.0f', newPriority * PRIORITY_SHIFT), jobId)
    redis.call('HSET', jobKey, 'state', 'prioritized', 'priority', tostring(newPriority))
    emitEvent(eventsKey, 'priority-changed', jobId, {'priority', tostring(newPriority)})
    return 'ok'
  elseif state == 'prioritized' then
    if newPriority == 0 then
      redis.call('ZREM', scheduledKey, jobId)
      xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
      redis.call('HSET', jobKey, 'state', 'waiting', 'priority', '0')
    else
      redis.call('ZADD', scheduledKey, string.format('%.0f', newPriority * PRIORITY_SHIFT), jobId)
      redis.call('HSET', jobKey, 'priority', tostring(newPriority))
    end
    emitEvent(eventsKey, 'priority-changed', jobId, {'priority', tostring(newPriority)})
    return 'ok'
  elseif state == 'delayed' then
    local rawScore = redis.call('ZSCORE', scheduledKey, jobId)
    if rawScore == false then
      return 'error:not_in_scheduled'
    end
    local oldScore = tonumber(rawScore) or 0
    local oldTimestamp = oldScore % PRIORITY_SHIFT
    local newScore = newPriority * PRIORITY_SHIFT + oldTimestamp
    redis.call('ZREM', scheduledKey, jobId)
    redis.call('ZADD', scheduledKey, string.format('%.0f', newScore), jobId)
    redis.call('HSET', jobKey, 'priority', tostring(newPriority))
    emitEvent(eventsKey, 'priority-changed', jobId, {'priority', tostring(newPriority)})
    return 'ok'
  else
    return 'error:invalid_state'
  end
end)

redis.register_function('glidemq_changeDelay', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobId = args[1]
  local newDelay = tonumber(args[2])
  if newDelay == nil or newDelay < 0 then
    return 'error:invalid_delay'
  end
  local now = tonumber(args[3])
  local group = args[4]
  local exists = redis.call('EXISTS', jobKey)
  if exists == 0 then
    return 'error:not_found'
  end
  local state = redis.call('HGET', jobKey, 'state')
  if state == 'delayed' then
    if newDelay == 0 then
      local rawScore = redis.call('ZSCORE', scheduledKey, jobId)
      if rawScore == false then
        return 'error:not_in_scheduled'
      end
      local oldScore = tonumber(rawScore) or 0
      local priority = math.floor(oldScore / PRIORITY_SHIFT)
      if priority > 0 then
        redis.call('ZADD', scheduledKey, 'XX', string.format('%.0f', priority * PRIORITY_SHIFT), jobId)
        redis.call('HSET', jobKey, 'state', 'prioritized', 'delay', '0')
      else
        redis.call('ZREM', scheduledKey, jobId)
        xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
        redis.call('HSET', jobKey, 'state', 'waiting', 'delay', '0')
      end
    else
      local rawScore = redis.call('ZSCORE', scheduledKey, jobId)
      if rawScore == false then
        return 'error:not_in_scheduled'
      end
      local oldScore = tonumber(rawScore) or 0
      local priority = math.floor(oldScore / PRIORITY_SHIFT)
      local newScore = priority * PRIORITY_SHIFT + (now + newDelay)
      redis.call('ZADD', scheduledKey, 'XX', string.format('%.0f', newScore), jobId)
      redis.call('HSET', jobKey, 'delay', tostring(newDelay))
    end
    emitEvent(eventsKey, 'delay-changed', jobId, {'delay', tostring(newDelay)})
    return 'ok'
  elseif state == 'waiting' then
    if newDelay == 0 then
      return 'no_op'
    end
    local priority = tonumber(redis.call('HGET', jobKey, 'priority')) or 0
    local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
    if not detachWaitingJob(prefix, streamKey, group, jobId) then
      return 'error:not_in_stream'
    end
    local newScore = priority * PRIORITY_SHIFT + (now + newDelay)
    redis.call('ZADD', scheduledKey, string.format('%.0f', newScore), jobId)
    redis.call('HSET', jobKey, 'state', 'delayed', 'delay', tostring(newDelay))
    emitEvent(eventsKey, 'delay-changed', jobId, {'delay', tostring(newDelay)})
    return 'ok'
  elseif state == 'prioritized' then
    if newDelay == 0 then
      return 'no_op'
    end
    local rawScore = redis.call('ZSCORE', scheduledKey, jobId)
    if rawScore == false then
      return 'error:not_in_scheduled'
    end
    local oldScore = tonumber(rawScore) or 0
    local priority = math.floor(oldScore / PRIORITY_SHIFT)
    local newScore = priority * PRIORITY_SHIFT + (now + newDelay)
    redis.call('ZADD', scheduledKey, 'XX', string.format('%.0f', newScore), jobId)
    redis.call('HSET', jobKey, 'state', 'delayed', 'delay', tostring(newDelay))
    emitEvent(eventsKey, 'delay-changed', jobId, {'delay', tostring(newDelay)})
    return 'ok'
  else
    return 'error:invalid_state'
  end
end)

redis.register_function('glidemq_promoteJob', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobId = args[1]
  local exists = redis.call('EXISTS', jobKey)
  if exists == 0 then
    return 'error:not_found'
  end
  local state = redis.call('HGET', jobKey, 'state')
  if state ~= 'delayed' then
    return 'error:not_delayed'
  end
  redis.call('ZREM', scheduledKey, jobId)
  local jobPriority = tonumber(redis.call('HGET', jobKey, 'priority')) or 0
  local jobLifo = redis.call('HGET', jobKey, 'lifo')
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  if jobLifo == '1' then
    redis.call('RPUSH', prefix .. 'lifo', jobId)
  elseif jobPriority > 0 then
    redis.call('LPUSH', prefix .. 'priority', jobId)
  else
    xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
  end
  redis.call('HSET', jobKey, 'state', 'waiting', 'delay', '0')
  emitEvent(eventsKey, 'promoted', jobId, nil)
  return 'ok'
end)

redis.register_function('glidemq_moveActiveToDelayed', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local scheduledKey = keys[3]
  local eventsKey = keys[4]
  local jobId = args[1]
  local entryId = args[2]
  local now = tonumber(args[3]) or 0
  local delayedUntil = tonumber(args[4]) or now
  local group = args[5]
  local nextData = args[6]
  local broadcastMode = args[7] or '0'

  if redis.call('EXISTS', jobKey) == 0 then
    return 'error:not_found'
  end

  local state = redis.call('HGET', jobKey, 'state')
  if state ~= 'active' then
    return 'error:not_active'
  end

  if delayedUntil < now then
    delayedUntil = now
  end

  local priority = tonumber(redis.call('HGET', jobKey, 'priority')) or 0
  local delay = delayedUntil - now
  local score = priority * PRIORITY_SHIFT + delayedUntil

  pcall(redis.call, 'XACK', streamKey, group, entryId)
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  redis.call('ZADD', scheduledKey, string.format('%.0f', score), jobId)
  if nextData and nextData ~= '' then
    redis.call('HSET', jobKey, 'data', nextData, 'state', 'delayed', 'delay', tostring(delay))
  else
    redis.call('HSET', jobKey, 'state', 'delayed', 'delay', tostring(delay))
  end
  if entryId == '' then decrListActive(string.sub(jobKey, 1, #jobKey - #('job:' .. jobId)) .. 'list-active', jobId) end
  -- Only release group slot if this is NOT an ordering-key step-job.
  -- Ordering-key jobs hold the slot until full completion to preserve per-key order.
  local jobOrdSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  if jobOrdSeq > 0 then
    redis.call('HSET', jobKey, 'retainedSlot', '1')
  else
    releaseGroupSlotAndPromote(jobKey, jobId, now, nil)
  end
  emitEvent(eventsKey, 'delay-changed', jobId, {'delay', tostring(delay)})
  return 'ok'
end)

redis.register_function('glidemq_moveToWaitingChildren', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local eventsKey = keys[3]
  local jobId = args[1]
  local entryId = args[2]
  local group = args[3]
  local now = tonumber(args[4]) or 0
  local broadcastMode = args[5] or '0'

  local state = redis.call('HGET', jobKey, 'state')
  if not state then
    return 'error:not_found'
  end
  if state ~= 'active' then
    return 'error:not_active'
  end

  pcall(redis.call, 'XACK', streamKey, group, entryId)
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  redis.call('HSET', jobKey, 'state', 'waiting-children')

  local wcOrdSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  if wcOrdSeq > 0 then
    redis.call('HSET', jobKey, 'retainedSlot', '1')
  else
    releaseGroupSlotAndPromote(jobKey, jobId, now)
  end

  -- Race condition check: children may have already completed before this call
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local depsKey = prefix .. 'deps:' .. jobId
  -- An older producer registers with a plain SADD, which cannot count a
  -- completion that arrived before it.
  countEarlyDeps(depsKey, jobKey)
  local totalDeps = redis.call('SCARD', depsKey)
  local depsCompleted = tonumber(redis.call('HGET', jobKey, 'depsCompleted')) or 0
  -- totalDeps == 0 is already complete: do not park with no children to wait on.
  if depsCompleted >= totalDeps then
    redis.call('HSET', jobKey, 'state', 'waiting')
    xaddJob(streamKey, jobId, redis.call('HGET', jobKey, 'name'))
    if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end
    return 'completed'
  end

  if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end
  emitEvent(eventsKey, 'waiting-children', jobId, nil)
  return 'ok'
end)

redis.register_function('glidemq_rateLimitGroup', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local jobId = args[1]
  local entryId = args[2]
  local group = args[3]
  local duration = tonumber(args[4]) or 0
  local timestamp = tonumber(args[5]) or 0
  local broadcastMode = args[6] or '0'
  local currentJob = args[7] or 'requeue'
  local requeuePosition = args[8] or 'front'
  local extend = args[9] or 'max'

  local state = redis.call('HGET', jobKey, 'state')
  if state ~= 'active' then return 'error:not_active' end

  local groupKey = redis.call('HGET', jobKey, 'groupKey')
  if not groupKey or groupKey == '' then return 'error:no_group' end

  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  local groupHashKey = groupHashKey(prefix, groupKey)
  migrateLegacyReturningSlots(prefix, groupKey)
  local waitListKey = prefix .. 'groupq:' .. groupKey
  local rateLimitedKey = prefix .. 'ratelimited'
  local eventsKey = prefix .. 'events'

  if entryId ~= '' then pcall(redis.call, 'XACK', streamKey, group, entryId) end
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end
  if entryId == '' then decrListActive(prefix .. 'list-active', jobId) end

  local orderingSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  local keepSlot = (currentJob == 'requeue' and orderingSeq > 0)

  if not keepSlot then
    redis.call('HDEL', jobKey, 'retainedSlot')
    redis.call('ZREM', returningSlotsKey(prefix, groupKey), jobId)
    local active = tonumber(redis.call('HGET', groupHashKey, 'active')) or 0
    if active > 0 then redis.call('HSET', groupHashKey, 'active', tostring(active - 1)) end
  end

  if currentJob == 'requeue' then
    local score
    if requeuePosition == 'front' then
      score = orderingSeq > 0 and orderingSeq or 0
    else
      local lastEntry = redis.call('ZRANGE', waitListKey, -1, -1, 'WITHSCORES')
      if lastEntry and #lastEntry >= 2 then
        score = tonumber(lastEntry[2]) + 1
      else
        score = orderingSeq > 0 and orderingSeq or (tonumber(jobId) or 0)
      end
    end
    redis.call('ZADD', waitListKey, score, jobId)
    redis.call('HSET', jobKey, 'state', 'group-waiting')
    if keepSlot then
      redis.call('HSET', jobKey, 'retainedSlot', '1')
      redis.call('ZADD', returningSlotsKey(prefix, groupKey), orderingSeq, jobId)
    else
      redis.call('HDEL', jobKey, 'retainedSlot')
      redis.call('ZREM', returningSlotsKey(prefix, groupKey), jobId)
    end
  else
    redis.call('ZADD', prefix .. 'failed', timestamp, jobId)
    local processedOn = tonumber(redis.call('HGET', jobKey, 'processedOn')) or timestamp
    redis.call('HSET', jobKey, 'state', 'failed', 'failedReason', 'group rate limited', 'finishedOn', tostring(timestamp), 'processedOn', tostring(processedOn))
    advanceRepeatAfterComplete(jobKey, prefix, timestamp)
    emitEvent(eventsKey, 'failed', jobId, {'failedReason', 'group rate limited'})
    local metricsKey = prefix .. 'metrics:failed'
    recordMetrics(metricsKey, timestamp, timestamp - processedOn)
    markOrderingDone(jobKey, jobId)
    -- Do not promote while the group pause has not been recorded yet.
    -- Successors stay in groupq until promoteRateLimited after resumeAt.
  end

  local resumeAt = timestamp + duration
  if extend == 'max' then
    local existing = tonumber(redis.call('ZSCORE', rateLimitedKey, groupKey))
    if existing and existing > resumeAt then resumeAt = existing end
  end
  redis.call('ZADD', rateLimitedKey, resumeAt, groupKey)

  emitEvent(eventsKey, 'group-rate-limited', jobId, {
    'groupKey', groupKey, 'duration', tostring(duration), 'resumeAt', tostring(resumeAt)
  })
  return tostring(resumeAt)
end)

redis.register_function('glidemq_rateLimitGroupExternal', function(keys, args)
  local rateLimitedKey = keys[1]
  local eventsKey = keys[2]
  local groupKey = args[1]
  local duration = tonumber(args[2]) or 0
  local timestamp = tonumber(args[3]) or 0
  local extend = args[4] or 'max'

  local resumeAt = timestamp + duration
  if extend == 'max' then
    local existing = tonumber(redis.call('ZSCORE', rateLimitedKey, groupKey))
    if existing and existing > resumeAt then resumeAt = existing end
  end
  redis.call('ZADD', rateLimitedKey, resumeAt, groupKey)

  emitEvent(eventsKey, 'group-rate-limited', '', {
    'groupKey', groupKey, 'duration', tostring(duration), 'resumeAt', tostring(resumeAt)
  })
  return resumeAt
end)

redis.register_function('glidemq_searchByName', function(keys, args)
  local stateKey = keys[1]
  local stateType = args[1]
  local nameFilter = args[2]
  local limit = tonumber(args[3]) or 100
  local prefix = args[4]
  local matched = {}
  if stateType == 'zset' then
    local members = redis.call('ZRANGE', stateKey, 0, -1)
    for i = 1, #members do
      if #matched >= limit then break end
      local jobId = members[i]
      local jobKey = prefix .. 'job:' .. jobId
      local name = redis.call('HGET', jobKey, 'name')
      if name == nameFilter then
        matched[#matched + 1] = jobId
      end
    end
  elseif stateType == 'stream' then
    local cursor = '-'
    while #matched < limit do
      local entries = redis.call('XRANGE', stateKey, cursor, '+', 'COUNT', 1000)
      if #entries == 0 then break end
      for i = 1, #entries do
        if #matched >= limit then break end
        local fields = entries[i][2]
        local jobId = nil
        for j = 1, #fields, 2 do
          if fields[j] == 'jobId' then
            jobId = fields[j + 1]
            break
          end
        end
        if jobId then
          local jobKey = prefix .. 'job:' .. jobId
          local name = redis.call('HGET', jobKey, 'name')
          if name == nameFilter then
            matched[#matched + 1] = jobId
          end
        end
      end
      local lastId = entries[#entries][1]
      local dashPos = lastId:find('-')
      cursor = lastId:sub(1, dashPos) .. tostring(tonumber(lastId:sub(dashPos + 1)) + 1)
    end
  end
  return matched
end)

redis.register_function('glidemq_drain', function(keys, args)
  local streamKey = keys[1]
  local scheduledKey = keys[2]
  local eventsKey = keys[3]
  local idKey = keys[4]
  local lifoKey = keys[5]
  local priorityKey = keys[6]
  local drainDelayed = args[1] == '1'
  local group = args[2]
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local removed = 0
  -- Drained ordered jobs never run. Close each sequence hole (and release a
  -- retained slot) so successors are not blocked. Parked successors are
  -- promoted once after the drain, so they are not drained in this call.
  local drainedGroups = {}
  local function closeDrainedOrdering(jobId)
    local jobKey = prefix .. 'job:' .. jobId
    local gk = redis.call('HGET', jobKey, 'groupKey')
    if not gk or gk == '' then return end
    markOrderingDone(jobKey, jobId)
    closeOrderingHole(jobKey, jobId, 0)
    drainedGroups[gk] = true
  end

  -- Build set of active entry IDs from PEL via paginated XPENDING
  local activeSet = {}
  local ok, pending = pcall(redis.call, 'XPENDING', streamKey, group, '-', '+', '10000')
  if ok and pending and #pending > 0 then
    for i = 1, #pending do
      activeSet[pending[i][1]] = true
    end
    -- Page through remaining PEL entries if there were exactly 10000
    while #pending == 10000 do
      local lastId = pending[#pending][1]
      local dashPos = lastId:find('-')
      local seq = tonumber(lastId:sub(dashPos + 1))
      local nextStart = lastId:sub(1, dashPos) .. tostring(seq + 1)
      ok, pending = pcall(redis.call, 'XPENDING', streamKey, group, nextStart, '+', '10000')
      if ok and pending and #pending > 0 then
        for i = 1, #pending do
          activeSet[pending[i][1]] = true
        end
      else
        break
      end
    end
  end

  -- Paginated XRANGE to avoid loading entire stream into memory
  local cursor = '-'
  while true do
    local entries = redis.call('XRANGE', streamKey, cursor, '+', 'COUNT', 1000)
    if #entries == 0 then break end

    local toDelete = {}
    for i = 1, #entries do
      local entryId = entries[i][1]
      if not activeSet[entryId] then
        toDelete[#toDelete + 1] = entryId
        local fields = entries[i][2]
        for j = 1, #fields, 2 do
          if fields[j] == 'jobId' and fields[j + 1] ~= '' then
            local jobId = fields[j + 1]
            closeDrainedOrdering(jobId)
            redis.call('UNLINK', prefix .. 'job:' .. jobId, prefix .. 'log:' .. jobId, prefix .. 'deps:' .. jobId, prefix .. 'jstream:' .. jobId, prefix .. 'signals:' .. jobId)
            removed = removed + 1
            break
          end
        end
      end
    end
    if #toDelete > 0 then
      for i = 1, #toDelete, 1000 do
        redis.call('XDEL', streamKey, unpack(toDelete, i, math.min(i + 999, #toDelete)))
      end
    end

    -- Advance cursor past the last entry
    local lastId = entries[#entries][1]
    local dashPos = lastId:find('-')
    local seq = tonumber(lastId:sub(dashPos + 1))
    cursor = lastId:sub(1, dashPos) .. tostring(seq + 1)
  end

  -- Optionally drain delayed/scheduled jobs
  if drainDelayed then
    local offset = 0
    while true do
      local scheduled = redis.call('ZRANGE', scheduledKey, offset, offset + 999)
      if #scheduled == 0 then break end
      local batch = {}
      for j = 1, #scheduled do
        local jobId = scheduled[j]
        closeDrainedOrdering(jobId)
        batch[#batch + 1] = prefix .. 'job:' .. jobId
        batch[#batch + 1] = prefix .. 'log:' .. jobId
        batch[#batch + 1] = prefix .. 'deps:' .. jobId
        batch[#batch + 1] = prefix .. 'jstream:' .. jobId
        batch[#batch + 1] = prefix .. 'signals:' .. jobId
      end
      redis.call('UNLINK', unpack(batch))
      removed = removed + #scheduled
      offset = offset + 1000
    end
    redis.call('UNLINK', scheduledKey)
  end

  -- Drain LIFO list: get all waiting job IDs, delete their hashes, then delete the list
  if lifoKey and lifoKey ~= '' then
    local lifoIds = redis.call('LRANGE', lifoKey, 0, -1)
    for i = 1, #lifoIds do
      local jobId = lifoIds[i]
      closeDrainedOrdering(jobId)
      redis.call('UNLINK', prefix .. 'job:' .. jobId, prefix .. 'log:' .. jobId, prefix .. 'deps:' .. jobId, prefix .. 'jstream:' .. jobId, prefix .. 'signals:' .. jobId)
      removed = removed + 1
    end
    redis.call('UNLINK', lifoKey)
  end

  -- Drain priority list: get all waiting job IDs, delete their hashes, then delete the list
  if priorityKey and priorityKey ~= '' then
    local priorityIds = redis.call('LRANGE', priorityKey, 0, -1)
    for i = 1, #priorityIds do
      local jobId = priorityIds[i]
      closeDrainedOrdering(jobId)
      redis.call('UNLINK', prefix .. 'job:' .. jobId, prefix .. 'log:' .. jobId, prefix .. 'deps:' .. jobId, prefix .. 'jstream:' .. jobId, prefix .. 'signals:' .. jobId)
      removed = removed + 1
    end
    redis.call('UNLINK', priorityKey)
  end

  if next(drainedGroups) then
    local now = redisNowMs()
    for gk in pairs(drainedGroups) do
      local resumeAt = tonumber(redis.call('ZSCORE', prefix .. 'ratelimited', gk)) or 0
      if resumeAt <= now then
        releaseGroupSlotAndPromote(prefix .. 'job:', '', now, gk, true)
      end
    end
  end

  if removed > 0 then
    emitEvent(eventsKey, 'drained', tostring(removed), nil)
  end
  return removed
end)

-- Move one failed job to scheduled for a fresh run.
local function retryFailedJob(prefix, jobKey, jobId, scheduledKey, timestamp)
  local vals = redis.call('HMGET', jobKey, 'priority', 'orderingSeq', 'orderingKey', 'groupKey', 'opts')
  local priority = tonumber(vals[1]) or 0
  local fields = {'state', 'delayed', 'attemptsMade', '0', 'failedReason', '', 'finishedOn', ''}
  -- Re-arm the TTL from the retry time. The old expireAt would fail an
  -- expired job again before it could run.
  local ttl = extractTtlFromOpts(vals[5])
  if ttl > 0 then
    fields[#fields + 1] = 'expireAt'
    fields[#fields + 1] = tostring(timestamp + ttl)
  else
    redis.call('HDEL', jobKey, 'expireAt')
  end
  -- A terminal ordered job already closed its sequence and released its group
  -- slot. With the old sequence, activation would treat it as a returning job
  -- that holds a slot: it would skip the concurrency gate and never take the
  -- slot its completion releases. A fresh sequence gates it like a new job.
  local orderingSeq = tonumber(vals[2]) or 0
  local orderingKey = vals[3]
  if not orderingKey or orderingKey == '' then orderingKey = vals[4] end
  if orderingSeq > 0 and orderingKey and orderingKey ~= '' then
    local newSeq = redis.call('HINCRBY', prefix .. 'ordering', orderingKey, 1)
    fields[#fields + 1] = 'orderingSeq'
    fields[#fields + 1] = tostring(newSeq)
  end
  redis.call('HDEL', jobKey, 'retainedSlot')
  redis.call('ZADD', scheduledKey, priority * PRIORITY_SHIFT + timestamp, jobId)
  redis.call('HSET', jobKey, unpack(fields))
end

redis.register_function('glidemq_retryJobs', function(keys, args)
  local failedKey = keys[1]
  local scheduledKey = keys[2]
  local eventsKey = keys[3]
  local idKey = keys[4]
  local count = tonumber(args[1]) or 0
  local timestamp = tonumber(args[2])
  if not timestamp then return redis.error_reply('ERR invalid timestamp') end
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local retried = 0

  while true do
    if count > 0 and retried >= count then break end
    local batchSize = 1000
    if count > 0 then
      batchSize = math.min(1000, count - retried)
    end
    local ids = redis.call('ZRANGE', failedKey, 0, batchSize - 1)
    if #ids == 0 then break end
    redis.call('ZREM', failedKey, unpack(ids))
    for i = 1, #ids do
      local jobId = ids[i]
      local jobKey = prefix .. 'job:' .. jobId
      if redis.call('EXISTS', jobKey) == 1 then
        retryFailedJob(prefix, jobKey, jobId, scheduledKey, timestamp)
        retried = retried + 1
      end
    end
  end
  if retried > 0 then
    emitEvent(eventsKey, 'retried', tostring(retried), nil)
  end
  return retried
end)

-- Retry one failed job. KEYS: [jobKey, failedKey, scheduledKey]
-- ARGS: [jobId, timestamp]. Returns 'ok', 'error:not_found' or 'error:not_failed'.
redis.register_function('glidemq_retryJob', function(keys, args)
  local jobKey = keys[1]
  local failedKey = keys[2]
  local scheduledKey = keys[3]
  local jobId = args[1]
  local timestamp = tonumber(args[2])
  if not timestamp then return redis.error_reply('ERR invalid timestamp') end
  assert(string.sub(jobKey, -(4 + #jobId)) == 'job:' .. jobId, 'unexpected key format: ' .. jobKey)
  local state = redis.call('HGET', jobKey, 'state')
  if not state then return 'error:not_found' end
  if state ~= 'failed' then return 'error:not_failed' end
  local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
  redis.call('ZREM', failedKey, jobId)
  retryFailedJob(prefix, jobKey, jobId, scheduledKey, timestamp)
  return 'ok'
end)

-- Write fields on an existing job hash without recreating a removed job.
-- KEYS: [jobKey, eventsKey]
-- ARGS: [jobId, eventType ('' for none), eventData, field1, value1, ...]
-- Returns 1 when written, 0 when the job does not exist.
redis.register_function('glidemq_updateJobFields', function(keys, args)
  local jobKey = keys[1]
  local jobId = args[1]
  assert(string.sub(jobKey, -(4 + #jobId)) == 'job:' .. jobId, 'unexpected key format: ' .. jobKey)
  if redis.call('EXISTS', jobKey) == 0 then return 0 end
  if #args >= 5 then
    redis.call('HSET', jobKey, unpack(args, 4))
  end
  local eventType = args[2] or ''
  if eventType ~= '' then
    emitEvent(keys[2], eventType, jobId, {'data', args[3] or ''})
  end
  return 1
end)

-- Count parked early completions of parents whose child registration came
-- through a plain SADD (producer on a library before 126) and release a
-- parent that is complete. Bounded: at most `max` parents per call.
-- KEYS: [idKey]  ARGS: [max]  Reply: number of parents released.
redis.register_function('glidemq_healEarlyDeps', function(keys, args)
  local idKey = keys[1]
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local indexKey = prefix .. 'deps-early'
  local max = tonumber(args[1]) or 100
  local metaKey = prefix .. 'meta'
  if redis.call('EXISTS', indexKey) == 0 then
    redis.call('HDEL', metaKey, 'healEarlyCursor')
    return 0
  end
  -- Continue from the previous page so an index larger than one page is
  -- fully visited across ticks (like stalledCursor for XAUTOCLAIM).
  local startCursor = redis.call('HGET', metaKey, 'healEarlyCursor') or '0'
  local scan = redis.call('SSCAN', indexKey, startCursor, 'COUNT', max)
  redis.call('HSET', metaKey, 'healEarlyCursor', scan[1])
  local parents = scan[2]
  local released = 0
  for i = 1, #parents do
    local parentId = parents[i]
    local parentJobKey = prefix .. 'job:' .. parentId
    if redis.call('EXISTS', parentJobKey) == 0 then
      redis.call('SREM', indexKey, parentId)
    else
      local depsKey = prefix .. 'deps:' .. parentId
      if countEarlyDeps(depsKey, parentJobKey) then
        local before = redis.call('HGET', parentJobKey, 'state')
        releaseParentIfReady(depsKey, parentJobKey, prefix .. 'stream', prefix .. 'events', parentId)
        if before == 'waiting-children' and redis.call('HGET', parentJobKey, 'state') == 'waiting' then
          released = released + 1
        end
      end
      if (tonumber(redis.call('HGET', parentJobKey, 'depsEarly')) or 0) <= 0 then
        redis.call('SREM', indexKey, parentId)
      end
    end
  end
  return released
end)

-- Drop members of list-active-ids that are no longer list claims and return how many
-- claims remain. A claim that never started stays: glidemq_reclaimStalledListJobs needs
-- it to return the job to its list.
local function pruneListActiveIds(prefix, idsKey)
  local members = redis.call('SMEMBERS', idsKey)
  local live = 0
  for i = 1, #members do
    local jobKey = prefix .. 'job:' .. members[i]
    if isActiveListClaim(jobKey) or isUnstartedListClaim(jobKey) then
      live = live + 1
    else
      redis.call('SREM', idsKey, members[i])
    end
  end
  return live
end

-- Correct drift of the list-active counter: upward after worker crashes between a
-- list claim and its release, downward after a claim was released twice. With the seed marker present and the set at
-- least as large as the counter, the set is trusted and no SCAN runs. A
-- mismatch (marker missing, or claims made by an older library missing from
-- the set) re-seeds the set from a SCAN that resumes from a cursor kept in
-- meta (listActiveScanCursor), so a large keyspace completes over several
-- ticks; found claims accumulate in list-active-ids:seed and are merged when
-- the scan wraps. Only a complete view corrects the counter.
-- KEYS: [idKey]  ARGS: [maxIter?, count?] (SCAN pages per call, keys per page)
-- Returns the drift removed from the counter, negative when it was too low (0 while a
-- re-seed is incomplete).
redis.register_function('glidemq_healListActive', function(keys, args)
  local idKey = keys[1]
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local listActiveKey = prefix .. 'list-active'
  local idsKey = listActiveIdsKey(listActiveKey)
  local metaKey = prefix .. 'meta'
  local maxIter = tonumber(args[1]) or 500
  local count = tonumber(args[2]) or 100
  local counter = tonumber(redis.call('GET', listActiveKey)) or 0
  if counter <= 0 and redis.call('SCARD', idsKey) == 0 then
    if counter < 0 then redis.call('SET', listActiveKey, '0') end
    return 0
  end
  local live
  if redis.call('HGET', metaKey, 'listActiveIds') == '1' and redis.call('SCARD', idsKey) >= counter then
    live = pruneListActiveIds(prefix, idsKey)
  else
    local seedKey = idsKey .. ':seed'
    local startCursor = redis.call('HGET', metaKey, 'listActiveScanCursor') or '0'
    local ids, complete, nextCursor = scanActiveListIds(prefix, maxIter, count, startCursor)
    for i = 1, #ids, 1000 do
      redis.call('SADD', seedKey, unpack(ids, i, math.min(i + 999, #ids)))
    end
    if not complete then
      redis.call('HSET', metaKey, 'listActiveScanCursor', nextCursor)
      -- An abandoned partial seed (queue emptied mid-scan) must not linger.
      redis.call('PEXPIRE', seedKey, 3600000)
      return 0
    end
    local seeded = redis.call('SMEMBERS', seedKey)
    for i = 1, #seeded, 1000 do
      redis.call('SADD', idsKey, unpack(seeded, i, math.min(i + 999, #seeded)))
    end
    redis.call('DEL', seedKey)
    redis.call('HDEL', metaKey, 'listActiveScanCursor')
    live = pruneListActiveIds(prefix, idsKey)
    redis.call('HSET', metaKey, 'listActiveIds', '1')
  end
  local drift = counter - live
  if drift ~= 0 then
    redis.call('DECRBY', listActiveKey, drift)
  end
  return drift
end)

-- List active list-sourced jobIds (state='active' AND isListSourced), see
-- activeListIds. Stream-backed active jobs are in the consumer group PEL
-- (XPENDING) and listed separately. A bounded SCAN on a very large keyspace
-- may return a partial result.
-- KEYS: [idKey]
-- ARGS: [start, end] (inclusive 0-indexed bounds; end < 0 means unbounded)
-- Returns: array of jobId strings.
redis.register_function('glidemq_getActiveListJobIds', function(keys, args)
  local idKey = keys[1]
  local prefix = string.sub(idKey, 1, #idKey - 2)
  local startIdx = tonumber(args[1]) or 0
  local endIdx = tonumber(args[2])
  if endIdx == nil then endIdx = -1 end
  local ids = activeListIds(prefix, 1000, 500)
  if endIdx >= 0 then
    local lastIdx = endIdx + 1
    if lastIdx > #ids then lastIdx = #ids end
    if startIdx + 1 > lastIdx then return {} end
    local sliced = {}
    for i = startIdx + 1, lastIdx do
      sliced[#sliced + 1] = ids[i]
    end
    return sliced
  end
  if startIdx > 0 then
    local sliced = {}
    for i = startIdx + 1, #ids do
      sliced[#sliced + 1] = ids[i]
    end
    return sliced
  end
  return ids
end)

redis.register_function('glidemq_popLists', function(keys, args)
  local priorityKey = keys[1]
  local lifoKey = keys[2]
  local count = tonumber(args[1]) or 1
  -- priorityKey is prefix .. 'priority'; strip that suffix for the queue prefix.
  local prefix = string.sub(priorityKey, 1, #priorityKey - 8)
  if isQueuePaused(prefix) then
    return {}
  end
  local results = {}
  for i = 1, count do
    local id = redis.call('RPOP', priorityKey)
    if not id then break end
    results[#results + 1] = id
  end
  if #results > 0 then
    return results
  end
  for i = 1, count do
    local id = redis.call('RPOP', lifoKey)
    if not id then break end
    results[#results + 1] = id
  end
  return results
end)

-- Reservation-aware list pop added after glidemq_popLists was deployed.
-- Keep the legacy function's no-reservation behavior for old workers and old
-- libraries; new workers call this function and fall back when unavailable.
redis.register_function('glidemq_popListsReserve', function(keys, args)
  local priorityKey = keys[1]
  local lifoKey = keys[2]
  local listActiveKey = keys[3]
  local count = tonumber(args[1]) or 1
  -- priorityKey is prefix .. 'priority'; preserve Queue.pause semantics in
  -- the reservation-aware path just as the legacy pop function does.
  local prefix = string.sub(priorityKey, 1, #priorityKey - 8)
  if isQueuePaused(prefix) then
    return {}
  end
  local results = {}
  for i = 1, count do
    local id = redis.call('RPOP', priorityKey)
    if not id then break end
    results[#results + 1] = id
  end
  if #results == 0 then
    for i = 1, count do
      local id = redis.call('RPOP', lifoKey)
      if not id then break end
      results[#results + 1] = id
    end
  end
  if #results > 0 and listActiveKey and listActiveKey ~= '' then
    incrListActive(listActiveKey, results)
  end
  return results
end)

redis.register_function('glidemq_suspend', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local eventsKey = keys[3]
  local suspendedKey = keys[4]
  local jobId = args[1]
  local entryId = args[2]
  local group = args[3]
  local now = tonumber(args[4]) or 0
  local reason = args[5] or ''
  local timeout = tonumber(args[6]) or 0
  local broadcastMode = args[7] or '0'

  local state = redis.call('HGET', jobKey, 'state')
  if not state then return 'error:not_found' end
  if state ~= 'active' then return 'error:not_active' end

  pcall(redis.call, 'XACK', streamKey, group, entryId)
  if entryId ~= '' and broadcastMode ~= '1' then redis.call('XDEL', streamKey, entryId) end

  local fields = {'state', 'suspended', 'suspendedAt', tostring(now)}
  if reason ~= '' then
    fields[#fields + 1] = 'suspendReason'
    fields[#fields + 1] = reason
  end
  if timeout > 0 then
    fields[#fields + 1] = 'suspendTimeout'
    fields[#fields + 1] = tostring(timeout)
  end
  redis.call('HSET', jobKey, unpack(fields))

  local deadline = timeout > 0 and (now + timeout) or 9999999999999
  redis.call('ZADD', suspendedKey, deadline, jobId)

  local ordSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
  if ordSeq > 0 then
    redis.call('HSET', jobKey, 'retainedSlot', '1')
  else
    releaseGroupSlotAndPromote(jobKey, jobId, now)
  end

  if entryId == '' then
    local prefix = string.sub(jobKey, 1, #jobKey - #('job:' .. jobId))
    decrListActive(prefix .. 'list-active', jobId)
  end

  emitEvent(eventsKey, 'suspended', jobId, nil)
  return 'ok'
end)

redis.register_function('glidemq_signal', function(keys, args)
  local jobKey = keys[1]
  local streamKey = keys[2]
  local eventsKey = keys[3]
  local suspendedKey = keys[4]
  local signalsKey = keys[5]
  local jobId = args[1]
  local signalName = args[2]
  local signalData = args[3] or ''
  local now = tonumber(args[4]) or 0

  local state = redis.call('HGET', jobKey, 'state')
  if not state or state ~= 'suspended' then return 'not_suspended' end

  local signalJson = cjson.encode({name = signalName, data = signalData, receivedAt = now})
  redis.call('RPUSH', signalsKey, signalJson)

  local rawSignals = redis.call('LRANGE', signalsKey, 0, -1)
  local signalsArr = {}
  for i, s in ipairs(rawSignals) do signalsArr[i] = cjson.decode(s) end
  redis.call('HSET', jobKey, 'signals', cjson.encode(signalsArr))

  redis.call('HSET', jobKey, 'state', 'waiting')
  redis.call('ZREM', suspendedKey, jobId)

  local jobName = redis.call('HGET', jobKey, 'name') or ''
  xaddJob(streamKey, jobId, jobName)

  emitEvent(eventsKey, 'resumed', jobId, {'signal', signalName})
  return 'ok'
end)

redis.register_function('glidemq_sweepSuspended', function(keys, args)
  local suspendedKey = keys[1]
  local eventsKey = keys[2]
  local failedKey = keys[3]
  local metricsKey = keys[4]
  local now = tonumber(args[1]) or 0
  local keyPrefix = args[2] or ''

  local expired = redis.call('ZRANGEBYSCORE', suspendedKey, '0', string.format('%.0f', now), 'LIMIT', 0, 100)
  if not expired or #expired == 0 then return 0 end

  local count = 0
  for _, jobId in ipairs(expired) do
    local id = tostring(jobId)
    local jobKey = keyPrefix .. 'job:' .. id
    local jState = redis.call('HGET', jobKey, 'state')
    if jState == 'suspended' then
      local processedOn = tonumber(redis.call('HGET', jobKey, 'processedOn')) or now
      local ordKey = redis.call('HGET', jobKey, 'orderingKey')
      local ordSeq = tonumber(redis.call('HGET', jobKey, 'orderingSeq')) or 0
      local grpKey = redis.call('HGET', jobKey, 'groupKey')
      redis.call('ZADD', failedKey, now, id)
      redis.call('HSET', jobKey,
        'state', 'failed',
        'failedReason', 'Suspend timeout exceeded',
        'finishedOn', tostring(now),
        'processedOn', tostring(now)
      )
      advanceRepeatAfterComplete(jobKey, keyPrefix, now)
      markOrderingDone(jobKey, id, ordKey, ordSeq)
      -- Only release the group slot for ordered jobs. Non-ordered jobs already
      -- released their slot in glidemq_suspend; releasing again would double-
      -- decrement the group's active counter.
      if ordSeq > 0 then
        releaseGroupSlotAndPromote(jobKey, id, now, grpKey)
      end
      emitEvent(eventsKey, 'failed', id, {'failedReason', 'Suspend timeout exceeded'})
      recordMetrics(metricsKey, now, now - processedOn)
      count = count + 1
    end
    redis.call('ZREM', suspendedKey, id)
  end
  return count
end)

-- True when the charged usage of a budget hash is over any of its limits:
-- weighted total tokens, total cost, or a per-category token/cost cap.
local function budgetLimitsExceeded(budgetKey, maxTokensJson, maxCostsJson)
  local maxTotalTokens = tonumber(redis.call('HGET', budgetKey, 'maxTotalTokens')) or 0
  local usedTokens = tonumber(redis.call('HGET', budgetKey, 'usedTokens')) or 0
  if maxTotalTokens > 0 and usedTokens > maxTotalTokens then return true end

  local maxTotalCost = tonumber(redis.call('HGET', budgetKey, 'maxTotalCost')) or 0
  local usedCost = tonumber(redis.call('HGET', budgetKey, 'usedCost')) or 0
  if maxTotalCost > 0 and usedCost > maxTotalCost then return true end

  local ok3, maxTokens = pcall(cjson.decode, maxTokensJson)
  if ok3 and type(maxTokens) == 'table' then
    for cat, limit in pairs(maxTokens) do
      local used = tonumber(redis.call('HGET', budgetKey, 'usedTokens:' .. cat)) or 0
      if tonumber(limit) and tonumber(limit) > 0 and used > tonumber(limit) then return true end
    end
  end

  local ok4, maxCosts = pcall(cjson.decode, maxCostsJson)
  if ok4 and type(maxCosts) == 'table' then
    for cat, limit in pairs(maxCosts) do
      local used = tonumber(redis.call('HGET', budgetKey, 'usedCost:' .. cat)) or 0
      if tonumber(limit) and tonumber(limit) > 0 and used > tonumber(limit) then return true end
    end
  end
  return false
end

redis.register_function('glidemq_checkBudget', function(keys, args)
  local budgetKey = keys[1]
  local exists = redis.call('EXISTS', budgetKey)
  if exists == 0 then return 'no_budget' end
  local exceeded = redis.call('HGET', budgetKey, 'exceeded')
  if exceeded == '1' then return 'exceeded' end
  return 'ok'
end)

redis.register_function('glidemq_recordUsageAndCheckBudget', function(keys, args)
  local budgetKey = keys[1]
  local tokensJson = args[1]
  local costsJson = args[2]
  local weightedTotal = tonumber(args[3]) or 0
  local totalCost = tonumber(args[4]) or 0
  local maxTokensJson = args[5]
  local maxCostsJson = args[6]

  local exists = redis.call('EXISTS', budgetKey)
  if exists == 0 then return 'no_budget' end

  -- Increment weighted total and total cost
  if weightedTotal > 0 then redis.call('HINCRBYFLOAT', budgetKey, 'usedTokens', weightedTotal) end
  if totalCost > 0 then redis.call('HINCRBYFLOAT', budgetKey, 'usedCost', totalCost) end

  -- Increment per-category token counters
  local ok1, tokens = pcall(cjson.decode, tokensJson)
  if ok1 and type(tokens) == 'table' then
    for cat, val in pairs(tokens) do
      if tonumber(val) and tonumber(val) > 0 then
        redis.call('HINCRBYFLOAT', budgetKey, 'usedTokens:' .. cat, val)
      end
    end
  end

  -- Increment per-category cost counters
  local ok2, costs = pcall(cjson.decode, costsJson)
  if ok2 and type(costs) == 'table' then
    for cat, val in pairs(costs) do
      if tonumber(val) and tonumber(val) > 0 then
        redis.call('HINCRBYFLOAT', budgetKey, 'usedCost:' .. cat, val)
      end
    end
  end

  if budgetLimitsExceeded(budgetKey, maxTokensJson, maxCostsJson) then
    redis.call('HSET', budgetKey, 'exceeded', '1')
    return 'exceeded'
  end
  return 'ok'
end)

-- Raise or lower the limits of a flow budget and re-evaluate its exceeded
-- flag against the usage already charged.
-- KEYS: [budgetKey]
-- ARGS: [field1, value1, field2, value2, ...]; an empty value deletes the field.
-- Returns 'no_budget', 'exceeded' or 'ok'.
redis.register_function('glidemq_updateFlowBudget', function(keys, args)
  local budgetKey = keys[1]
  if redis.call('EXISTS', budgetKey) == 0 then return 'no_budget' end
  for i = 1, #args - 1, 2 do
    if args[i + 1] == '' then
      redis.call('HDEL', budgetKey, args[i])
    else
      redis.call('HSET', budgetKey, args[i], args[i + 1])
    end
  end
  local limits = redis.call('HMGET', budgetKey, 'maxTokens', 'maxCosts')
  if budgetLimitsExceeded(budgetKey, limits[1] or '{}', limits[2] or '{}') then
    redis.call('HSET', budgetKey, 'exceeded', '1')
    return 'exceeded'
  end
  redis.call('HDEL', budgetKey, 'exceeded')
  return 'ok'
end)
