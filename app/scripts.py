"""Lua scripts for every job state transition.

Redis runs a script atomically, so a job can never be half-moved, and two
workers can never claim the same job. Timestamps come from the Redis server
clock, which keeps leases correct even if container clocks drift.

Job keys are built inside some scripts, so this targets a single Redis
instance (or primary/replica), not Redis Cluster.
"""

_NOW = """
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
"""

# Rejects a worker whose lease was taken over by someone else.
_OWNED = """
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[2] then return false end
"""

# KEYS: job, ready, delayed, stats, queues, [idempotency]
# ARGV: id, queue, delay_ms, idempotency_ttl, job_prefix, field, value, ...
ENQUEUE = _NOW + """
if KEYS[6] then
  local existing = redis.call('GET', KEYS[6])
  if existing and redis.call('EXISTS', ARGV[5] .. existing) == 1 then
    return {existing, 0}
  end
  redis.call('SET', KEYS[6], ARGV[1], 'EX', ARGV[4])
end
local fields = {}
for i = 6, #ARGV do fields[#fields + 1] = ARGV[i] end
redis.call('HSET', KEYS[1], unpack(fields))
redis.call('HSET', KEYS[1], 'created_at', now)
local delay = tonumber(ARGV[3])
if delay > 0 then
  redis.call('HSET', KEYS[1], 'state', 'scheduled', 'run_at', now + delay)
  redis.call('ZADD', KEYS[3], now + delay, ARGV[1])
else
  redis.call('HSET', KEYS[1], 'state', 'pending')
  redis.call('LPUSH', KEYS[2], ARGV[1])
end
redis.call('SADD', KEYS[5], ARGV[2])
redis.call('HINCRBY', KEYS[4], 'enqueued', 1)
return {ARGV[1], 1}
"""

# KEYS: ready, processing    ARGV: job_prefix, lease_ms, limit, token, worker_id
CLAIM = _NOW + """
local limit = tonumber(ARGV[3])
if limit > 0 and redis.call('ZCARD', KEYS[2]) >= limit then return false end
while true do
  local id = redis.call('RPOP', KEYS[1])
  if not id then return false end
  local job = ARGV[1] .. id
  if redis.call('EXISTS', job) == 1 then
    redis.call('ZADD', KEYS[2], now + tonumber(ARGV[2]), id)
    redis.call('HINCRBY', job, 'attempts', 1)
    redis.call('HSET', job, 'state', 'running', 'token', ARGV[4],
               'worker', ARGV[5], 'started_at', now)
    return redis.call('HGETALL', job)
  end
end
"""

# KEYS: job, processing    ARGV: id, token, lease_ms
HEARTBEAT = _NOW + _OWNED + """
redis.call('ZADD', KEYS[2], 'XX', now + tonumber(ARGV[3]), ARGV[1])
return 1
"""

# KEYS: job, processing, stats    ARGV: id, token, result_json, ttl
COMPLETE = _NOW + _OWNED + """
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'state', 'succeeded', 'result', ARGV[3], 'finished_at', now)
redis.call('HDEL', KEYS[1], 'token', 'run_at')
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('HINCRBY', KEYS[3], 'succeeded', 1)
return 1
"""

# KEYS: job, processing, delayed, dead, stats
# ARGV: id, token, error, delay_ms, permanent, only_if_expired
FAIL = _NOW + _OWNED + """
if ARGV[6] == '1' then
  local deadline = redis.call('ZSCORE', KEYS[2], ARGV[1])
  if not deadline or tonumber(deadline) > now then return false end
end
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[1], 'last_error', ARGV[3])
redis.call('HDEL', KEYS[1], 'token')
redis.call('HINCRBY', KEYS[5], 'failed_attempts', 1)
local attempts = tonumber(redis.call('HGET', KEYS[1], 'attempts'))
local max_retries = tonumber(redis.call('HGET', KEYS[1], 'max_retries'))
if ARGV[5] == '1' or attempts > max_retries then
  redis.call('HSET', KEYS[1], 'state', 'dead', 'finished_at', now)
  redis.call('HDEL', KEYS[1], 'run_at')
  redis.call('ZADD', KEYS[4], now, ARGV[1])
  redis.call('HINCRBY', KEYS[5], 'dead_lettered', 1)
  return 'dead'
end
local run_at = now + tonumber(ARGV[4])
redis.call('HSET', KEYS[1], 'state', 'retrying', 'run_at', run_at)
redis.call('ZADD', KEYS[3], run_at, ARGV[1])
redis.call('HINCRBY', KEYS[5], 'retried', 1)
return 'retrying'
"""

# KEYS: delayed, ready    ARGV: job_prefix, batch_size
PROMOTE = _NOW + """
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[2])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local job = ARGV[1] .. id
  if redis.call('EXISTS', job) == 1 then
    redis.call('HSET', job, 'state', 'pending')
    redis.call('HDEL', job, 'run_at')
    redis.call('LPUSH', KEYS[2], id)
  end
end
return #ids
"""

# Hand a job back during shutdown without using up an attempt.
# KEYS: job, processing, ready    ARGV: id, token
RELEASE = _OWNED + """
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HINCRBY', KEYS[1], 'attempts', -1)
redis.call('HSET', KEYS[1], 'state', 'pending')
redis.call('HDEL', KEYS[1], 'token', 'worker', 'started_at')
redis.call('RPUSH', KEYS[3], ARGV[1])
return 1
"""

# KEYS: job, dead, ready    ARGV: id
RETRY_DEAD = """
if redis.call('ZREM', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], 'state', 'pending', 'attempts', 0)
redis.call('HDEL', KEYS[1], 'finished_at', 'last_error', 'worker', 'started_at')
redis.call('LPUSH', KEYS[3], ARGV[1])
return 1
"""

# KEYS: job, dead    ARGV: id
DELETE_DEAD = """
if redis.call('ZREM', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('DEL', KEYS[1])
return 1
"""

# KEYS: job, ready, delayed    ARGV: id, ttl
CANCEL = _NOW + """
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'pending' then
  redis.call('LREM', KEYS[2], 0, ARGV[1])
elseif state == 'scheduled' or state == 'retrying' then
  redis.call('ZREM', KEYS[3], ARGV[1])
else
  return 0
end
redis.call('HSET', KEYS[1], 'state', 'cancelled', 'finished_at', now)
redis.call('HDEL', KEYS[1], 'run_at')
redis.call('EXPIRE', KEYS[1], ARGV[2])
return 1
"""
