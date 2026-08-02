package lua

const ClaimLease = `
local lease_key = KEYS[1]
local owner = ARGV[1]
local ttl_ms = ARGV[2]

if redis.call("SET", lease_key, owner, "NX", "PX", ttl_ms) then
	return 1
end

if redis.call("GET", lease_key) == owner then
	redis.call("PEXPIRE", lease_key, ttl_ms)
	return 1
end

return 0
`

const ReleaseLease = `
local lease_key = KEYS[1]
local owner = ARGV[1]

if redis.call("GET", lease_key) == owner then
	return redis.call("DEL", lease_key)
end

return 0
`

const MoveDueTasks = `
local delay_key = KEYS[1]
local stream_key = KEYS[2]
local now_ms = ARGV[1]
local batch_size = tonumber(ARGV[2])
local queue = ARGV[3]
local shard = ARGV[4]

local task_ids = redis.call("ZRANGEBYSCORE", delay_key, "-inf", now_ms, "LIMIT", 0, batch_size)
local moved = 0

for _, task_id in ipairs(task_ids) do
	if redis.call("ZREM", delay_key, task_id) == 1 then
		redis.call(
			"XADD",
			stream_key,
			"*",
			"task_id",
			task_id,
			"queue",
			queue,
			"shard",
			shard,
			"scheduled_at_unix_milli",
			now_ms
		)
		moved = moved + 1
	end
end

return moved
`
