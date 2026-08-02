package lua

const EnqueueTask = `
local payload_key = KEYS[1]
local delay_key = KEYS[2]
local task_id = ARGV[1]
local run_at = ARGV[2]
local payload = ARGV[3]

if redis.call("HEXISTS", payload_key, task_id) == 1 then
	return 0
end

redis.call("HSET", payload_key, task_id, payload)
redis.call("ZADD", delay_key, run_at, task_id)
return 1
`
