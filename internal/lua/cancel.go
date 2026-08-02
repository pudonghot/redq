package lua

const CancelTask = `
local payload_key = KEYS[1]
local delay_key = KEYS[2]
local task_id = ARGV[1]

if redis.call("ZREM", delay_key, task_id) == 1 then
	redis.call("HDEL", payload_key, task_id)
	return 1
end

return 0
`
