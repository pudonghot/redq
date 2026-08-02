package lua

const RetryTask = `
local payload_key = KEYS[1]
local delay_key = KEYS[2]
local stream_key = KEYS[3]
local task_id = ARGV[1]
local next_run_at = ARGV[2]
local payload = ARGV[3]
local group = ARGV[4]
local consumer = ARGV[5]
local message_id = ARGV[6]
local delete_stream = tonumber(ARGV[7])

local pending = redis.call("XPENDING", stream_key, group, message_id, message_id, 1)
if #pending == 0 or pending[1][2] ~= consumer then
	return 0
end

redis.call("HSET", payload_key, task_id, payload)
redis.call("ZADD", delay_key, next_run_at, task_id)
local acked = redis.call("XACK", stream_key, group, message_id)
if acked == 1 and delete_stream == 1 then
	redis.call("XDEL", stream_key, message_id)
end
return acked
`

const AckTask = `
local payload_key = KEYS[1]
local stream_key = KEYS[2]
local task_id = ARGV[1]
local group = ARGV[2]
local consumer = ARGV[3]
local message_id = ARGV[4]
local delete_payload = tonumber(ARGV[5])
local delete_stream = tonumber(ARGV[6])

local pending = redis.call("XPENDING", stream_key, group, message_id, message_id, 1)
if #pending == 0 or pending[1][2] ~= consumer then
	return 0
end

local acked = redis.call("XACK", stream_key, group, message_id)
if acked == 1 and delete_payload == 1 then
	redis.call("HDEL", payload_key, task_id)
end
if acked == 1 and delete_stream == 1 then
	redis.call("XDEL", stream_key, message_id)
end
return acked
`

const AckAndDeletePayload = AckTask

const MoveToDLQ = `
local payload_key = KEYS[1]
local dlq_key = KEYS[2]
local stream_key = KEYS[3]
local task_id = ARGV[1]
local payload = ARGV[2]
local group = ARGV[3]
local consumer = ARGV[4]
local message_id = ARGV[5]
local error_message = ARGV[6]
local failed_at = ARGV[7]
local delete_stream = tonumber(ARGV[8])

local pending = redis.call("XPENDING", stream_key, group, message_id, message_id, 1)
if #pending == 0 or pending[1][2] ~= consumer then
	return 0
end

redis.call("HSET", payload_key, task_id, payload)
redis.call(
	"XADD",
	dlq_key,
	"*",
	"task_id",
	task_id,
	"error",
	error_message,
	"failed_at_unix_milli",
	failed_at
)
local acked = redis.call("XACK", stream_key, group, message_id)
if acked == 1 and delete_stream == 1 then
	redis.call("XDEL", stream_key, message_id)
end
return acked
`

const MoveMissingPayloadToDLQ = `
local dlq_key = KEYS[1]
local stream_key = KEYS[2]
local task_id = ARGV[1]
local queue = ARGV[2]
local shard = ARGV[3]
local group = ARGV[4]
local consumer = ARGV[5]
local message_id = ARGV[6]
local error_message = ARGV[7]
local failed_at = ARGV[8]
local delete_stream = tonumber(ARGV[9])

local pending = redis.call("XPENDING", stream_key, group, message_id, message_id, 1)
if #pending == 0 or pending[1][2] ~= consumer then
	return 0
end

redis.call(
	"XADD",
	dlq_key,
	"*",
	"task_id",
	task_id,
	"queue",
	queue,
	"shard",
	shard,
	"error",
	error_message,
	"failed_at_unix_milli",
	failed_at,
	"missing_payload",
	"1"
)
local acked = redis.call("XACK", stream_key, group, message_id)
if acked == 1 and delete_stream == 1 then
	redis.call("XDEL", stream_key, message_id)
end
return acked
`

const ReplayDLQTask = `
local payload_key = KEYS[1]
local delay_key = KEYS[2]
local dlq_key = KEYS[3]
local task_id = ARGV[1]
local run_at = ARGV[2]
local payload = ARGV[3]
local dlq_message_id = ARGV[4]

if redis.call("XDEL", dlq_key, dlq_message_id) == 0 then
	return 0
end

redis.call("HSET", payload_key, task_id, payload)
redis.call("ZADD", delay_key, run_at, task_id)
return 1
`
