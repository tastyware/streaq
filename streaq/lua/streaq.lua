#!lua name=streaq

redis.register_function('create_groups', function(keys, argv)
  for _, stream in ipairs(keys) do
    local ok, groups = pcall(redis.call, 'xinfo', 'groups', stream)
    if not ok or #groups == 0 then
      redis.call('xgroup', 'create', stream, argv[1], '0', 'mkstream')
    end
  end
end)

local function next_deadline(queue_key, rank)
  rank = rank or 0
  return tonumber(redis.call('zrange', queue_key, rank, rank, 'withscores')[2])
end

local function schedule_task(queue_key, schedule_key, task_id, score, update_only)
  local earliest = next_deadline(queue_key)
  if update_only == '1' then
    -- aborting must not insert a task into a queue it isn't in
    if redis.call('zadd', queue_key, 'xx', 'ch', score, task_id) == 0 then return end
  else
    redis.call('zadd', queue_key, score, task_id)
  end
  if not earliest or tonumber(score) < earliest then
    redis.call('xadd', schedule_key, '*', 'timestamp', score)
  end
end

redis.register_function('schedule_task', function(keys, argv)
  schedule_task(keys[1], keys[2], argv[1], argv[2], argv[3])
end)

redis.register_function('publish_delayed_tasks', function(keys, argv)
  local queue_key = keys[1]
  local stream_key = keys[2]

  local current_time = argv[1]

  local tids = redis.call('zrange', queue_key, '-inf', current_time, 'byscore', 'limit', 0, 1000, 'withscores')
  if #tids > 0 then
    -- remove only this batch
    redis.call('zremrangebyrank', queue_key, 0, #tids / 2 - 1)
    -- add ready tasks to live queue, using scheduled fire time as enqueue_time
    for j = 1, #tids, 2 do
      redis.call('xadd', stream_key, '*', 'task_id', tids[j], 'enqueue_time', tids[j + 1])
    end
  end
  return next_deadline(queue_key)
end)

redis.register_function('publish_task', function(keys, argv)
  local stream_key = keys[1]
  local queue_key = keys[2]
  local task_key = keys[3]
  local results_key = keys[4]
  local schedule_key = keys[5]

  local task_id = argv[1]
  local task_data = argv[2]
  local score = argv[3]
  local expire = argv[4]
  local current_time = argv[5]

  -- idempotency if result exists
  if redis.call('exists', results_key) == 1 then return end
  -- idempotency if payload exists
  local res
  if expire ~= '0' then
    res = redis.call('set', task_key, task_data, 'nx', 'px', expire)
  else
    res = redis.call('set', task_key, task_data, 'nx')
  end
  if not res then return end
  -- delayed queue
  if score ~= '0' then
    schedule_task(queue_key, schedule_key, task_id, score)
  -- live queue
  else
    redis.call('xadd', stream_key, '*', 'task_id', task_id, 'enqueue_time', current_time)
  end
end)

redis.register_function('stage_task', function(keys, argv)
  local task_key = keys[1]
  local results_key = keys[2]
  local depends_set = keys[3]

  local task_id = argv[1]
  local task_data = argv[2]

  -- idempotency if result exists
  if redis.call('exists', results_key) == 1 then return end
  -- idempotency if payload exists
  if redis.call('set', task_key, task_data, 'nx') then
    redis.call('sadd', depends_set, task_id)
  end
end)

redis.register_function('read_streams', function(keys, argv)
  local group_name = argv[1]
  local consumer_name = argv[2]
  local count = tonumber(argv[3])
  local idle = argv[4]

  local entries = {}

  for _, stream in ipairs(keys) do
    local entry_table = {}
    -- first, check for idle messages to reclaim
    local reclaimed = redis.call('xautoclaim', stream, group_name, consumer_name, idle, '0-0', 'count', count)[2]
    -- output format should match XREADGROUP
    if #reclaimed > 0 then
      for j = 1, #reclaimed do entry_table[j] = reclaimed[j] end
      count = count - #reclaimed
    end
    -- next, check for new messages
    if count > 0 then
      local res = redis.call('xreadgroup', 'group', group_name, consumer_name, 'count', count, 'streams', stream, '>')
      local read = res and res[1][2]
      if read then
        -- this is the table we just created
        local len = #entry_table
        for j = 1, #read do entry_table[len + j] = read[j] end
        count = count - #read
      end
    end

    if #entry_table > 0 then
      table.insert(entries, { stream, entry_table })
    end
    if count <= 0 then break end
  end

  return entries
end)

redis.register_function('claim_task', function(keys, argv)
  local stream_key = keys[1]
  local running_set = keys[2]
  local retry_key = keys[3]

  local group_name = argv[1]
  local consumer = argv[2]
  local message_id = argv[3]
  local task_id = argv[4]

  if #redis.call('xpending', stream_key, group_name, message_id, message_id, 1, consumer) > 0 then
    redis.call('xclaim', stream_key, group_name, consumer, 0, message_id, 'justid')
    redis.call('sadd', running_set, task_id)
    return redis.call('incr', retry_key)
  end
end)

redis.register_function('fetch_cron_jobs', function(keys, argv)
  local cron_key = keys[1]
  local registry_key = keys[2]

  local current_time = argv[1]

  local ready = redis.call('zrange', cron_key, '-inf', current_time, 'byscore', 'limit', 0, 1000)
  local tabs = {}
  if #ready > 0 then
    tabs = redis.call('hmget', registry_key, unpack(ready))
  end
  -- The first job outside this batch may already be due.
  return {next_deadline(cron_key, #ready) or false, ready, tabs}
end)

redis.register_function('schedule_cron_job', function(keys, argv)
  local cron_key = keys[1]
  local queue_key = keys[2]
  local data_key = keys[3]
  local task_key = keys[4]
  local schedule_key = keys[5]

  local task_id = argv[1]
  local score = argv[2]
  local member = argv[3]
  local expire = argv[4]

  -- check if another worker already handled this
  if redis.call('zadd', cron_key, 'xx', 'gt', 'ch', score, member) ~= 0 then
    schedule_task(queue_key, schedule_key, task_id, score)
    redis.call('copy', data_key, task_key)
    if expire ~= '0' then
      redis.call('pexpire', task_key, expire)
    end
  end
end)

redis.register_function('requeue_task', function(keys, argv)
  local dead_key = keys[1]
  local stream_key = keys[2]
  local task_key = keys[3]
  local previous_key = keys[4]
  local results_key = keys[5]
  local retry_key = keys[6]
  local results_set = keys[7]

  local task_id = argv[1]
  local current_time = argv[2]

  if redis.call('exists', task_key) == 0 then return 0 end
  if redis.call('zrem', dead_key, task_id) == 0 then return 0 end
  redis.call('del', results_key, retry_key)
  redis.call('zrem', results_set, task_id)
  -- don't let the payload expire while it waits in the queue
  redis.call('persist', task_key)
  redis.call('persist', previous_key)
  redis.call('xadd', stream_key, '*', 'task_id', task_id, 'enqueue_time', current_time)
  return 1
end)

-- fail a child that's waiting on a task that can't trigger it
local function release_child(depends_set, stream_key, child_id, current_time)
  if redis.call('srem', depends_set, child_id) == 1 then
    redis.call('xadd', stream_key, '*', 'task_id', child_id, 'enqueue_time', current_time, 'success', 0)
  end
end

redis.register_function('release_child', function(keys, argv)
  release_child(keys[1], keys[2], argv[1], argv[2])
end)

redis.register_function('purge_task', function(keys, argv)
  local dead_key = keys[1]
  local stream_key = keys[2]
  local depends_set = keys[3]

  local task_id = argv[1]
  local child_id = argv[2]
  local current_time = argv[3]

  if redis.call('zrem', dead_key, task_id) == 0 then return 0 end
  -- a parked task holds back its child, so fail it now
  release_child(depends_set, stream_key, child_id, current_time)
  return 1
end)
