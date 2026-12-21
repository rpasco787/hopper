-- retention: lets the janitor delete completed/cancelled rows by age without a
-- seq scan. Global, not keyed on queue: jobs_dead_idx (queue, finished_at)
-- can't serve this, as the janitor never constrains queue.
create index jobs_retention_idx on jobs (finished_at)
  where state in ('completed', 'cancelled');
