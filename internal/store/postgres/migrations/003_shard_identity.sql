-- Which shard this database is. A broker whose DSN order or shard count
-- disagrees refuses to start rather than misroute jobs (docs/design/sharding.md).
-- An unsharded DB records 0 of 1, so it can't be reused as one shard of several
-- (no resharding). At most one row: the primary key is a constant.
create table shard_identity (
  singleton  boolean primary key default true check (singleton),
  shard      int not null check (shard >= 0),
  shards     int not null check (shards between 1 and 256 and shard < shards),
  claimed_at timestamptz not null default now()
);
