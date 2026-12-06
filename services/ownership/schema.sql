CREATE SCHEMA IF NOT EXISTS chronorank_ownership;
CREATE TABLE IF NOT EXISTS chronorank_ownership.scopes (
    scope text COLLATE "C" PRIMARY KEY,
    active_epoch bigint NOT NULL DEFAULT 0,
    cut jsonb NOT NULL DEFAULT '{}'
);
ALTER TABLE chronorank_ownership.scopes ADD COLUMN IF NOT EXISTS certified_offsets jsonb NOT NULL DEFAULT '{}';
CREATE TABLE IF NOT EXISTS chronorank_ownership.epochs (
    scope text COLLATE "C" REFERENCES chronorank_ownership.scopes,
    epoch bigint NOT NULL CHECK (epoch > 0),
    topic text NOT NULL,
    owners text[] NOT NULL,
    PRIMARY KEY(scope,epoch)
);
-- Progress belongs to a process incarnation. A matching live, ready registry
-- lease is required so dead processes cannot approve a migration.
CREATE TABLE IF NOT EXISTS chronorank_ownership.progress (
    scope text COLLATE "C" NOT NULL,
    epoch bigint NOT NULL,
    shard_id text COLLATE "C" NOT NULL,
    replica_id text COLLATE "C" NOT NULL,
    instance_id text COLLATE "C" NOT NULL,
    offsets jsonb NOT NULL,
    PRIMARY KEY(scope,epoch,shard_id,replica_id,instance_id),
    FOREIGN KEY(scope,epoch) REFERENCES chronorank_ownership.epochs
);
