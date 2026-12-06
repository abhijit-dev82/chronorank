-- One deployment uses one writable PostgreSQL database. Shard membership is
-- durable. Leases are replaceable rows identified by the stable replica ID.
CREATE SCHEMA IF NOT EXISTS chronorank_registry;
CREATE SEQUENCE IF NOT EXISTS chronorank_registry.revision_seq AS bigint;
CREATE TABLE IF NOT EXISTS chronorank_registry.scopes (
    scope text COLLATE "C" PRIMARY KEY,
    revision bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS chronorank_registry.shards (
    scope text COLLATE "C" REFERENCES chronorank_registry.scopes,
    shard_id text COLLATE "C",
    PRIMARY KEY (scope, shard_id)
);
CREATE TABLE IF NOT EXISTS chronorank_registry.replicas (
    scope text COLLATE "C",
    shard_id text COLLATE "C",
    replica_id text COLLATE "C",
    instance_id text COLLATE "C" NOT NULL,
    endpoint_key text COLLATE "C" NOT NULL,
    address text NOT NULL,
    use_tls boolean NOT NULL,
    ready boolean NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (scope, shard_id, replica_id),
    FOREIGN KEY (scope, shard_id) REFERENCES chronorank_registry.shards ON DELETE CASCADE,
    UNIQUE (scope, endpoint_key)
);
CREATE INDEX IF NOT EXISTS replica_expiry_idx ON chronorank_registry.replicas (scope, expires_at);

-- All gateway pods verify read vectors using this deployment's private key.
CREATE TABLE IF NOT EXISTS chronorank_registry.handle_signer (
    singleton boolean PRIMARY KEY CHECK (singleton),
    secret bytea NOT NULL CHECK (octet_length(secret) = 32)
);
