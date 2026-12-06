# Versioned shard ownership

Managed scopes use one Kafka topic with a fixed partition count and a PostgreSQL registry. A manifest assigns every Kafka partition to one logical shard. Replica processes have separate identities and read the same source independently.

For a normalized ranking key, hash its UTF-8 bytes with SHA-256, interpret the first eight bytes as an unsigned big-endian integer, and take the remainder modulo the number of Kafka partitions. Go producers can call `manifest.Partition(key)` and send directly to that partition. Use identical key normalization on all producers. Kafka's default partitioner uses a different algorithm. Keys shared by multiple groups land on the same owner so both per-group and all-groups rankings are exact.

    Kafka topic for scope S, fixed partitions 0..3
       0,2 ── owner a ── replica a1 / a2 ── one local Top-K ──┐
       1,3 ── owner b ── replica b1 / b2 ── one local Top-K ──┴─ merged Top-K

Each worker restores the retained interval from SQL and follows every Kafka partition. It checks physical placement before adding a record to an owned group. A misplaced contribution fails recovery or consumption with the key and partition. Multiple shards can report the same source offsets while keeping disjoint score tables. With two contributions of 6 to key x, its owner ranks x at 12 before local truncation. Per-shard ingestion bandwidth and cold archive scan cost scale with the entire scope's input rate.

## Start a managed scope

1. Start a shared PostgreSQL gateway, initialize the flow archive, and create the scope's topic. Set `CHRONORANK_REGISTRY_DSN` for the gateway, control commands, archive validator, and workers. The worker and archive example also use `FLOWRANK_DSN` for the retained source rows.
2. Save a manifest as `epoch-1.json` and stage it. The array index is the physical Kafka partition number.

   ```json
   {"scope":"fabric","epoch":1,"topic":"fabric-flows","owners":["a","b","a","b"]}
   ```

   ```sh
   go -C services run ./cmd/rankownership -action stage -manifest "$PWD/epoch-1.json"
   ```

3. Start the archive process with `-mode archive -scope fabric -ownership-epoch 1 -topic fabric-flows`. For each worker use `-mode serve -scope fabric -ownership-epoch 1 -topic fabric-flows -shard-id a -replica-id a1` together with the existing `-registry`, `-advertise`, and listener flags. Give each live replica its own stable replica ID and reachable endpoint. Repeat for every logical shard. Keep the input topic uncompacted with contiguous offsets and retain archived rows for the full advertised time coverage.
4. Capture a common exclusive offset for every partition from the producer or broker. For example, `cut.json` could contain `{"0":100,"1":85,"2":120,"3":98}`. Each prospective owner must finish its SQL restore, catch up, publish a contiguous offset report, and hold a live ready lease. Workers report at startup and each minute publication. Activate the staged manifest:

   ```sh
   go -C services run ./cmd/rankownership -action activate -scope fabric -expected 0 -epoch 1 -cut "$PWD/cut.json"
   go -C services run ./cmd/rankownership -action show -scope fabric
   ```

5. A trusted producer can now register an event-time watermark and source offsets with `rankcut` for the managed gateway's `/v2` queries. Kafka high-water offsets alone establish ingestion progress. The producer separately establishes event-time completeness. Keep the archive available and retain all certified source rows through the publication's expiry.

## Move partitions or roll back

Stage a higher epoch with the same topic and partition count. Change the desired owner for each moved partition. Deploy the new epoch's replicas alongside the old ones using distinct replica IDs and addresses, including replicas for unchanged shard IDs. All of them replay the same retained topic. The archive validator can continue with its original epoch because the physical partition function stays fixed.

Activate with the current epoch in `-expected` and a complete barrier covering every source position already certified for the scope. PostgreSQL serializes certification and cutover. At least one ready replacement incarnation per required logical shard must have reached the barrier. The old owner can be down. If a replacement dies and its only sibling lags, activation fails and leaves the old epoch active. A successful switch requires new read certificates for the new epoch. The gateway rejects mixed epochs, retries same-cut replicas and counts one reply per owner.

After a switch, roll back by staging the prior mapping under a fresh epoch, warming its replicas and activating it at a new barrier. This keeps previous tokens and process incarnations fenced. Existing unmanaged deployments keep their original topic and routing configuration. Migrating a legacy stream requires populating the managed topic and archive using the documented partition rule before activating a new managed scope.
