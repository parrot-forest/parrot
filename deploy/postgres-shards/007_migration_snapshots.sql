-- SPDX-License-Identifier: AGPL-3.0-only
-- Durable business snapshots used by a shard layout migration.  The routing
-- gate remains the authority for source fencing and target activation.  This
-- table only stores a versioned payload under that authority.
BEGIN;

CREATE TABLE parrot_shard.migration_snapshot (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    application text COLLATE "C" NOT NULL CHECK (octet_length(application) BETWEEN 1 AND 256),
    family text COLLATE "C" NOT NULL CHECK (octet_length(family) BETWEEN 1 AND 64),
    unit_key bytea NOT NULL CHECK (octet_length(unit_key) BETWEEN 1 AND 512),
    entity_key text COLLATE "C" NOT NULL CHECK (octet_length(entity_key) BETWEEN 1 AND 256),
    source_generation numeric NOT NULL CHECK (
        source_generation = trunc(source_generation)
        AND source_generation BETWEEN 1 AND 18446744073709551615
    ),
    state_revision bigint NOT NULL CHECK (state_revision >= 0),
    layout_revision bigint NOT NULL CHECK (layout_revision > 0),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 16777216),
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    source_gate bigint NOT NULL CHECK (source_gate > 0),
    source_ticket uuid NOT NULL,
    transferred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant, application, family, unit_key, entity_key)
);

-- Transfer is admitted only while the source route and its Directory ticket
-- are active.  The caller supplies the digest so the stored bytes and the
-- application-level content address are checked in the same transaction.
CREATE FUNCTION parrot_shard.transfer_migration_snapshot(
    p parrot_shard.route_proof, entity text, generation numeric,
    revision bigint, target_layout bigint, body bytea, digest bytea
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE prior parrot_shard.migration_snapshot;
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR generation IS NULL OR generation <> trunc(generation)
        OR generation < 1 OR generation > 18446744073709551615
        OR revision IS NULL OR revision < 0
        OR target_layout IS NULL OR target_layout <= 0
        OR body IS NULL OR octet_length(body) > 16777216
        OR digest IS NULL OR octet_length(digest) <> 32
        OR digest <> sha256(body) THEN
        RAISE EXCEPTION 'invalid migration snapshot' USING ERRCODE='22023';
    END IF;
    IF p.layout_id >= target_layout THEN
        RAISE EXCEPTION 'migration target layout must exceed source layout' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    SELECT * INTO prior FROM parrot_shard.migration_snapshot
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND unit_key=p.unit_key AND entity_key=entity FOR UPDATE;
    IF FOUND THEN
        IF revision < prior.state_revision
            OR generation < prior.source_generation
            OR target_layout < prior.layout_revision THEN
            RAISE EXCEPTION 'older migration snapshot revision' USING ERRCODE='55000';
        END IF;
        IF revision = prior.state_revision THEN
            IF generation = prior.source_generation AND target_layout = prior.layout_revision
                AND digest = prior.payload_sha256 AND body = prior.payload THEN
                RETURN 'replay';
            END IF;
            RAISE EXCEPTION 'conflicting migration snapshot at the same revision' USING ERRCODE='P0003';
        END IF;
    END IF;
    INSERT INTO parrot_shard.migration_snapshot(
        tenant,application,family,unit_key,entity_key,source_generation,
        state_revision,layout_revision,payload,payload_sha256,source_gate,source_ticket)
      VALUES(p.tenant,p.application,p.family,p.unit_key,entity,generation,
        revision,target_layout,body,digest,p.gate_version,p.ticket)
      ON CONFLICT (tenant,application,family,unit_key,entity_key) DO UPDATE SET
        source_generation=excluded.source_generation,
        state_revision=excluded.state_revision,
        layout_revision=excluded.layout_revision,
        payload=excluded.payload,
        payload_sha256=excluded.payload_sha256,
        source_gate=excluded.source_gate,
        source_ticket=excluded.source_ticket,
        transferred_at=clock_timestamp();
    RETURN 'inserted';
END;
$$;

-- Acquisition may happen before or after the target route is made active.  A
-- sealed route still needs the target Directory ticket.  An active route is
-- additionally checked through require_route, so a stale target cannot read
-- a snapshot after cutover.
CREATE FUNCTION parrot_shard.acquire_migration_snapshot(
    t text, app text, f text, unit bytea, entity text,
    expected_gate bigint, target_layout bigint, g text, r text, presented uuid
) RETURNS TABLE(source_generation text, state_revision bigint,
                layout_revision bigint, payload bytea, payload_sha256 bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE route parrot_shard.routing_gate; snapshot parrot_shard.migration_snapshot;
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR expected_gate IS NULL OR expected_gate <= 0
        OR target_layout IS NULL OR target_layout <= 0
        OR g IS NULL OR octet_length(g) NOT BETWEEN 1 AND 1011
        OR r IS NULL OR octet_length(r) NOT BETWEEN 1 AND 512
        OR presented IS NULL THEN
        RAISE EXCEPTION 'invalid migration acquisition route' USING ERRCODE='22023';
    END IF;
    SELECT * INTO route FROM parrot_shard.routing_gate
      WHERE tenant=t AND application=app AND family=f AND unit_key=unit FOR SHARE;
    IF NOT FOUND OR route.gate_version <> expected_gate
        OR route.active_layout <> target_layout
        OR route.directory_group <> g OR route.owner_resource <> r
        OR route.phase NOT IN ('sealed','active') THEN
        RAISE EXCEPTION 'target route changed or unavailable' USING ERRCODE='55000';
    END IF;
    IF route.phase = 'active' THEN
        PERFORM parrot_shard.require_route(
            t,app,f,unit,expected_gate,target_layout,g,r,presented);
    ELSE
        PERFORM parrot_shard.require_current(g,r,presented);
    END IF;
    SELECT * INTO snapshot FROM parrot_shard.migration_snapshot
      WHERE tenant=t AND application=app AND family=f AND unit_key=unit
        AND entity_key=entity FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'missing migration snapshot' USING ERRCODE='02000';
    END IF;
    IF snapshot.layout_revision <> target_layout
        OR snapshot.payload_sha256 <> sha256(snapshot.payload) THEN
        RAISE EXCEPTION 'migration snapshot layout or digest mismatch' USING ERRCODE='55000';
    END IF;
    RETURN QUERY SELECT snapshot.source_generation::text,snapshot.state_revision,
        snapshot.layout_revision,snapshot.payload,snapshot.payload_sha256;
END;
$$;

CREATE FUNCTION parrot_shard.observe_migration_snapshot(
    t text, app text, f text, unit bytea, entity text
) RETURNS TABLE(source_generation text, state_revision bigint,
                layout_revision bigint, payload bytea, payload_sha256 bytea)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT source_generation::text,state_revision,layout_revision,payload,payload_sha256
      FROM parrot_shard.migration_snapshot
     WHERE tenant=t AND application=app AND family=f AND unit_key=unit
       AND entity_key=entity
$$;

REVOKE ALL ON parrot_shard.migration_snapshot FROM PUBLIC;
REVOKE ALL ON FUNCTION
    parrot_shard.transfer_migration_snapshot(parrot_shard.route_proof,text,numeric,bigint,bigint,bytea,bytea),
    parrot_shard.acquire_migration_snapshot(text,text,text,bytea,text,bigint,bigint,text,text,uuid),
    parrot_shard.observe_migration_snapshot(text,text,text,bytea,text)
    FROM PUBLIC;
COMMIT;
