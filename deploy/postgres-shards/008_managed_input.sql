-- SPDX-License-Identifier: AGPL-3.0-only
-- Durable TELLs accepted while a managed entity is quiescing.  This table is
-- separate from the business inbox because the payload is a Parrot codec
-- envelope and replay is owned by the shard host.
BEGIN;

CREATE TABLE parrot_shard.managed_input (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    application text COLLATE "C" NOT NULL CHECK (octet_length(application) BETWEEN 1 AND 256),
    family text COLLATE "C" NOT NULL CHECK (octet_length(family) BETWEEN 1 AND 64),
    unit_key bytea NOT NULL CHECK (octet_length(unit_key) BETWEEN 1 AND 512),
    entity_key text COLLATE "C" NOT NULL CHECK (octet_length(entity_key) BETWEEN 1 AND 256),
    operation_id text COLLATE "C" NOT NULL CHECK (octet_length(operation_id) BETWEEN 1 AND 128),
    sequence bigint NOT NULL CHECK (sequence > 0),
    layout_revision bigint NOT NULL CHECK (layout_revision > 0),
    type_key text COLLATE "C" NOT NULL CHECK (octet_length(type_key) BETWEEN 1 AND 256),
    payload bytea NOT NULL,
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    acknowledged boolean NOT NULL DEFAULT false,
    accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (tenant, application, family, unit_key, entity_key, operation_id),
    UNIQUE (tenant, application, family, unit_key, entity_key, sequence)
);
CREATE INDEX managed_input_pending ON parrot_shard.managed_input
    (tenant, application, family, unit_key, entity_key, sequence)
    WHERE NOT acknowledged;

CREATE FUNCTION parrot_shard.append_managed_input(
    p parrot_shard.route_proof, entity text, operation text, layout_id bigint,
    type_name text, body bytea, digest bytea, max_items bigint, max_bytes bigint,
    max_completed bigint
) RETURNS TABLE(operation_id text, sequence bigint, layout_revision bigint,
                type_key text, payload bytea, payload_sha256 bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE prior parrot_shard.managed_input; next_seq bigint; pending_items bigint; pending_bytes bigint;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') = 'off'
        OR entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR operation IS NULL OR octet_length(operation) NOT BETWEEN 1 AND 128
        OR layout_id IS NULL OR layout_id <= 0 OR layout_id <> p.layout_id
        OR type_name IS NULL OR octet_length(type_name) NOT BETWEEN 1 AND 256
        OR body IS NULL OR digest IS NULL OR octet_length(digest) <> 32
        OR digest <> sha256(body) OR max_items IS NULL OR max_items <= 0
        OR max_bytes IS NULL OR max_bytes <= 0 OR max_completed IS NULL OR max_completed <= 0 THEN
        RAISE EXCEPTION 'invalid managed input or durability policy' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    PERFORM pg_advisory_xact_lock(hashtextextended(
        p.tenant || ':' || p.application || ':' || p.family || ':' ||
        encode(p.unit_key,'hex') || ':' || entity, 0));
    SELECT mi.* INTO prior FROM parrot_shard.managed_input AS mi
      WHERE mi.tenant=p.tenant AND mi.application=p.application AND mi.family=p.family
        AND mi.unit_key=p.unit_key AND mi.entity_key=entity
        AND mi.operation_id=operation FOR UPDATE;
    IF FOUND THEN
        IF prior.layout_revision = layout_id AND prior.type_key = type_name
            AND prior.payload_sha256 = digest AND prior.payload = body THEN
            RETURN QUERY SELECT prior.operation_id,prior.sequence,prior.layout_revision,
                prior.type_key,prior.payload,prior.payload_sha256;
            RETURN;
        END IF;
        RAISE EXCEPTION 'conflicting managed input operation' USING ERRCODE='P0003';
    END IF;
    SELECT count(*),coalesce(sum(octet_length(mi.payload)),0) INTO pending_items,pending_bytes
      FROM parrot_shard.managed_input AS mi
     WHERE mi.tenant=p.tenant AND mi.application=p.application AND mi.family=p.family
       AND mi.unit_key=p.unit_key AND mi.entity_key=entity AND NOT mi.acknowledged;
    IF pending_items >= max_items OR pending_bytes + octet_length(body) > max_bytes THEN
        RAISE EXCEPTION 'managed input pending budget exceeded' USING ERRCODE='54000';
    END IF;
    SELECT coalesce(max(mi.sequence),0)+1 INTO next_seq
      FROM parrot_shard.managed_input AS mi
     WHERE mi.tenant=p.tenant AND mi.application=p.application AND mi.family=p.family
       AND mi.unit_key=p.unit_key AND mi.entity_key=entity;
    INSERT INTO parrot_shard.managed_input(
        tenant,application,family,unit_key,entity_key,operation_id,sequence,
        layout_revision,type_key,payload,payload_sha256)
      VALUES(p.tenant,p.application,p.family,p.unit_key,entity,operation,next_seq,
        layout_id,type_name,body,digest);
    RETURN QUERY SELECT operation,next_seq,layout_id,type_name,body,digest;
END;
$$;

CREATE FUNCTION parrot_shard.pending_managed_input(
    p parrot_shard.route_proof, entity text
) RETURNS TABLE(operation_id text, sequence bigint, layout_revision bigint,
                type_key text, payload bytea, payload_sha256 bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256 THEN
        RAISE EXCEPTION 'invalid managed input entity' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    PERFORM pg_advisory_xact_lock(hashtextextended(
        p.tenant || ':' || p.application || ':' || p.family || ':' ||
        encode(p.unit_key,'hex') || ':' || entity, 0));
    RETURN QUERY SELECT x.operation_id,x.sequence,x.layout_revision,x.type_key,
        x.payload,x.payload_sha256
      FROM parrot_shard.managed_input AS x
     WHERE x.tenant=p.tenant AND x.application=p.application AND x.family=p.family
       AND x.unit_key=p.unit_key AND x.entity_key=entity AND NOT x.acknowledged
     ORDER BY x.sequence;
END;
$$;

CREATE FUNCTION parrot_shard.ack_managed_input(
    p parrot_shard.route_proof, entity text, operation text, max_completed bigint
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR operation IS NULL OR octet_length(operation) NOT BETWEEN 1 AND 128
        OR max_completed IS NULL OR max_completed <= 0 THEN
        RAISE EXCEPTION 'invalid managed input acknowledgement' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    PERFORM pg_advisory_xact_lock(hashtextextended(
        p.tenant || ':' || p.application || ':' || p.family || ':' ||
        encode(p.unit_key,'hex') || ':' || entity, 0));
    UPDATE parrot_shard.managed_input SET acknowledged=true
     WHERE tenant=p.tenant AND application=p.application AND family=p.family
       AND unit_key=p.unit_key AND entity_key=entity AND operation_id=operation;
    DELETE FROM parrot_shard.managed_input AS x
     WHERE x.tenant=p.tenant AND x.application=p.application AND x.family=p.family
       AND x.unit_key=p.unit_key AND x.entity_key=entity AND x.acknowledged
       AND x.operation_id IN (
           SELECT old.operation_id FROM parrot_shard.managed_input AS old
            WHERE old.tenant=p.tenant AND old.application=p.application
              AND old.family=p.family AND old.unit_key=p.unit_key
              AND old.entity_key=entity AND old.acknowledged
            ORDER BY old.sequence DESC OFFSET max_completed
       );
END;
$$;

-- Resolve both pending and retained completed receipts.  A missing row is
-- intentionally returned as NULL because completed history is bounded by the
-- caller's retention policy.
CREATE FUNCTION parrot_shard.lookup_managed_input(
    p parrot_shard.route_proof, entity text, operation text
) RETURNS TABLE(operation_id text, sequence bigint, layout_revision bigint,
                type_key text, payload bytea, payload_sha256 bytea,
                acknowledged boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR operation IS NULL OR octet_length(operation) NOT BETWEEN 1 AND 128 THEN
        RAISE EXCEPTION 'invalid managed input lookup' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    PERFORM pg_advisory_xact_lock(hashtextextended(
        p.tenant || ':' || p.application || ':' || p.family || ':' ||
        encode(p.unit_key,'hex') || ':' || entity, 0));
    RETURN QUERY SELECT x.operation_id,x.sequence,x.layout_revision,x.type_key,
        x.payload,x.payload_sha256,x.acknowledged
      FROM parrot_shard.managed_input AS x
     WHERE x.tenant=p.tenant AND x.application=p.application AND x.family=p.family
       AND x.unit_key=p.unit_key AND x.entity_key=entity AND x.operation_id=operation;
END;
$$;

-- Run inside the same transaction as the caller's business mutations.
-- Missing history is unknown. Only an exact retained receipt proves success.
CREATE FUNCTION parrot_shard.begin_managed_replay(
    p parrot_shard.route_proof, entity text, operation text, seq bigint,
    layout_id bigint, type_name text, body bytea, max_completed bigint
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE prior parrot_shard.managed_input;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') = 'off'
        OR max_completed IS NULL OR max_completed <= 0 THEN
        RAISE EXCEPTION 'invalid managed replay policy' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    PERFORM pg_advisory_xact_lock(hashtextextended(
        p.tenant || ':' || p.application || ':' || p.family || ':' ||
        encode(p.unit_key,'hex') || ':' || entity, 0));
    SELECT mi.* INTO prior FROM parrot_shard.managed_input AS mi
      WHERE mi.tenant=p.tenant AND mi.application=p.application AND mi.family=p.family
        AND mi.unit_key=p.unit_key AND mi.entity_key=entity
        AND mi.operation_id=operation FOR UPDATE;
    IF NOT FOUND OR prior.sequence IS DISTINCT FROM seq
        OR prior.layout_revision IS DISTINCT FROM layout_id OR prior.layout_revision > p.layout_id
        OR prior.type_key IS DISTINCT FROM type_name OR prior.payload IS DISTINCT FROM body
        OR prior.payload_sha256 IS DISTINCT FROM sha256(body) THEN
        RAISE EXCEPTION 'missing or conflicting managed replay' USING ERRCODE='P0003';
    END IF;
    IF prior.acknowledged THEN RETURN false; END IF;
    IF EXISTS (SELECT 1 FROM parrot_shard.managed_input AS mi
        WHERE mi.tenant=p.tenant AND mi.application=p.application AND mi.family=p.family
          AND mi.unit_key=p.unit_key AND mi.entity_key=entity
          AND NOT mi.acknowledged AND mi.sequence < seq) THEN
        RAISE EXCEPTION 'earlier managed input pending' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.ack_managed_input(p,entity,operation,max_completed);
    RETURN true;
END;
$$;

REVOKE ALL ON parrot_shard.managed_input FROM PUBLIC;
REVOKE ALL ON FUNCTION
    parrot_shard.begin_managed_replay(parrot_shard.route_proof,text,text,bigint,bigint,text,bytea,bigint),
    parrot_shard.append_managed_input(parrot_shard.route_proof,text,text,bigint,text,bytea,bytea,bigint,bigint,bigint),
    parrot_shard.pending_managed_input(parrot_shard.route_proof,text),
    parrot_shard.ack_managed_input(parrot_shard.route_proof,text,text,bigint),
    parrot_shard.lookup_managed_input(parrot_shard.route_proof,text,text)
    FROM PUBLIC;
COMMIT;
