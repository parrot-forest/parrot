-- SPDX-License-Identifier: AGPL-3.0-only
-- Optional serial admission for operations within a stable migration unit.
BEGIN;
CREATE TYPE parrot_shard.route_proof AS (
    tenant text, application text, family text, unit_key bytea,
    gate_version bigint, layout_id bigint, directory_group text, resource text, ticket uuid
);

CREATE TABLE parrot_shard.entity_state (
    tenant text COLLATE "C" NOT NULL,
    application text COLLATE "C" NOT NULL,
    family text COLLATE "C" NOT NULL,
    entity_key bytea NOT NULL CHECK (octet_length(entity_key) BETWEEN 1 AND 512),
    unit_key bytea NOT NULL,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision>=0),
    last_seq bigint NOT NULL DEFAULT 0,
    through_seq bigint NOT NULL DEFAULT 0 CHECK (through_seq BETWEEN 0 AND last_seq),
    queued_bytes bigint NOT NULL DEFAULT 0 CHECK (queued_bytes>=0),
    snapshot bytea,
    PRIMARY KEY(tenant,application,family,entity_key),
    FOREIGN KEY(tenant,application,family,unit_key)
        REFERENCES parrot_shard.routing_gate(tenant,application,family,unit_key)
);

CREATE TABLE parrot_shard.entity_inbox (
    tenant text COLLATE "C" NOT NULL,
    application text COLLATE "C" NOT NULL,
    family text COLLATE "C" NOT NULL,
    entity_key bytea NOT NULL,
    caller_scope text COLLATE "C" NOT NULL CHECK (octet_length(caller_scope) BETWEEN 1 AND 256),
    op_id text COLLATE "C" NOT NULL CHECK (octet_length(op_id) BETWEEN 1 AND 256),
    seq bigint NOT NULL CHECK (seq>0),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash)=32),
    payload bytea NOT NULL,
    accepted_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    status text COLLATE "C" NOT NULL DEFAULT 'Pending'
        CHECK (status IN ('Pending','Claimed','Completed','Expired','AwaitingEffect','Unknown')),
    claim_epoch bigint NOT NULL DEFAULT 0 CHECK (claim_epoch>=0),
    lease_until timestamptz,
    result bytea,
    PRIMARY KEY(tenant,application,family,entity_key,caller_scope,op_id),
    UNIQUE(tenant,application,family,entity_key,seq),
    FOREIGN KEY(tenant,application,family,entity_key)
        REFERENCES parrot_shard.entity_state(tenant,application,family,entity_key)
);
CREATE INDEX entity_work ON parrot_shard.entity_inbox
    (tenant,application,family,entity_key,status,seq) WHERE status IN ('Pending','Claimed');

-- Only grant to trusted procedures that authenticate the caller, bind the
-- business target and enforce authorization. No ticket is stored in the inbox.
CREATE FUNCTION parrot_shard.lock_entity(p parrot_shard.route_proof, k bytea, create_missing boolean)
RETURNS parrot_shard.entity_state
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit')='off' THEN
        RAISE EXCEPTION 'durable commit required' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    IF create_missing THEN
        INSERT INTO parrot_shard.entity_state(tenant,application,family,entity_key,unit_key)
        VALUES(p.tenant,p.application,p.family,k,p.unit_key) ON CONFLICT DO NOTHING;
    END IF;
    SELECT * INTO e FROM parrot_shard.entity_state
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND unit_key=p.unit_key FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'unknown or mismatched entity' USING ERRCODE='55000';
    END IF;
    RETURN e;
END;
$$;

-- Canonical input includes contract version and target. Never include attempt
-- identity, transport tracing or the remaining retry budget in these bytes.
CREATE FUNCTION parrot_shard.accept_operation(
    p parrot_shard.route_proof, k bytea, caller text, op text, input_bytes bytea,
    deadline timestamptz, max_items bigint, max_bytes bigint
) RETURNS TABLE(operation_seq bigint, outcome text, response bytea, inserted boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; prior parrot_shard.entity_inbox; now_at timestamptz;
BEGIN
    IF caller IS NULL OR octet_length(caller) NOT BETWEEN 1 AND 256
        OR op IS NULL OR octet_length(op) NOT BETWEEN 1 AND 256
        OR input_bytes IS NULL OR max_bytes IS NULL OR max_bytes<=0
        OR max_items IS NULL OR max_items<=0 THEN
        RAISE EXCEPTION 'invalid operation or capacity' USING ERRCODE='22023';
    END IF;
    e := parrot_shard.lock_entity(p,k,true);
    SELECT * INTO prior FROM parrot_shard.entity_inbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND caller_scope=caller AND op_id=op FOR UPDATE;
    IF FOUND THEN
        IF prior.request_hash<>sha256(input_bytes) OR prior.payload<>input_bytes THEN
            RAISE EXCEPTION 'operation identity conflict' USING ERRCODE='P0003';
        END IF;
        RETURN QUERY SELECT prior.seq, prior.status, prior.result, false;
        RETURN;
    END IF;
    now_at:=clock_timestamp();
    IF deadline IS NULL OR NOT isfinite(deadline) OR deadline<=now_at THEN
        RAISE EXCEPTION 'admission expired' USING ERRCODE='PR001';
    END IF;
    IF e.last_seq-e.through_seq>=max_items OR octet_length(input_bytes)>max_bytes-e.queued_bytes THEN
        RAISE EXCEPTION 'entity queue capacity exhausted' USING ERRCODE='53000';
    END IF;
    UPDATE parrot_shard.entity_state SET last_seq=last_seq+1,
        queued_bytes=queued_bytes+octet_length(input_bytes)
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
    INSERT INTO parrot_shard.entity_inbox(tenant,application,family,entity_key,caller_scope,op_id,
        seq,request_hash,payload,accepted_at,expires_at)
      VALUES(p.tenant,p.application,p.family,k,caller,op,e.last_seq+1,sha256(input_bytes),
        input_bytes,now_at,deadline);
    RETURN QUERY SELECT e.last_seq+1,'Pending'::text,NULL::bytea,true;
END;
$$;

-- Read authority belongs to the host. The lookup key deliberately has no
-- generation, partition, ticket, attempt number or layout revision.
CREATE FUNCTION parrot_shard.lookup_operation(
    t text, app text, f text, k bytea, caller text, op text
) RETURNS TABLE(operation_seq bigint, outcome text, response bytea, accepted_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT x.seq,x.status,x.result,x.accepted_at FROM parrot_shard.entity_inbox x
     WHERE x.tenant=t AND x.application=app AND x.family=f AND x.entity_key=k
        AND x.caller_scope=caller AND x.op_id=op
$$;

REVOKE ALL ON parrot_shard.entity_state,parrot_shard.entity_inbox FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.lock_entity(parrot_shard.route_proof,bytea,boolean),
    parrot_shard.accept_operation(parrot_shard.route_proof,bytea,text,text,bytea,timestamptz,bigint,bigint),
    parrot_shard.lookup_operation(text,text,text,bytea,text,text)
    FROM PUBLIC;
COMMIT;
