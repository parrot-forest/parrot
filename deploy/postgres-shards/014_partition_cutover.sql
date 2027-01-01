-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
CREATE INDEX entity_unsettled_route
    ON parrot_shard.entity_state(tenant,application,family,unit_key)
    WHERE last_seq<>through_seq;

CREATE TABLE parrot_shard.member_freeze (
    tenant text COLLATE "C" NOT NULL,
    application text COLLATE "C" NOT NULL,
    family text COLLATE "C" NOT NULL,
    unit_key bytea NOT NULL,
    frozen_version bigint NOT NULL,
    generation numeric NOT NULL,
    PRIMARY KEY (tenant,application,family,unit_key),
    FOREIGN KEY (tenant,application,family,unit_key)
        REFERENCES parrot_shard.routing_gate(tenant,application,family,unit_key)
);
REVOKE ALL ON parrot_shard.member_freeze FROM PUBLIC;

-- Taking the route lock first waits for accepted writes to commit. An
-- unsettled operation rolls the freeze back so its owner can still finish.
CREATE FUNCTION parrot_shard.freeze_member_route(p parrot_shard.route_proof, k bytea)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE v bigint;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') <> 'on'
        OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'durable commit required' USING ERRCODE='55000';
    END IF;
    v := parrot_shard.freeze_route(p.tenant,p.application,p.family,p.unit_key,p.gate_version);
    PERFORM 1 FROM parrot_shard.routing_gate WHERE tenant=p.tenant AND application=p.application
        AND family=p.family AND unit_key=p.unit_key AND directory_group=p.directory_group
        AND owner_resource=p.resource AND active_layout=p.layout_id;
    IF NOT FOUND OR k IS NULL THEN
        RAISE EXCEPTION 'wrong source partition' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.require_member(p.directory_group,p.resource,convert_from(k,'UTF8'),p.ticket);
    IF EXISTS (SELECT FROM parrot_shard.entity_state
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND last_seq<>through_seq) THEN
        RAISE EXCEPTION 'unsettled member operations' USING ERRCODE='55000';
    END IF;
    INSERT INTO parrot_shard.member_freeze
        SELECT p.tenant,p.application,p.family,p.unit_key,v,a.generation
        FROM parrot_shard.authority a
        WHERE a.directory_group=p.directory_group AND a.resource=p.resource
        ON CONFLICT (tenant,application,family,unit_key) DO UPDATE SET
            frozen_version=excluded.frozen_version,generation=excluded.generation;
    RETURN v;
END;
$$;

-- A stopped source and a shared transaction authority are mandatory. The
-- controller supplies a stable unit and attests the restored watermark.
CREATE FUNCTION parrot_shard.activate_member_route(
    p parrot_shard.route_proof, k bytea, restored_seq bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE source parrot_shard.routing_gate;
        target parrot_shard.partition_member;
        v bigint;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') <> 'on'
        OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'durable commit required' USING ERRCODE='55000';
    END IF;
    SELECT * INTO source FROM parrot_shard.routing_gate
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND phase='sealed' AND gate_version=p.gate_version
          AND gate_version>1 AND watermark=restored_seq AND active_layout<p.layout_id
        FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'stale or unsealed member route' USING ERRCODE='55000';
    END IF;
    -- Some keys stay in the same physical partition when the layout grows.
    -- Reopening it requires a new generation, never a recycled member ticket.
    PERFORM 1 FROM parrot_shard.authority a JOIN parrot_shard.member_freeze f
        ON f.tenant=p.tenant AND f.application=p.application AND f.family=p.family
            AND f.unit_key=p.unit_key AND f.frozen_version=p.gate_version-1
        WHERE a.directory_group=source.directory_group AND a.resource=source.owner_resource
          AND (a.ticket IS NULL OR (a.directory_group=p.directory_group AND a.resource=p.resource
               AND a.generation>f.generation)) FOR SHARE OF a;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'source partition still writable or unknown' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM parrot_shard.entity_state
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND last_seq<>through_seq) THEN
        RAISE EXCEPTION 'unsettled member operations' USING ERRCODE='55000';
    END IF;
    SELECT * INTO target FROM parrot_shard.partition_member
        WHERE directory_group=p.directory_group AND resource=p.resource
          AND member_ticket=p.ticket AND convert_to(entity_key,'UTF8')=k;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'target member unavailable' USING ERRCODE='55000';
    END IF;
    v := parrot_shard.activate_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,target.parent_ticket,restored_seq);
    PERFORM parrot_shard.require_member(p.directory_group,p.resource,target.entity_key,p.ticket);
    RETURN v;
END;
$$;
REVOKE ALL ON FUNCTION parrot_shard.freeze_member_route(parrot_shard.route_proof,bytea),
    parrot_shard.activate_member_route(parrot_shard.route_proof,bytea,bigint)
    FROM PUBLIC;
COMMIT;
