-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
CREATE UNIQUE INDEX partition_member_ticket
    ON parrot_shard.partition_member(directory_group, resource, member_ticket);

-- A trusted host can bootstrap a new route without exporting the parent's
-- ticket. Existing routes (including frozen or sealed ones) must go through
-- the migration controller.
CREATE FUNCTION parrot_shard.create_member_route(p parrot_shard.route_proof, k bytea)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE m parrot_shard.partition_member;
DECLARE v bigint;
BEGIN
    IF p.gate_version IS DISTINCT FROM 1 OR current_setting('fsync') <> 'on'
        OR current_setting('synchronous_commit') <> 'on' THEN
        RAISE EXCEPTION 'invalid member route bootstrap' USING ERRCODE='55000';
    END IF;
    SELECT * INTO m FROM parrot_shard.partition_member
        WHERE directory_group=p.directory_group AND resource=p.resource
          AND member_ticket=p.ticket AND convert_to(entity_key,'UTF8')=k;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'stale partition member' USING ERRCODE='55000';
    END IF;
    v := parrot_shard.create_route(p.tenant,p.application,p.family,p.unit_key,
        p.layout_id,p.directory_group,p.resource);
    v := parrot_shard.activate_route(p.tenant,p.application,p.family,p.unit_key,
        v,p.layout_id,p.directory_group,p.resource,m.parent_ticket,0);
    PERFORM parrot_shard.require_member(p.directory_group,p.resource,m.entity_key,p.ticket);
    RETURN v;
END;
$$;

-- All inbox, snapshot and outbox changes already lock the entity here.
-- The first read is an untrusted hint. Lock in gate -> parent -> member ->
-- entity order and validate the hint again before touching any business data.
CREATE OR REPLACE FUNCTION parrot_shard.lock_entity(
    p parrot_shard.route_proof, k bytea, create_missing boolean
) RETURNS parrot_shard.entity_state
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state;
DECLARE m parrot_shard.partition_member;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit')='off' THEN
        RAISE EXCEPTION 'durable commit required' USING ERRCODE='55000';
    END IF;
    SELECT * INTO m FROM parrot_shard.partition_member
        WHERE directory_group=p.directory_group AND resource=p.resource
          AND member_ticket=p.ticket;
    IF FOUND AND (convert_to(m.entity_key,'UTF8') IS DISTINCT FROM k
                  OR current_setting('synchronous_commit') <> 'on') THEN
        RAISE EXCEPTION 'invalid partition member operation' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,coalesce(m.parent_ticket,p.ticket));
    IF m.member_ticket IS NOT NULL THEN
        PERFORM parrot_shard.require_member(p.directory_group,p.resource,m.entity_key,p.ticket);
    END IF;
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
REVOKE ALL ON FUNCTION parrot_shard.create_member_route(parrot_shard.route_proof,bytea),
    parrot_shard.lock_entity(parrot_shard.route_proof,bytea,boolean) FROM PUBLIC;
COMMIT;
