-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
-- A single-key route may move while other members of the partition serve
-- traffic. The gate, not a partition ticket alone, fences all routed writes.
CREATE INDEX entity_by_unit ON parrot_shard.entity_state
    (tenant,application,family,unit_key,entity_key);
ALTER TABLE parrot_shard.member_freeze ADD COLUMN single_key bytea,
    ADD COLUMN single_seal bigint;

-- Only new entities pay for this check. lock_entity already holds the route
-- lock so a first admission cannot race a unit becoming single-key.
CREATE FUNCTION parrot_shard.guard_single_member() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT FROM parrot_shard.member_freeze
        WHERE tenant=NEW.tenant AND application=NEW.application AND family=NEW.family
          AND unit_key=NEW.unit_key AND single_key<>NEW.entity_key) THEN
        RAISE EXCEPTION 'route reserved for another member' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_single_member AFTER INSERT ON parrot_shard.entity_state
    FOR EACH ROW EXECUTE FUNCTION parrot_shard.guard_single_member();

-- An old controller cannot unlock an online seal through the partition API.
CREATE FUNCTION parrot_shard.guard_single_seal() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT FROM parrot_shard.member_freeze
        WHERE tenant=OLD.tenant AND application=OLD.application AND family=OLD.family
          AND unit_key=OLD.unit_key AND single_seal IS NOT NULL) THEN
        RAISE EXCEPTION 'single member restoration required' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER guard_single_seal BEFORE UPDATE ON parrot_shard.routing_gate
    FOR EACH ROW WHEN (OLD.phase='sealed' AND NEW.phase='active')
    EXECUTE FUNCTION parrot_shard.guard_single_seal();

-- Wait for earlier commits, reject unsettled effects, then derive the seal
-- from the shared ledger instead of accepting a caller-supplied sequence.
CREATE FUNCTION parrot_shard.seal_single_member(p parrot_shard.route_proof,k bytea)
RETURNS TABLE(sealed_version bigint,watermark bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE v bigint;
BEGIN
    v := parrot_shard.freeze_member_route(p,k);
    SELECT through_seq INTO watermark FROM parrot_shard.entity_state
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND entity_key=k;
    IF NOT FOUND OR EXISTS (SELECT FROM parrot_shard.entity_state
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND entity_key<>k) THEN
        RAISE EXCEPTION 'single settled member required' USING ERRCODE='55000';
    END IF;
    sealed_version := parrot_shard.seal_route(p.tenant,p.application,p.family,p.unit_key,v,watermark);
    UPDATE parrot_shard.member_freeze SET single_key=k,single_seal=sealed_version
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND frozen_version=v
          AND (single_key IS NULL OR single_key=k);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'wrong member seal' USING ERRCODE='55000';
    END IF;
    RETURN NEXT;
END;
$$;

CREATE FUNCTION parrot_shard.open_single_member(p parrot_shard.route_proof,k bytea,restored_seq bigint)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE src parrot_shard.routing_gate;
        m parrot_shard.partition_member;
        v bigint;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') <> 'on'
        OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'durable read committed transaction required' USING ERRCODE='55000';
    END IF;
    SELECT * INTO src FROM parrot_shard.routing_gate
        WHERE tenant=p.tenant AND application=p.application AND family=p.family
          AND unit_key=p.unit_key AND phase='sealed' AND gate_version=p.gate_version
          AND watermark=restored_seq AND active_layout<p.layout_id FOR UPDATE;
    IF NOT FOUND OR (src.directory_group=p.directory_group AND src.owner_resource=p.resource) THEN
        RAISE EXCEPTION 'stale seal or unchanged partition' USING ERRCODE='55000';
    END IF;
    UPDATE parrot_shard.member_freeze f SET single_seal=NULL
        FROM parrot_shard.entity_state e
        WHERE f.tenant=p.tenant AND f.application=p.application AND f.family=p.family
          AND f.unit_key=p.unit_key AND f.single_key=k AND e.entity_key=k
          AND f.single_seal=p.gate_version AND f.frozen_version=p.gate_version-1
          AND e.tenant=f.tenant AND e.application=f.application AND e.family=f.family
          AND e.unit_key=f.unit_key
          AND e.through_seq=restored_seq AND e.last_seq=restored_seq;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'member seal or ledger mismatch' USING ERRCODE='55000';
    END IF;
    IF EXISTS (SELECT FROM parrot_shard.partition_member
        WHERE directory_group=src.directory_group AND resource=src.owner_resource
          AND entity_key=convert_from(k,'UTF8')) THEN
        RAISE EXCEPTION 'source member has not retired' USING ERRCODE='55000';
    END IF;
    SELECT * INTO m FROM parrot_shard.partition_member
        WHERE directory_group=p.directory_group AND resource=p.resource
          AND member_ticket=p.ticket AND entity_key=convert_from(k,'UTF8');
    IF NOT FOUND THEN
        RAISE EXCEPTION 'target member unavailable' USING ERRCODE='55000';
    END IF;
    v := parrot_shard.activate_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,m.parent_ticket,restored_seq);
    PERFORM parrot_shard.require_member(p.directory_group,p.resource,m.entity_key,p.ticket);
    RETURN v;
END;
$$;
REVOKE ALL ON FUNCTION parrot_shard.guard_single_member(),parrot_shard.guard_single_seal(),
    parrot_shard.seal_single_member(parrot_shard.route_proof,bytea),
    parrot_shard.open_single_member(parrot_shard.route_proof,bytea,bigint) FROM PUBLIC;
COMMIT;
