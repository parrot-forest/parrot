-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
ALTER TABLE parrot_shard.entity_inbox DROP CONSTRAINT entity_inbox_status_check,
    ADD CONSTRAINT entity_inbox_status_check CHECK (status IN
        ('Pending','Claimed','Completed','Expired','AwaitingEffect','Unknown','Partial'));
CREATE TYPE parrot_shard.effect_input AS (effect_id uuid, target text, payload bytea);
CREATE TABLE parrot_shard.effect_outbox (
    tenant text COLLATE "C" NOT NULL,
    application text COLLATE "C" NOT NULL,
    family text COLLATE "C" NOT NULL,
    entity_key bytea NOT NULL,
    seq bigint NOT NULL,
    ordinal integer NOT NULL CHECK (ordinal>0),
    effect_id uuid NOT NULL UNIQUE,
    target text COLLATE "C" NOT NULL CHECK (octet_length(target) BETWEEN 1 AND 1024),
    payload bytea NOT NULL,
    status text COLLATE "C" NOT NULL DEFAULT 'Ready'
        CHECK (status IN ('Ready','Sending','Unknown','Confirmed','Skipped')),
    claim_epoch bigint NOT NULL DEFAULT 0 CHECK (claim_epoch>=0),
    claim_gate bigint,
    claim_ticket bytea,
    lease_until timestamptz,
    receipt bytea,
    PRIMARY KEY(tenant,application,family,entity_key,seq,ordinal),
    FOREIGN KEY(tenant,application,family,entity_key,seq)
        REFERENCES parrot_shard.entity_inbox(tenant,application,family,entity_key,seq)
);
CREATE INDEX effect_pending ON parrot_shard.effect_outbox
    (tenant,application,family,status,lease_until) WHERE status<>'Confirmed';

-- Snapshot and intent commit together. A pending external action retains
-- the operation's original queue reservation and stops later serial work.
CREATE FUNCTION parrot_shard.stage_effects(
    p parrot_shard.route_proof, k bytea, expected_seq bigint, expected_claim bigint,
    expected_revision bigint, new_snapshot bytea, effects parrot_shard.effect_input[],
    max_effects integer, max_effect_bytes bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; head parrot_shard.entity_inbox; item parrot_shard.effect_input;
        i integer:=0; cost bigint:=0; at_time timestamptz;
BEGIN
    IF effects IS NULL OR array_ndims(effects) IS DISTINCT FROM 1 OR max_effects IS NULL
        OR cardinality(effects) NOT BETWEEN 1 AND max_effects OR max_effect_bytes IS NULL OR max_effect_bytes<=0 THEN
        RAISE EXCEPTION 'invalid outbox batch' USING ERRCODE='22023';
    END IF;
    e:=parrot_shard.lock_entity(p,k,false);
    IF expected_revision IS DISTINCT FROM e.revision OR expected_seq IS DISTINCT FROM e.through_seq+1 THEN
        RAISE EXCEPTION 'stale entity revision or sequence' USING ERRCODE='55000';
    END IF;
    SELECT * INTO head FROM parrot_shard.entity_inbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=expected_seq FOR UPDATE;
    at_time:=clock_timestamp();
    IF head.status IS DISTINCT FROM 'Claimed' OR head.claim_epoch IS DISTINCT FROM expected_claim
        OR head.claim_gate IS DISTINCT FROM p.gate_version OR head.claim_ticket IS DISTINCT FROM sha256(uuid_send(p.ticket))
        OR head.lease_until IS NULL OR head.lease_until<=at_time OR head.expires_at<=at_time THEN
        RAISE EXCEPTION 'claim expired or superseded' USING ERRCODE='55000';
    END IF;
    FOREACH item IN ARRAY effects LOOP
        i:=i+1;
        cost:=cost+octet_length(item.payload)+octet_length(item.target);
        IF cost IS NULL OR cost>max_effect_bytes THEN
            RAISE EXCEPTION 'outbox byte budget exceeded' USING ERRCODE='53000';
        END IF;
        INSERT INTO parrot_shard.effect_outbox(tenant,application,family,entity_key,seq,ordinal,effect_id,target,payload)
          VALUES(p.tenant,p.application,p.family,k,expected_seq,i,item.effect_id,item.target,item.payload);
    END LOOP;
    UPDATE parrot_shard.entity_state SET revision=revision+1,snapshot=new_snapshot
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
    UPDATE parrot_shard.entity_inbox SET status='AwaitingEffect',
        claim_gate=NULL,claim_ticket=NULL,lease_until=NULL
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k AND seq=expected_seq;
    RETURN e.revision+1;
END;
$$;

-- Only the first unconfirmed effect can be dispatched. Its lease bounds the
-- ACK window, not the target's execution. Losing an ACK never auto-resends.
CREATE FUNCTION parrot_shard.claim_effect(p parrot_shard.route_proof, k bytea, lease_ms integer)
RETURNS TABLE(id uuid, epoch bigint, outcome text, destination text, body bytea, valid_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; head parrot_shard.entity_inbox; item parrot_shard.effect_outbox;
        at_time timestamptz; until_at timestamptz; terminal text;
BEGIN
    IF lease_ms IS NULL OR lease_ms<=0 THEN
        RAISE EXCEPTION 'invalid effect lease' USING ERRCODE='22023';
    END IF;
    e:=parrot_shard.lock_entity(p,k,false);
    SELECT * INTO head FROM parrot_shard.entity_inbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k
        AND seq=e.through_seq+1 AND status IN ('AwaitingEffect','Unknown') FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT * INTO STRICT item FROM parrot_shard.effect_outbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k
        AND seq=head.seq AND status<>'Confirmed' ORDER BY ordinal LIMIT 1 FOR UPDATE;
    at_time:=clock_timestamp();
    IF item.status='Sending' AND item.lease_until>at_time
        AND item.claim_gate=p.gate_version AND item.claim_ticket=sha256(uuid_send(p.ticket)) THEN
        RETURN;
    END IF;
    -- A Ready row has never been handed to a sender. Expiry before dispatch
    -- is known, even when earlier effects in the batch already succeeded.
    IF item.status='Ready' AND head.expires_at<=at_time THEN
        terminal:=CASE WHEN item.ordinal=1 THEN 'Expired' ELSE 'Partial' END;
        UPDATE parrot_shard.effect_outbox SET status='Skipped'
          WHERE tenant=p.tenant AND application=p.application AND family=p.family
            AND entity_key=k AND seq=head.seq AND status='Ready';
        UPDATE parrot_shard.entity_inbox SET status=terminal
          WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k AND seq=head.seq;
        UPDATE parrot_shard.entity_state SET through_seq=head.seq,queued_bytes=queued_bytes-octet_length(head.payload)
          WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
        RETURN QUERY SELECT item.effect_id,item.claim_epoch,terminal,NULL::text,NULL::bytea,NULL::timestamptz;
        RETURN;
    END IF;
    IF item.status<>'Ready' THEN
        IF item.status<>'Unknown' THEN
            UPDATE parrot_shard.effect_outbox SET status='Unknown',claim_ticket=NULL,claim_gate=NULL,lease_until=NULL
              WHERE effect_id=item.effect_id;
            UPDATE parrot_shard.entity_inbox SET status='Unknown'
              WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k AND seq=head.seq;
        END IF;
        RETURN QUERY SELECT item.effect_id,item.claim_epoch,'Unknown'::text,NULL::text,NULL::bytea,NULL::timestamptz;
        RETURN;
    END IF;
    until_at:=least(head.expires_at,at_time+lease_ms*interval '1 millisecond');
    UPDATE parrot_shard.effect_outbox SET status='Sending',lease_until=until_at,
        claim_epoch=claim_epoch+1,claim_gate=p.gate_version,claim_ticket=sha256(uuid_send(p.ticket))
      WHERE effect_id=item.effect_id;
    RETURN QUERY SELECT item.effect_id,item.claim_epoch+1,'Sending'::text,item.target,item.payload,until_at;
END;
$$;

-- Grant the reconciliation wrapper only to an independent authority that
-- verifies external receipts. A late worker cannot resolve an unknown outcome.
CREATE FUNCTION parrot_shard.settle_effect(
    p parrot_shard.route_proof,k bytea,id uuid,epoch bigint,proof bytea,resolve_unknown boolean
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; head parrot_shard.entity_inbox; item parrot_shard.effect_outbox;
BEGIN
    IF resolve_unknown IS NULL OR proof IS NULL OR octet_length(proof)=0 THEN
        RAISE EXCEPTION 'missing effect confirmation' USING ERRCODE='22023';
    END IF;
    e:=parrot_shard.lock_entity(p,k,false);
    SELECT * INTO head FROM parrot_shard.entity_inbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=e.through_seq+1 FOR UPDATE;
    SELECT * INTO item FROM parrot_shard.effect_outbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=head.seq AND effect_id=id FOR UPDATE;
    IF NOT FOUND OR item.claim_epoch IS DISTINCT FROM epoch OR epoch<=0 OR
        (resolve_unknown AND (item.status<>'Unknown' OR head.status<>'Unknown')) OR
        (NOT resolve_unknown AND (item.status<>'Sending' OR head.status<>'AwaitingEffect'
         OR item.claim_gate IS DISTINCT FROM p.gate_version OR item.claim_ticket IS DISTINCT FROM sha256(uuid_send(p.ticket))
         OR item.lease_until IS NULL OR item.lease_until<=clock_timestamp())) THEN
        RAISE EXCEPTION 'stale or unconfirmed effect' USING ERRCODE='55000';
    END IF;
    UPDATE parrot_shard.effect_outbox SET status='Confirmed',receipt=proof,
        claim_gate=NULL,claim_ticket=NULL,lease_until=NULL WHERE effect_id=id;
    IF EXISTS(SELECT FROM parrot_shard.effect_outbox WHERE tenant=p.tenant AND application=p.application
        AND family=p.family AND entity_key=k AND seq=head.seq AND status<>'Confirmed') THEN
        UPDATE parrot_shard.entity_inbox SET status='AwaitingEffect'
          WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k AND seq=head.seq;
        RETURN 'AwaitingEffect';
    END IF;
    UPDATE parrot_shard.entity_inbox SET status='Completed',result=proof
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k AND seq=head.seq;
    UPDATE parrot_shard.entity_state SET through_seq=head.seq,queued_bytes=queued_bytes-octet_length(head.payload)
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
    RETURN 'Completed';
END;
$$;
CREATE FUNCTION parrot_shard.ack_effect(p parrot_shard.route_proof,k bytea,id uuid,epoch bigint,proof bytea)
RETURNS text LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT parrot_shard.settle_effect(p,k,id,epoch,proof,false)
$$;
CREATE FUNCTION parrot_shard.reconcile_effect(p parrot_shard.route_proof,k bytea,id uuid,epoch bigint,proof bytea)
RETURNS text LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog AS $$
    SELECT parrot_shard.settle_effect(p,k,id,epoch,proof,true)
$$;
REVOKE ALL ON parrot_shard.effect_outbox FROM PUBLIC;
REVOKE ALL ON FUNCTION
    parrot_shard.stage_effects(parrot_shard.route_proof,bytea,bigint,bigint,bigint,bytea,parrot_shard.effect_input[],integer,bigint),
    parrot_shard.claim_effect(parrot_shard.route_proof,bytea,integer),
    parrot_shard.settle_effect(parrot_shard.route_proof,bytea,uuid,bigint,bytea,boolean),
    parrot_shard.ack_effect(parrot_shard.route_proof,bytea,uuid,bigint,bytea),
    parrot_shard.reconcile_effect(parrot_shard.route_proof,bytea,uuid,bigint,bytea)
    FROM PUBLIC;
COMMIT;
