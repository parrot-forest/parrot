-- SPDX-License-Identifier: AGPL-3.0-only
BEGIN;
-- A claim is only permission to compute. It conveys no permission to dispatch
-- an external effect. The commit transaction must prove the original binding.
ALTER TABLE parrot_shard.entity_inbox ADD COLUMN claim_gate bigint,
    ADD COLUMN claim_ticket bytea;

CREATE FUNCTION parrot_shard.claim_operation(
    p parrot_shard.route_proof, k bytea, lease_ms integer
) RETURNS TABLE(operation_seq bigint, outcome text, epoch bigint, input_revision bigint,
                caller text, operation_id text, input_bytes bytea, state_bytes bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; head parrot_shard.entity_inbox; at_time timestamptz;
BEGIN
    IF lease_ms IS NULL OR lease_ms<=0 THEN
        RAISE EXCEPTION 'invalid claim lease' USING ERRCODE='22023';
    END IF;
    e:=parrot_shard.lock_entity(p,k,false);
    IF e.last_seq=e.through_seq THEN RETURN; END IF;
    SELECT * INTO STRICT head FROM parrot_shard.entity_inbox
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=e.through_seq+1 FOR UPDATE;
    at_time:=clock_timestamp();
    IF head.status NOT IN ('Pending','Claimed') THEN RETURN; END IF;
    IF head.expires_at<=at_time THEN
        UPDATE parrot_shard.entity_inbox SET status='Expired', lease_until=NULL,
            claim_gate=NULL,claim_ticket=NULL
          WHERE tenant=p.tenant AND application=p.application AND family=p.family
            AND entity_key=k AND seq=head.seq;
        UPDATE parrot_shard.entity_state SET through_seq=head.seq,
            queued_bytes=queued_bytes-octet_length(head.payload)
          WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
        RETURN QUERY SELECT head.seq,'Expired'::text,head.claim_epoch,e.revision,
            head.caller_scope,head.op_id,NULL::bytea,NULL::bytea;
        RETURN;
    END IF;
    IF head.status='Claimed' AND head.lease_until>at_time
        AND head.claim_gate=p.gate_version AND head.claim_ticket=sha256(uuid_send(p.ticket)) THEN RETURN; END IF;
    UPDATE parrot_shard.entity_inbox SET status='Claimed',claim_epoch=claim_epoch+1,
        claim_gate=p.gate_version,claim_ticket=sha256(uuid_send(p.ticket)),
        lease_until=least(head.expires_at, at_time+lease_ms*interval '1 millisecond')
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=head.seq;
    RETURN QUERY SELECT head.seq,'Claimed'::text,head.claim_epoch+1,e.revision,
        head.caller_scope,head.op_id,head.payload,e.snapshot;
END;
$$;

-- Pure local effects only. A business function must recheck authorization and
-- commit any business rows under the same transaction as this guarded update.
CREATE FUNCTION parrot_shard.complete_operation(
    p parrot_shard.route_proof, k bytea, expected_seq bigint, expected_claim bigint,
    expected_revision bigint, new_snapshot bytea, response bytea
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog AS $$
DECLARE e parrot_shard.entity_state; head parrot_shard.entity_inbox; at_time timestamptz;
BEGIN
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
    UPDATE parrot_shard.entity_state SET revision=revision+1, snapshot=new_snapshot,
        through_seq=head.seq,queued_bytes=queued_bytes-octet_length(head.payload)
      WHERE tenant=p.tenant AND application=p.application AND family=p.family AND entity_key=k;
    UPDATE parrot_shard.entity_inbox SET status='Completed',result=response,
        lease_until=NULL,claim_ticket=NULL,claim_gate=NULL
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND entity_key=k AND seq=head.seq;
    RETURN e.revision+1;
END;
$$;

REVOKE ALL ON FUNCTION parrot_shard.claim_operation(parrot_shard.route_proof,bytea,integer),
    parrot_shard.complete_operation(parrot_shard.route_proof,bytea,bigint,bigint,bigint,bytea,bytea)
    FROM PUBLIC;
COMMIT;
