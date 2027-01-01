-- SPDX-License-Identifier: AGPL-3.0-only
-- Ordering across authorities is determined by the gate, not the generation.
BEGIN;
CREATE OR REPLACE FUNCTION parrot_shard.transfer_migration_snapshot(
    p parrot_shard.route_proof, entity text, generation numeric,
    revision bigint, target_layout bigint, body bytea, digest bytea
) RETURNS text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE prior parrot_shard.migration_snapshot;
BEGIN
    IF entity IS NULL OR octet_length(entity) NOT BETWEEN 1 AND 256
        OR generation IS NULL OR generation <> trunc(generation)
        OR generation < 1 OR generation > 18446744073709551615
        OR revision IS NULL OR revision < 0
        OR target_layout IS NULL OR target_layout <= p.layout_id
        OR body IS NULL OR octet_length(body) > 16777216
        OR digest IS NULL OR digest <> sha256(body) THEN
        RAISE EXCEPTION 'invalid migration snapshot' USING ERRCODE='22023';
    END IF;
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);

    -- Two first writers may both see an absent row. Only the insert winner
    -- may skip the revision check. The other waits and reads the winning row.
    INSERT INTO parrot_shard.migration_snapshot(
        tenant,application,family,unit_key,entity_key,source_generation,
        state_revision,layout_revision,payload,payload_sha256,source_gate,source_ticket)
      VALUES(p.tenant,p.application,p.family,p.unit_key,entity,generation,
        revision,target_layout,body,digest,p.gate_version,p.ticket)
      ON CONFLICT (tenant,application,family,unit_key,entity_key) DO NOTHING;
    IF FOUND THEN RETURN 'inserted'; END IF;

    SELECT * INTO STRICT prior FROM parrot_shard.migration_snapshot
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND unit_key=p.unit_key AND entity_key=entity FOR UPDATE;
    IF p.gate_version < prior.source_gate OR revision < prior.state_revision
        OR target_layout < prior.layout_revision
        OR (p.gate_version = prior.source_gate AND generation < prior.source_generation) THEN
        RAISE EXCEPTION 'older migration snapshot revision' USING ERRCODE='55000';
    END IF;
    IF revision = prior.state_revision THEN
        IF digest <> prior.payload_sha256 OR body <> prior.payload THEN
            RAISE EXCEPTION 'conflicting migration snapshot at the same revision' USING ERRCODE='P0003';
        END IF;
        IF p.gate_version = prior.source_gate AND generation = prior.source_generation
            AND target_layout = prior.layout_revision AND p.ticket = prior.source_ticket THEN
            RETURN 'replay';
        END IF;
        -- An unchanged entity may move again without inventing a new write.
        IF p.gate_version = prior.source_gate OR target_layout = prior.layout_revision THEN
            RAISE EXCEPTION 'conflicting migration snapshot identity' USING ERRCODE='P0003';
        END IF;
    END IF;
    UPDATE parrot_shard.migration_snapshot SET
        source_generation=generation,state_revision=revision,layout_revision=target_layout,
        payload=body,payload_sha256=digest,source_gate=p.gate_version,
        source_ticket=p.ticket,transferred_at=clock_timestamp()
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND unit_key=p.unit_key AND entity_key=entity;
    RETURN 'inserted';
END;
$$;
REVOKE ALL ON FUNCTION parrot_shard.transfer_migration_snapshot(
    parrot_shard.route_proof,text,numeric,bigint,bigint,bytea,bytea) FROM PUBLIC;
COMMIT;
