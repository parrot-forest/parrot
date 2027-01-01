-- SPDX-License-Identifier: AGPL-3.0-only
-- Trusted controllers use one transaction to seal the source and another
-- to restore the target. A route cannot become visible before restoration.
BEGIN;
CREATE TABLE parrot_shard.handoff (
    tenant text COLLATE "C" NOT NULL,
    application text COLLATE "C" NOT NULL,
    family text COLLATE "C" NOT NULL,
    unit_key bytea NOT NULL,
    source_gate bigint NOT NULL CHECK (source_gate > 0),
    manifest bytea NOT NULL CHECK (octet_length(manifest) BETWEEN 1 AND 16777216),
    digest bytea NOT NULL CHECK (digest = sha256(manifest)),
    restored boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant,application,family,unit_key),
    FOREIGN KEY (tenant,application,family,unit_key)
        REFERENCES parrot_shard.routing_gate(tenant,application,family,unit_key)
);

-- The first lock in either phase must be the route lock. It waits for
-- already admitted writers. Read business state in the NEXT statement at
-- READ COMMITTED so that those commits are visible.
CREATE FUNCTION parrot_shard.lock_handoff(t text,a text,f text,k bytea)
RETURNS TABLE(version bigint,layout bigint,grp text,resource text,phase text,
              watermark bigint,source_gate bigint,manifest bytea,restored boolean)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE route parrot_shard.routing_gate; entry parrot_shard.handoff;
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') = 'off'
       OR current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'handoff requires durable read committed transactions' USING ERRCODE='55000';
    END IF;
    SELECT * INTO STRICT route FROM parrot_shard.routing_gate
      WHERE tenant=t AND application=a AND family=f AND unit_key=k FOR UPDATE;
    SELECT * INTO entry FROM parrot_shard.handoff
      WHERE tenant=t AND application=a AND family=f AND unit_key=k;
    IF FOUND AND entry.digest <> sha256(entry.manifest) THEN
        RAISE EXCEPTION 'invalid handoff digest' USING ERRCODE='XX001';
    END IF;
    RETURN QUERY SELECT route.gate_version,route.active_layout,route.directory_group,
        route.owner_resource,route.phase,route.watermark,
        entry.source_gate,entry.manifest,entry.restored;
END $$;

CREATE FUNCTION parrot_shard.seal_handoff(p parrot_shard.route_proof,seq bigint,body bytea)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE frozen bigint;
BEGIN
    PERFORM parrot_shard.lock_handoff(p.tenant,p.application,p.family,p.unit_key);
    PERFORM parrot_shard.require_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version,p.layout_id,p.directory_group,p.resource,p.ticket);
    frozen := parrot_shard.freeze_route(p.tenant,p.application,p.family,p.unit_key,p.gate_version);
    PERFORM parrot_shard.seal_route(p.tenant,p.application,p.family,p.unit_key,frozen,seq);
    INSERT INTO parrot_shard.handoff AS old
      VALUES(p.tenant,p.application,p.family,p.unit_key,p.gate_version,body,sha256(body),false)
      ON CONFLICT (tenant,application,family,unit_key) DO UPDATE
      SET source_gate=excluded.source_gate,manifest=excluded.manifest,
          digest=excluded.digest,restored=false
      WHERE old.restored AND old.source_gate < excluded.source_gate;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'pending or newer handoff' USING ERRCODE='55000';
    END IF;
END $$;

-- An ordinary activate_route call cannot bypass a pending manifest. Only
-- the trusted handoff controller has EXECUTE on open_handoff_target.
CREATE FUNCTION parrot_shard.guard_handoff() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM parrot_shard.handoff WHERE tenant=OLD.tenant
        AND application=OLD.application AND family=OLD.family
        AND unit_key=OLD.unit_key AND NOT restored) THEN
        RAISE EXCEPTION 'handoff restoration required' USING ERRCODE='55000';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER guard_handoff BEFORE UPDATE ON parrot_shard.routing_gate
    FOR EACH ROW WHEN (OLD.phase='sealed' AND NEW.phase='active')
    EXECUTE FUNCTION parrot_shard.guard_handoff();

-- The caller must now restore the business rows and verify the returned
-- watermark in this same transaction. Any failure rolls back the activation.
CREATE FUNCTION parrot_shard.open_handoff_target(
    p parrot_shard.route_proof,seq bigint,body bytea
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM parrot_shard.lock_handoff(p.tenant,p.application,p.family,p.unit_key);
    UPDATE parrot_shard.handoff SET restored=true
      WHERE tenant=p.tenant AND application=p.application AND family=p.family
        AND unit_key=p.unit_key AND source_gate=p.gate_version-3
        AND manifest=body AND NOT restored;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'missing or stale handoff' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.activate_route(p.tenant,p.application,p.family,p.unit_key,
        p.gate_version-1,p.layout_id,p.directory_group,p.resource,p.ticket,seq);
END $$;
REVOKE ALL ON parrot_shard.handoff FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.lock_handoff(text,text,text,bytea),
    parrot_shard.seal_handoff(parrot_shard.route_proof,bigint,bytea),
    parrot_shard.guard_handoff(),
    parrot_shard.open_handoff_target(parrot_shard.route_proof,bigint,bytea)
    FROM PUBLIC;
COMMIT;
