-- SPDX-License-Identifier: AGPL-3.0-only
-- Optional shared authority for migrations between independent Directory groups.
BEGIN;
CREATE TABLE parrot_shard.routing_gate (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    application text COLLATE "C" NOT NULL CHECK (octet_length(application) BETWEEN 1 AND 256),
    family text COLLATE "C" NOT NULL CHECK (octet_length(family) BETWEEN 1 AND 64),
    unit_key bytea NOT NULL CHECK (octet_length(unit_key) BETWEEN 1 AND 512),
    gate_version bigint NOT NULL CHECK (gate_version > 0),
    active_layout bigint NOT NULL CHECK (active_layout > 0),
    directory_group text COLLATE "C" NOT NULL CHECK (octet_length(directory_group) BETWEEN 1 AND 1011),
    owner_resource text COLLATE "C" NOT NULL CHECK (octet_length(owner_resource) BETWEEN 1 AND 512),
    phase text COLLATE "C" NOT NULL CHECK (phase IN ('active','frozen','sealed')),
    watermark bigint NOT NULL CHECK (watermark >= 0),
    PRIMARY KEY (tenant, application, family, unit_key)
);

-- A new route starts sealed at zero. INSERT and all changes are serialized
-- on the same logical key, independently of group-specific generations.
CREATE FUNCTION parrot_shard.create_route(
    t text, app text, f text, k bytea, layout_id bigint, g text, r text
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    INSERT INTO parrot_shard.routing_gate VALUES(t,app,f,k,1,layout_id,g,r,'sealed',0);
    RETURN 1;
END;
$$;

-- First wait for already admitted business commits. The coordinator must then
-- read the source's final durable sequence before transferring any state.
CREATE FUNCTION parrot_shard.freeze_route(
    t text, app text, f text, k bytea, expected bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE v bigint;
BEGIN
    UPDATE parrot_shard.routing_gate SET phase='frozen', gate_version=gate_version+1
      WHERE tenant=t AND application=app AND family=f AND unit_key=k
        AND gate_version=expected AND phase='active'
      RETURNING gate_version INTO v;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'route changed or unavailable' USING ERRCODE='55000';
    END IF;
    RETURN v;
END;
$$;

-- Persist the terminal source sequence while frozen. A target cannot be
-- activated on an older snapshot, including during reverse migration.
CREATE FUNCTION parrot_shard.seal_route(
    t text, app text, f text, k bytea, expected bigint, final_seq bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE v bigint;
BEGIN
    UPDATE parrot_shard.routing_gate SET watermark=final_seq, phase='sealed', gate_version=gate_version+1
      WHERE tenant=t AND application=app AND family=f AND unit_key=k
        AND gate_version=expected AND phase='frozen' AND final_seq>=watermark
      RETURNING gate_version INTO v;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'route changed or stale source sequence' USING ERRCODE='55000';
    END IF;
    RETURN v;
END;
$$;

-- Only a trusted controller may attest the restored watermark. Compare the
-- routing version, never generations issued by different groups.
CREATE FUNCTION parrot_shard.activate_route(
    t text, app text, f text, k bytea, expected bigint, layout_id bigint,
    g text, r text, presented uuid, restored_seq bigint
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE v bigint;
BEGIN
    UPDATE parrot_shard.routing_gate SET active_layout=layout_id, directory_group=g,
        owner_resource=r, phase='active', gate_version=gate_version+1
      WHERE tenant=t AND application=app AND family=f AND unit_key=k
        AND gate_version=expected AND phase='sealed' AND restored_seq=watermark
        AND layout_id>=active_layout
        AND (expected<>1 OR (layout_id=active_layout AND directory_group=g AND owner_resource=r))
      RETURNING gate_version INTO v;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'route changed or target not ready' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.require_current(g,r,presented);
    RETURN v;
END;
$$;

-- A controller may reconcile a lost commit response on the primary. This
-- observation does not grant permission to write or expose a bearer ticket.
CREATE FUNCTION parrot_shard.observe_route(t text, app text, f text, k bytea)
RETURNS TABLE(gate_version bigint, active_layout bigint, directory_group text,
              owner_resource text, phase text, watermark bigint)
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    SELECT x.gate_version, x.active_layout, x.directory_group, x.owner_resource, x.phase, x.watermark
      FROM parrot_shard.routing_gate AS x
      WHERE x.tenant=t AND x.application=app AND x.family=f AND x.unit_key=k
$$;

-- Hold the gate lock and ticket lock through the calling transaction. Never
-- grant an application role direct UPDATE or a legacy route around this check.
CREATE FUNCTION parrot_shard.require_route(
    t text, app text, f text, k bytea, expected bigint, layout_id bigint,
    g text, r text, presented uuid
) RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM 1 FROM parrot_shard.routing_gate
      WHERE tenant=t AND application=app AND family=f AND unit_key=k
        AND gate_version=expected AND phase='active' AND active_layout=layout_id
        AND directory_group=g AND owner_resource=r FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'route changed or unavailable' USING ERRCODE='55000';
    END IF;
    PERFORM parrot_shard.require_current(g,r,presented);
END;
$$;

REVOKE ALL ON parrot_shard.routing_gate FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.create_route(text,text,text,bytea,bigint,text,text),
    parrot_shard.freeze_route(text,text,text,bytea,bigint),
    parrot_shard.seal_route(text,text,text,bytea,bigint,bigint),
    parrot_shard.activate_route(text,text,text,bytea,bigint,bigint,text,text,uuid,bigint),
    parrot_shard.observe_route(text,text,text,bytea),
    parrot_shard.require_route(text,text,text,bytea,bigint,bigint,text,text,uuid)
    FROM PUBLIC;
COMMIT;
