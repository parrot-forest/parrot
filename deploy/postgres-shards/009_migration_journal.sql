-- SPDX-License-Identifier: AGPL-3.0-only
-- The controller owns plan validation. Only trusted controllers may be
-- granted EXECUTE. Compare the complete persisted value on every update.
BEGIN;

CREATE TABLE parrot_shard.migration_journal (
    tenant text COLLATE "C" NOT NULL CHECK (octet_length(tenant) BETWEEN 1 AND 256),
    application text COLLATE "C" NOT NULL CHECK (octet_length(application) BETWEEN 1 AND 256),
    family text COLLATE "C" NOT NULL CHECK (octet_length(family) BETWEEN 1 AND 64),
    plan bytea NOT NULL CHECK (octet_length(plan) > 0),
    digest bytea NOT NULL CHECK (digest = sha256(plan)),
    PRIMARY KEY (tenant, application, family)
);

CREATE FUNCTION parrot_shard.read_migration_journal(t text, a text, f text)
RETURNS bytea LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE entry parrot_shard.migration_journal;
BEGIN
    SELECT * INTO entry FROM parrot_shard.migration_journal
      WHERE tenant=t AND application=a AND family=f;
    IF NOT FOUND THEN RETURN NULL; END IF;
    IF entry.digest <> sha256(entry.plan) THEN
        RAISE EXCEPTION 'invalid migration journal digest' USING ERRCODE='XX001';
    END IF;
    RETURN entry.plan;
END $$;

CREATE FUNCTION parrot_shard.compare_migration_journal(
    t text, a text, f text, expected bytea, replacement bytea
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    IF current_setting('fsync') <> 'on' OR current_setting('synchronous_commit') = 'off' THEN
        RAISE EXCEPTION 'migration journal requires durable commit' USING ERRCODE='55000';
    END IF;
    IF expected IS NULL THEN
        INSERT INTO parrot_shard.migration_journal VALUES(t,a,f,replacement,sha256(replacement))
          ON CONFLICT DO NOTHING;
    ELSE
        UPDATE parrot_shard.migration_journal SET plan=replacement, digest=sha256(replacement)
          WHERE tenant=t AND application=a AND family=f
            AND plan=expected AND digest=sha256(expected);
    END IF;
    RETURN FOUND;
END $$;

REVOKE ALL ON parrot_shard.migration_journal FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.read_migration_journal(text,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION parrot_shard.compare_migration_journal(text,text,text,bytea,bytea) FROM PUBLIC;
COMMIT;
