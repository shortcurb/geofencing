GEOFENCE_REVISIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS geofence_revisions (
    fence_id UUID NOT NULL REFERENCES geofences(id) ON DELETE RESTRICT,
    revision BIGINT NOT NULL CHECK (revision > 0),
    definition JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    recorded_by TEXT NOT NULL DEFAULT CURRENT_USER,
    PRIMARY KEY (fence_id, revision)
);

-- Maintain revision numbers for every writer, including direct Carter SQL.
CREATE OR REPLACE FUNCTION geofences_prepare_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        NEW.revision := 1;
        NEW.created_at := clock_timestamp();
        NEW.created_by := CURRENT_USER;
    ELSE
        IF NEW.id IS DISTINCT FROM OLD.id THEN
            RAISE EXCEPTION 'Fence IDs cannot be changed';
        END IF;
        NEW.revision := OLD.revision + 1;
        NEW.created_at := OLD.created_at;
        NEW.created_by := OLD.created_by;
    END IF;
    NEW.updated_at := clock_timestamp();
    NEW.updated_by := CURRENT_USER;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION geofences_record_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO geofence_revisions (fence_id, revision, definition, recorded_by)
    VALUES (
        NEW.id,
        NEW.revision,
        (to_jsonb(NEW) - 'geom') || jsonb_build_object(
            'geometry', ST_AsGeoJSON(NEW.geom, 17)::jsonb
        ),
        CURRENT_USER
    );
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS geofences_prepare_revision_trigger ON geofences;
CREATE TRIGGER geofences_prepare_revision_trigger
BEFORE INSERT OR UPDATE ON geofences
FOR EACH ROW EXECUTE FUNCTION geofences_prepare_revision();

DROP TRIGGER IF EXISTS geofences_record_revision_trigger ON geofences;
CREATE TRIGGER geofences_record_revision_trigger
AFTER INSERT OR UPDATE ON geofences
FOR EACH ROW EXECUTE FUNCTION geofences_record_revision();
"""
