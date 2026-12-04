GEOFENCES_SCHEMA = """
CREATE TABLE IF NOT EXISTS geofences (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL CHECK (length(btrim(name)) > 0),
    description TEXT,
    category TEXT NOT NULL CHECK (category IN ('client', 'political', 'operational')),
    client_id TEXT,
    shape_type TEXT NOT NULL CHECK (shape_type IN ('polygon', 'circle')),
    geom geometry(Geometry, 4326) NOT NULL,
    radius_feet DOUBLE PRECISION,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_by TEXT NOT NULL DEFAULT CURRENT_USER,
    updated_by TEXT NOT NULL DEFAULT CURRENT_USER,

    CONSTRAINT geofences_client_owner CHECK (
        category <> 'client' OR NULLIF(btrim(client_id), '') IS NOT NULL
    ),
    CONSTRAINT geofences_shape CHECK (
        (shape_type = 'polygon'
            AND GeometryType(geom) IN ('POLYGON', 'MULTIPOLYGON')
            AND radius_feet IS NULL)
        OR (shape_type = 'circle'
            AND GeometryType(geom) = 'POINT'
            AND radius_feet IS NOT NULL
            AND radius_feet > 0
            AND radius_feet < 'Infinity'::DOUBLE PRECISION)
    ),
    CONSTRAINT geofences_valid_geometry CHECK (
        NOT ST_IsEmpty(geom) AND ST_IsValid(geom)
    ),
    CONSTRAINT geofences_coordinate_bounds CHECK (
        ST_XMin(Box3D(geom)) >= -180 AND ST_XMax(Box3D(geom)) <= 180
        AND ST_YMin(Box3D(geom)) >= -90 AND ST_YMax(Box3D(geom)) <= 90
    )
);

-- 2026-12-04: circle radii are feet, like Tuvok's other imperial units.
-- Renaming keeps the shape constraint, which follows the column.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = current_schema()
          AND table_name = 'geofences'
          AND column_name = 'radius_meters'
    ) THEN
        ALTER TABLE geofences RENAME COLUMN radius_meters TO radius_feet;
    END IF;
END
$$;

CREATE INDEX IF NOT EXISTS geofences_geom_idx ON geofences USING GIST (geom);
CREATE INDEX IF NOT EXISTS geofences_category_client_idx
    ON geofences (category, client_id) WHERE active;
"""
