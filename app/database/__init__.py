from app.database.geofences import GEOFENCES_SCHEMA
from app.database.revisions import GEOFENCE_REVISIONS_SCHEMA

SCHEMAS = (GEOFENCES_SCHEMA, GEOFENCE_REVISIONS_SCHEMA)

__all__ = ["SCHEMAS"]
