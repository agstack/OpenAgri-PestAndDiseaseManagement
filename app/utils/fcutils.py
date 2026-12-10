"""Farm Calendar parcels, read through GateKeeper."""

from fastapi import HTTPException

from core import settings
from utils.gatekeeper_client import GatekeeperClient

from shapely import wkt, errors


def fetch_parcel_by_id(access_token: str, parcel_id: str):
    """The Farm Calendar parcel with this id, or None when it doesn't exist."""
    client = GatekeeperClient(str(settings.GATEKEEPER_BASE_URL))
    return client.get_parcel(access_token, parcel_id)


def fetch_parcel_lat_lon(
        parcel: dict
):

    """The parcel's (latitude, longitude): its location, or else the centre of its boundary.

    400 when it has neither or the boundary can't be read.
    """
    # First check if the pair (lat,long) exists, we can use these if they do
    try:
        if parcel["location"]["lat"] and parcel["location"]["long"]:
            return parcel["location"]["lat"], parcel["location"]["long"]
    except (KeyError, TypeError) as e:
        raise HTTPException(
            status_code=400,
            detail=f"Error, unexpected response from FC, original error: {e}"
        ) from e

    # if (lat,long) is set to (None,None) then calculate the centroid from the WKT object and use that as
    try:
        wkt_polygon = parcel["hasGeometry"]["asWKT"]
    except (KeyError, TypeError) as e:
        raise HTTPException(
            status_code=400,
            detail=f"Error, missing location information for parcel, original error: {e}"
        ) from e

    # Parse the POLYGON(...) object
    try:
        base_geometry = wkt.loads(wkt_polygon)
    except errors.ShapelyError as se:
        raise HTTPException(
            status_code=400,
            detail="Error during WKT parsing, provided WKT format has issues: {}".format(se)
        ) from se

    # WKT (and Farm Calendar's parcel boundaries) list longitude first: x is the longitude, y the latitude.
    c_latitude = base_geometry.centroid.y
    c_longitude = base_geometry.centroid.x

    return c_latitude, c_longitude
