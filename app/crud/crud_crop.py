"""Database operations on crops."""

from crud.base import CRUDBase
from models.crop import Crop
from schemas.crop import CropCreate, CropUpdate


class CRUDCrop(CRUDBase[Crop, CropCreate, CropUpdate]):
    """Crops: the shared operations only."""
    pass


crop = CRUDCrop(Crop)
