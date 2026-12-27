"""User profiles: a display name, a photo, and a status."""
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.auth import get_current_user
from app.database import get_db
from app.media import generate_download_url
from app.models import User, UserProfile
from app.schemas import CustomStatus, PresetStatus, ProfileOut, ProfileUpdate

router = APIRouter()

def describe(user:User, profile:UserProfile):
    """profile is None until the user changes something, so the defaults live here."""
    profile = profile or UserProfile(user_id=user.id, status_kind="available")
    if profile.status_kind == "custom":
        status = CustomStatus(kind="custom", text=profile.status_text)
    else:
        status = PresetStatus(kind=profile.status_kind)
    return ProfileOut(
        user_id=user.id, username=user.username, display_name=profile.display_name,
        # The key is stored and the link is made on request, because links expire
        photo_url=generate_download_url(profile.photo_key) if profile.photo_key else None,
        status=status
    )

@router.get("/users/{user_id}/profile", response_model=ProfileOut)
def get_profile(user_id:int, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    user = db.get(User, user_id)
    if not user:
        raise HTTPException(status_code=404, detail="No such user")
    return describe(user, db.get(UserProfile, user_id))

@router.patch("/me/profile", response_model=ProfileOut)
def update_profile(payload:ProfileUpdate, current_user:User=Depends(get_current_user), db:Session=Depends(get_db)):
    changes = payload.model_dump(exclude_unset=True)

    # Uploads go to {user_id}/..., so the prefix shows who the photo belongs to
    photo_key = changes.get("photo_key")
    if photo_key and not photo_key.startswith(f"{current_user.id}/"):
        raise HTTPException(status_code=403, detail="That isn't your photo")

    if "status" in changes:
        status = changes.pop("status")
        changes["status_kind"] = status["kind"]
        changes["status_text"] = status.get("text")

    user_id = current_user.id
    for last_try in (False, True):
        # merge() updates the row with this key, or creates it
        profile = db.merge(UserProfile(user_id=user_id, **changes))
        try:
            db.commit()
            return describe(current_user, profile)
        except IntegrityError:
            # Two first edits raced to create the row. Now it exists, so the second try updates it
            db.rollback()
            if last_try:
                raise
