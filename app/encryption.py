import nacl.public
import base64
from sqlalchemy.orm import Session
from app.models import DeviceKey
from app.database import get_db
from fastapi import Depends

def generate_device_keypair():
    private_key = nacl.public.PrivateKey.generate()
    return private_key, private_key.public_key

def register_device_key(user_id: int, device_id: str, public_key_bytes: bytes, db:Session = Depends(get_db)):
    record = DeviceKey(user_id=user_id, device_id=device_id, identity_device_key=public_key_bytes)
    db.add(record)
    db.commit()

def get_device_public_key(user_id:int, device_id:str, db: Session = Depends(get_db)):
    record = db.query(DeviceKey).filter(DeviceKey.device_id == device_id, DeviceKey.user_id == user_id).first()
    return record.identity_device_key if record else None

def encrypt_message(sender_private_key:nacl.public.PrivateKey, recipient_public_key_bytes:bytes, plaintext: str):
    recipient_public_key = nacl.public.PublicKey(recipient_public_key_bytes)
    box = nacl.public.Box(sender_private_key, recipient_public_key)
    encrypted = box.encrypt(plaintext.encode("utf-8"))
    return base64.b64encode(encrypted).decode(ascii)

def decrypt_message(recipient_private_key:nacl.public.PrivateKey, sender_public_key_bytes:bytes, ciphertext_b64:str):
    sender_public_key = nacl.public.PublicKey(sender_public_key_bytes)
    box = nacl.public.Box(recipient_private_key, sender_public_key)
    ciphertext = base64.b64decode(ciphertext_b64)
    return box.decrypt(ciphertext).decode("utf-8")

