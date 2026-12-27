import os
from abc import ABC, abstractmethod

from app.logs import fields, log

APNS_KEY_PATH = os.getenv("APNS_KEY_PATH")
APNS_KEY_ID = os.getenv("APNS_KEY_ID")
APNS_TEAM_ID = os.getenv("APNS_TEAM_ID")
APNS_TOPIC = os.getenv("APNS_TOPIC")

FCM_CREDENTIAL_PATH = os.getenv("FCM_CREDENTIAL_PATH")

class PushProvider(ABC):
    @abstractmethod
    def send(self, device_token:str, title:str, body:str, data:dict):
        pass

class FCMProvider(PushProvider):
    def __init__(self):
        import firebase_admin
        from firebase_admin import credentials, messaging
        self._messaging = messaging
        cred = credentials.Certificate(FCM_CREDENTIAL_PATH)
        if not firebase_admin._apps:
            firebase_admin.initialize_app(cred)

    def send(self, device_token:str, title:str, body:str, data:dict):
        message = self._messaging.Message(
            notification = self._messaging.Notification(title=title, body=body),
            data={k: str(v) for k, v in data.items()},
            token=device_token
        )
        self._messaging.send(message)

class APNsProvider(PushProvider):
    def __init__(self):
        from aioapns import APNs, NotificationRequest
        self._NotificationRequest = NotificationRequest
        self.client = APNs(
            key=APNS_KEY_PATH,
            key_id=APNS_KEY_ID,
            team_id=APNS_TEAM_ID,
            topic=APNS_TOPIC,
            use_sandbox=True
        )
    
    async def send(self, device_token:str, title:str, body:str, data:dict):
        request = self._NotificationRequest(
            device_token=device_token,
            message={"aps":{"alert":{"title":title, "body":body}}, "data":data}
        )

        response = await self.client.send_notification(request)
        if not response.is_successful:
            raise RuntimeError("APNs rejected the notification: "+str(response.description))
    
class FakeProvider(PushProvider):
    """Logs what would have been sent. For running the system without Apple or Google accounts."""
    def send(self, device_token:str, title:str, body:str, data:dict):
        # A push token lets anyone who has it notify that phone, so even a fake one isn't logged whole
        log.info("PUSH (fake)", extra=fields(to="..."+device_token[-6:], title=title, body=body, data=data))

class Providers:
    _registry = {"ios": APNsProvider,
                 "android": FCMProvider}
    
    _instance = {}

    @classmethod
    def register_new_provider(cls, provider:str, provider_class:type[PushProvider]):
        cls._registry[provider.lower()] = provider_class
        cls._instance.pop(provider.lower(), None)
    
    @classmethod
    def get_platform(cls, platform:str):
        platform_key = platform.lower()

        if platform_key not in cls._registry:
            raise ValueError(f"unknown platform: {platform}")
        
        if platform_key not in cls._instance:
            cls._instance[platform_key] = cls._registry[platform_key]()
            return cls._instance[platform_key]
        
        return cls._instance[platform_key]
    
def get_provider(platform:str):
    return Providers.get_platform(platform)

def use_fake_providers():
    for platform in ("ios", "android"):
        Providers.register_new_provider(platform, FakeProvider)
