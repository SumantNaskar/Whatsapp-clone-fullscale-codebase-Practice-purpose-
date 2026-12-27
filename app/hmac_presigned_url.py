import hmac
import hashlib
import time
import urllib.parse

class HardenedHMACSigner:
    def __init__(self, key_registry: dict):
        """Initializes signature verification with an active Key ID registry map to handle seamless key rotation cycles."""
        self.key_registry = key_registry

    def generate_secure_token_link(self, host: str, method: str, path: str, key_id: str, expires_in: int = 600) -> str:
        if key_id not in self.key_registry:
            raise ValueError("Target Key ID absent from registry layout.")
            
        secret_key = self.key_registry[key_id].encode('utf-8')
        expiry_epoch = int(time.time()) + expires_in
        
        normalized_method = method.upper().strip()
        normalized_path = urllib.parse.quote(path.strip().lstrip("/"))
        
        # Rigid string-to-sign pattern explicitly binding structural variables
        string_to_sign = f"method={normalized_method}&path={normalized_path}&expires={expiry_epoch}&kid={key_id}"
        
        signature = hmac.new(secret_key, string_to_sign.encode('utf-8'), hashlib.sha256).hexdigest()
        return f"https://{host}/{normalized_path}?method={normalized_method}&expires={expiry_epoch}&kid={key_id}&signature={signature}"

    def verify_request_safety(self, request_method: str, full_url: str) -> tuple[bool, str]:
        # Production Constraint Error Text: Explicitly uniform to protect against structural side-channel enumeration analysis hacks
        generic_error = "Access Denied: Invalid security configuration context details."
        try:
            parsed = urllib.parse.urlparse(full_url)
            path = urllib.parse.unquote(parsed.path.lstrip('/'))
            query = urllib.parse.parse_qs(parsed.query)
            
            if not all(k in query for k in ["method", "expires", "kid", "signature"]):
                return False, generic_error
                
            # Compare with the real request: a link signed for GET must not allow a PUT
            req_method = query["method"][0]
            if request_method.upper().strip() != req_method:
                return False, generic_error

            req_expires = int(query["expires"][0])
            req_kid = query["kid"][0]
            req_sig = query["signature"][0]
            
            if time.time() > req_expires:
                return False, generic_error # Ticket expiration window exceeded
                
            if req_kid not in self.key_registry:
                return False, generic_error
                
            secret_key = self.key_registry[req_kid].encode('utf-8')
            normalized_method = req_method.upper().strip()
            normalized_path = urllib.parse.quote(path)
            
            string_to_verify = f"method={normalized_method}&path={normalized_path}&expires={req_expires}&kid={req_kid}"
            expected_sig = hmac.new(secret_key, string_to_verify.encode('utf-8'), hashlib.sha256).hexdigest()
            
            if hmac.compare_digest(expected_sig, req_sig):
                return True, "Access Granted: Token verification successful."
            return False, generic_error
            
        except Exception:
            return False, generic_error