"""Send one-way text notifications to a Feishu custom bot."""

import base64
import hashlib
import hmac
import http.client
import json
import re
import time
import urllib.error
import urllib.request


WEBHOOK = re.compile(r'https://open\.feishu\.cn/open-apis/bot/v2/hook/[\w-]+', re.ASCII)
MAX_BODY = 20_000
TRUNCATED = '\n\n（消息较长，请在 Codex 查看全文。）'


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':')).encode('utf-8', 'backslashreplace')


def request_body(text, secret, timestamp):
    key = f'{timestamp}\n{secret}'.encode('utf-8')
    signature = base64.b64encode(hmac.digest(key, b'', hashlib.sha256)).decode('ascii')
    payload = {'timestamp': str(timestamp), 'sign': signature, 'msg_type': 'text', 'content': {}}

    def serialize(message):
        payload['content']['text'] = message
        return encode(payload)

    body = serialize(text)
    if len(body) <= MAX_BODY:
        return body
    low, high = 0, min(len(text), MAX_BODY)
    while low < high:
        middle = (low + high + 1) // 2
        if len(serialize(text[:middle] + TRUNCATED)) <= MAX_BODY:
            low = middle
        else:
            high = middle - 1
    return serialize(text[:low] + TRUNCATED)


class RejectRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Feishu:
    def __init__(self, webhook, secret, *, opener=None, clock=time.time):
        if not isinstance(webhook, str) or not WEBHOOK.fullmatch(webhook):
            raise ValueError('Invalid Feishu Webhook URL.')
        if not isinstance(secret, str) or not secret.strip() or '\n' in secret or '\r' in secret:
            raise ValueError('Invalid Feishu signing secret.')
        self.webhook = webhook
        self.secret = secret
        self.open = opener or urllib.request.build_opener(RejectRedirect()).open
        self.clock = clock

    def attempt(self, text):
        request = urllib.request.Request(
            self.webhook, request_body(text, self.secret, int(self.clock())),
            headers={'Content-Type': 'application/json; charset=utf-8'}, method='POST',
        )
        try:
            with self.open(request, timeout=5) as response:
                status = response.status
                if not 200 <= status < 300:
                    return f'HTTP_{status}', status == 429 or 500 <= status < 600
                data = json.loads(response.read(MAX_BODY + 1))
        except urllib.error.HTTPError as error:
            status = error.code
            error.close()
            return f'HTTP_{status}', status == 429 or 500 <= status < 600
        except (OSError, http.client.HTTPException):
            return 'NETWORK', True
        except ValueError:
            return 'INVALID_RESPONSE', False
        code = data.get('code') if isinstance(data, dict) else None
        if type(code) is not int:
            return 'INVALID_RESPONSE', False
        if code == 0:
            return 'sent', False
        return f'FEISHU_{code}', code == 11232

    def send(self, text, stop, before_request=lambda: True):
        for delay in (0, 1, 3):
            if stop.wait(delay) or not before_request():
                return None
            result, retry = self.attempt(text)
            if not retry:
                return result
        return result
