import re
import json
import sys
import asyncio
from urllib.parse import urlparse
from pyquotex.config import update_session
from pyquotex.http.navigator import Browser


def _extract_window_settings(html_text: str):
    """Find window.settings = {...} even if not in the first script tag."""
    if not html_text:
        return None

    marker = re.search(r"window\.settings\s*=\s*\{", html_text)
    if not marker:
        return None

    start = marker.end() - 1  # points at '{'
    depth = 0
    in_string = False
    escape = False
    quote = None

    for i in range(start, len(html_text)):
        ch = html_text[i]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == quote:
                in_string = False
            continue

        if ch in ('"', "'"):
            in_string = True
            quote = ch
            continue

        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                blob = html_text[start : i + 1]
                try:
                    return json.loads(blob)
                except json.JSONDecodeError:
                    return None
    return None


class Login(Browser):
    """Class for Quotex login resource."""

    url = ""
    cookies = None
    ssid = None

    def __init__(self, api, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.api = api
        self.html = None
        self.headers = self.get_headers()
        self._sync_urls()

    def _sync_urls(self):
        host = getattr(self.api, "host", None) or "market-qx.trade"
        self.base_url = host
        self.https_base_url = f"https://{host}"
        self.full_url = f"{self.https_base_url}/{self.api.lang}"

    def _follow_host_from_response(self):
        """Quotex may redirect qxbroker.com -> market-qx.trade."""
        if not self.response or not getattr(self.response, "url", None):
            return
        host = urlparse(self.response.url).hostname
        if host and host != self.api.host:
            self.api.host = host
            self.api.https_url = f"https://{host}"
            self.api.wss_url = f"wss://ws2.{host}/socket.io/?EIO=3&transport=websocket"
            self._sync_urls()

    def get_token(self):
        self._sync_urls()
        self.headers["Connection"] = "keep-alive"
        self.headers["Accept-Encoding"] = "gzip, deflate, br"
        self.headers["Accept-Language"] = "en-US,en;q=0.9"
        self.headers["Accept"] = (
            "text/html,application/xhtml+xml,application/xml;q=0.9,"
            "image/avif,image/webp,*/*;q=0.8"
        )
        self.headers["Referer"] = f"{self.full_url}/sign-in"
        self.headers["Upgrade-Insecure-Requests"] = "1"
        self.headers["Sec-Ch-Ua-Mobile"] = "?0"
        self.headers["Sec-Ch-Ua-Platform"] = '"Windows"'
        self.headers["Sec-Fetch-Site"] = "same-origin"
        self.headers["Sec-Fetch-User"] = "?1"
        self.headers["Sec-Fetch-Dest"] = "document"
        self.headers["Sec-Fetch-Mode"] = "navigate"
        self.headers["Dnt"] = "1"

        # Try current host, then fallbacks
        candidates = [
            f"{self.full_url}/sign-in/modal/",
            f"{self.full_url}/sign-in/",
            f"https://qxbroker.com/{self.api.lang}/sign-in/modal/",
            f"https://market-qx.trade/{self.api.lang}/sign-in/modal/",
        ]

        for url in candidates:
            self.send_request("GET", url)
            self._follow_host_from_response()
            if not self.response:
                continue
            try:
                html = self.get_soup()
            except Exception:
                continue
            match = html.find("input", {"name": "_token"})
            token = None if not match else match.get("value")
            if token:
                return token
        return None

    async def awaiting_pin(self, data, input_message):
        self.headers["Content-Type"] = "application/x-www-form-urlencoded"
        self.headers["Referer"] = f"{self.full_url}/sign-in/modal"
        data["keep_code"] = 1
        try:
            code = input(input_message)
            if not code.isdigit():
                print("Please enter a valid code.")
                await self.awaiting_pin(data, input_message)
            data["code"] = code
        except KeyboardInterrupt:
            print("\nClosing program.")
            sys.exit()

        await asyncio.sleep(1)
        self.send_request(
            method="POST",
            url=f"{self.full_url}/sign-in/modal",
            data=data,
        )
        self._follow_host_from_response()

    def get_profile(self):
        self._sync_urls()
        self.response = self.send_request(
            method="GET",
            url=f"{self.full_url}/trade",
        )
        self._follow_host_from_response()

        if not self.response:
            return None, None

        html_text = self.response.text or ""
        settings = _extract_window_settings(html_text)

        # Fallback: scan every script tag
        if not settings:
            try:
                from bs4 import BeautifulSoup

                soup = BeautifulSoup(self.response.content, "html.parser")
                for script in soup.find_all("script"):
                    text = script.get_text() or ""
                    if "window.settings" in text:
                        settings = _extract_window_settings(text)
                        if settings:
                            break
            except Exception:
                settings = None

        if not settings or not settings.get("token"):
            preview = html_text[:200].replace("\n", " ")
            # Cloudflare challenge page
            if "Just a moment" in html_text or "cf-challenge" in html_text.lower():
                raise RuntimeError(
                    "Cloudflare blocked the trade page. "
                    "Try again later, use a stable network, or complete browser login once."
                )
            raise RuntimeError(
                "Could not read Quotex session settings after login. "
                f"URL={getattr(self.response, 'url', '?')} preview={preview!r}"
            )

        self.cookies = self.get_cookies()
        self.ssid = settings.get("token")
        self.api.session_data["cookies"] = self.cookies
        self.api.session_data["token"] = self.ssid
        self.api.session_data["user_agent"] = self.headers["User-Agent"]

        update_session(self.api.username, self.api.session_data)
        return self.response, settings

    async def _post(self, data):
        self._sync_urls()
        self.response = self.send_request(
            method="POST",
            url=f"{self.full_url}/sign-in/",
            data=data,
        )
        self._follow_host_from_response()

        try:
            soup = self.get_soup()
        except Exception:
            # Some responses may not be OK but still redirect to trade
            if self.response and "trade" in getattr(self.response, "url", ""):
                return True, "Login successful."
            raise

        required_keep_code = soup.find("input", {"name": "keep_code"})
        if required_keep_code:
            auth_body = soup.find("main", {"class": "auth__body"})
            input_message = (
                f'{auth_body.find("p").text}: '
                if auth_body and auth_body.find("p")
                else "Enter the PIN code sent to your email: "
            )
            await self.awaiting_pin(data, input_message)
        await asyncio.sleep(1)
        return self.success_login()

    def success_login(self):
        if self.response and "trade" in getattr(self.response, "url", ""):
            return True, "Login successful."

        try:
            soup = self.get_soup()
        except Exception as e:
            return False, f"Login failed. {e}"

        not_available = soup.select_one(
            "#tab-1 > div > div.modal-sign__not-avalible__title"
        )
        if not_available:
            return False, f"Service unavailable: {not_available.get_text(strip=True)}"

        error = soup.select_one("#tab-1 form > div:nth-child(2) > div")
        msg = error.get_text(strip=True) if error else "Unknown error"
        return False, f"Login failed. {msg}"

    async def __call__(self, username, password, user_data_dir=None):
        self._sync_urls()
        token = self.get_token()
        if not token:
            return False, (
                "Could not load Quotex login page token. "
                "Site may be blocked by Cloudflare — try again in a few minutes."
            )

        data = {
            "_token": token,
            "email": username,
            "password": password,
            "remember": 1,
        }
        status, msg = await self._post(data)
        if status:
            try:
                self.get_profile()
            except Exception as e:
                return False, str(e)

        return status, msg
