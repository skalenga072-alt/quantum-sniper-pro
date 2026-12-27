# Quantum Sniper Pro — phone connection edition

A mobile-installable web app (PWA) with a server-side paper engine and optional
MetaApi broker quote stream. It DOES NOT send, amend or close real MT5 orders.
The connected live account may supply quotes, but this program never spends its
funds. It is not a validated live scalper or a guarantee of performance.

## One-time setup (no MT5 desktop or Wine needed)

1. On a computer, unzip the downloaded archive. Keep Dockerfile, requirements.txt
   and the entire app folder together.
2. Sign in to https://github.com and create a new **private** repository, e.g.
   quantum-sniper-pro. Upload the extracted contents (not the zip), retaining
   the app/ folder and its contents. Never upload a token or password.
3. Sign in to https://dashboard.render.com and create a **Web Service** from
   your private GitHub repository. Authorize only the selected repository.
   Select Docker runtime, a region near your MetaApi account if available,
   and a single instance. Health check path: /health.
4. In the service's Environment settings create these variables:
   - APP_PASSWORD: your own unique random password (at least 16 characters;
     use printable ASCII). The login username is owner.
   - METAAPI_TOKEN: your private MetaApi API token.
   - METAAPI_ACCOUNT_ID: your MetaApi account record ID (not the MT5 login).
   - METAAPI_SYMBOL: XAUUSD (or exact broker symbol).
   - Optional SYNTHETIC_TEST=1 to try the visual interface without MetaApi.
     Delete SYNTHETIC_TEST before connecting live quotes.
   The server will refuse to start without a sufficient password and either
   the API credentials or the explicit synthetic test option.
5. MetaApi credentials: https://app.metaapi.cloud/ — open your existing
   IC Markets account record, ensure it is deployed and connected to broker,
   and copy its ID. Visit https://app.metaapi.cloud/token for the API token.
   Prefer a restricted token for this account and quote access where supported.
   Do not paste the token into chat, phone browser, source code or GitHub.
6. Deploy. Render shows a unique HTTPS URL. Open it and sign in with username
   owner and APP_PASSWORD. Do not share this URL or credentials. Wait for
   fresh quotes: market closures or disconnection will prevent starting.
   Confirm the exact symbol, quote prices and contract specifications.
   Render free services can sleep; use an always-on instance if continuous
   paper testing is needed. Hosting and MetaApi may incur fees.

## Install on Android

Open the HTTPS URL in Chrome on your phone. Sign in. Menu (three dots) >
Install app / Add to Home screen > Install. The Quantum Sniper Pro icon opens
the dashboard; if prompted, sign in again. No APK or MT5 desktop needed.
An iPhone can use Safari > Share > Add to Home Screen instead.

## Controls and safety

Start enables the server-side paper engine only if fresh prices are available.
Pause stops entries but keeps simulated exits active. Take profit closes
currently positive simulated positions. Stop / Emergency stop prevents new
entries; remaining simulated positions close on the next fresh quote. A stale
feed pauses new entries; after re-connection press Start manually. If quotes
are absent, simulated exits cannot be priced. Closing the phone app does not
stop the server engine; press Stop first. A server restart resets paper state
and starts with the engine stopped; history is in memory, not durable.
The only configured instrument is the broker's XAUUSD or chosen exact symbol.
The earlier sample multi-broker dashboard is not a real connection selector.
Fees, contracts and slippage are editable modeling assumptions. No fill times,
win rate, expected profits or loss limits are guaranteed. Real CFDs use leverage.

## Verification

Local tests: python -m unittest discover -s app (run from extracted root).
Run local UI only: cd app; APP_PASSWORD=your-local-test-password
SYNTHETIC_TEST=1 PORT=10000 python app.py (keep on one command line).
Open http://localhost:10000 only on the local machine; do not expose plain HTTP.
Actual SDK connection, cloud deployment and phone installation require your
own account and have not been externally verified. The SDK dependency is
not pinned to a validated production version; test compatibility before use.

Official setup references:
https://render.com/docs/your-first-deploy
https://render.com/docs/web-services
https://render.com/docs/free
https://github.com/metaapi/metaapi-python-sdk/blob/main/examples/stream_quotes/stream_quotes.py
https://support.google.com/chrome/answer/9658361
