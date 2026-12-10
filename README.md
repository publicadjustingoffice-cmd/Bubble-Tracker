# Bubble V2 — KOL squad

Multi-wallet, read-only Solana monitor. Default tracked wallets:
`2fg5QD1eD7rzNNCsvnhmXFm5hqNgwTTG8p7kQ6f3rx6f`

`5B52w1ZW9tuwUduueP5J7HXz5AcGfruGoX6YoAudvyxG`

## Update existing Railway deployment

1. Make sure your existing service has a persistent volume mounted at `/data`. If not, the current deployment’s local database may be lost when Railway redeploys. Back up important existing records first.
2. Replace `app.py` and `dashboard.html` at the root of the existing GitHub repository. Keep the same Railway service and variables. Optionally replace `test_tracker.py`, `README.md`, and `TEST_RESULTS.txt` too.
3. Commit the changes. Railway should redeploy automatically if automatic deployments are enabled. Open the same dashboard URL and verify both KOLs show successful scans. Existing V1 database records and cursor are migrated in place if the persistent database is available. The second wallet starts from a fresh baseline.
4. Use Add wallet or Pause/Resume on the password-protected dashboard to manage up to 10 active wallets. Paused wallets keep their history; resuming attempts to catch up from the saved cursor. Two wallets buying the same mint within 60 seconds are highlighted in the dashboard. Each wallet is separately labeled in Telegram alerts.

Two wallets schedule 17,280 backup scans per day, plus WebSocket activity and decode requests. Rate limits may slow them down. The scanner still uses net-balance inference, not full instruction-level decoding.

## Start on your Mac

1. Unzip the project. Open Terminal and run `cd ` (with a space), drag the unzipped folder into Terminal, and press Return.
2. Run `python3 -m venv .venv && source .venv/bin/activate`.
3. Run `pip install -r requirements.txt`.
4. Run `python app.py` and open http://localhost:8080 in your browser. Keep Terminal open. The dashboard automatically refreshes its display every 3 seconds; the blockchain backup scan is scheduled every 10 seconds. The first successful scan sets a baseline, rather than sending old transactions as new alerts.

## Run 24/7 without keeping your Mac on

1. Create a **private** GitHub repository and upload the contents of this folder (including Dockerfile and requirements.txt). Do not upload secrets, `.env`, or `data`.
2. Create a Railway project at https://railway.com and deploy your GitHub repository. The included Dockerfile starts the server. Use one replica only; do not enable sleeping/serverless mode. A paid hosting plan may be necessary.
3. Add a persistent volume mounted at `/data` to retain the scan cursor, signatures and trades across restarts. Set `DATA_DIR=/data` in service Variables. Set a strong, unique `DASHBOARD_PASSWORD` before exposing the public domain. Set `PORT=8080` if needed. The public URL must use HTTPS.
4. Generate a public domain in Railway's Networking settings. Open it on your phone; use any username and the configured dashboard password when prompted. `/health` is intentionally public and reports only scan health. Set an independent uptime monitor to check `https://YOUR-DOMAIN/health` every minute (or your provider's minimum interval), and enable its phone alerts. A dead server cannot notify you itself.

## Telegram notifications

1. In Telegram, open https://t.me/BotFather and send `/newbot`. Create a bot and copy its token **privately**. Never share this token in a public repository or chat.
2. Open your new bot's chat and send `/start`.
3. To get your chat ID, run this in Terminal, replacing the placeholder with the token locally: `curl 'https://api.telegram.org/botYOUR_TOKEN/getUpdates'`. Find `message.chat.id` in the result. Keep the token private; it may be stored in shell history. You can instead use a trusted local script that reads the token interactively.
4. In Railway Variables set `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`. For local use, export those variables in Terminal before starting the app. The `.env.example` file is documentation only; the app reads environment variables directly.
5. Restart the service. You should receive a startup notification. Enable Telegram notifications and sounds in iPhone settings. Trades are recorded individually as detected net events; alerts group pending events with the same wallet, mint, direction and quote currency every ~3 seconds to reduce spam. Telegram alerts include chibi text emoticons; dashboard uses custom vector cat mascots.

## Verify the tracker

- Look for real successful scan records at approximately 10-second start intervals, not just page refreshes. Slow requests and rate limits can cause longer intervals. Successful scans should generally approach 360 per hour per active wallet when requests are fast. Check the actual timestamps and errors.
- Check pending decode count and compare recorded transaction signatures with https://solscan.io/account/2fg5QD1eD7rzNNCsvnhmXFm5hqNgwTTG8p7kQ6f3rx6f. The dashboard shows the latest 100 net trades, 30 signatures and 30 scans; the SQLite database retains all records.
- Run `python test_tracker.py` for offline tests. These use synthetic transactions and mocked RPC responses, not the real wallet. The app uses PublicNode's documented HTTP and WS endpoints. You can override `RPC_URL` and `WS_URL` if necessary.
- Watch the server for 24 hours, check alert delivery on your phone and compare all detected transactions with a trusted explorer. Test a restart and verify missed signatures recover from the persistent cursor. For a full audit download or inspect the SQLite DB on your server.

## Important limitations

The scanner collects new signatures that reference the configured address. The trade classifier estimates buys and sells using net token and quote balance changes and swap-like logs; it is not a full Pump.fun/PumpSwap/Raydium/Jupiter instruction decoder. Multiple swaps in one transaction can be merged or cancel; SOL amounts may include account rent/tips and other balance changes. Token-to-token swaps without supported quote currencies may be missed. Trades made from other wallets will not be observed. No minimum purchase filter is used. Pending transactions retry; free RPC may throttle, be incomplete or lose historical availability. The scanner does not advance its saved cursor if an existing anchor cannot be found. Initial startup deliberately establishes a baseline, not a historical trade import. A 100-page catch-up safety limit is in place. Telegram accepted messages can occasionally duplicate after a crash between sending and saving notification status. The health endpoint verifies recent scans, not complete trade classification or phone delivery. Do not rely on this as an automated trading system.

No wallet private key or funds are needed. Keep the public dashboard password and bot token private. There is no automatic buying/selling. Live RPC access, actual wallet activity, and Telegram delivery have not been verified in the development environment. The tests validate only simulated behavior.
