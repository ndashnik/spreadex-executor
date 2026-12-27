# Spreadex Executor security

**English** · [Русский](SECURITY-ru.md)

## Where credentials are stored and what Spreadex sees

Enter exchange credentials on your VPS. Executor encrypts them and stores them
in a local PostgreSQL database. The decryption key stays on the same VPS in
the `identity` volume, outside the database. Encryption protects database dumps
and backups; anyone with root access to the VPS can read both.

Executor clears old credentials from its active database on successful
replacement. Disconnection clears credentials once reconciliation finishes.
Older backups may still contain encrypted copies.
Revoke the key on the exchange or end the Binance session used for Binance Alpha.

Executor uses the credentials to make direct requests to the exchange. Over the
trading connection, Spreadex sees the exchange, account label and ID, permission
check results, managed positions, and order fills. While the trading panel is
open, Spreadex also receives the selected account's available balance to show it
to you. Exchange credentials stay on your VPS. For a refused order, Spreadex receives its category and a known error
code; the exchange's error text stays on the VPS.

Executor sends metrics on VPS resource usage, latency, and order execution
to Spreadex to help improve service performance and stability.

Protect access to your VPS, Docker, personal bot, and Telegram account. Through
the bot, your Telegram account approves openings, changes approval limits,
connects Spreadex, and controls auto-update. A stolen bot token lets someone impersonate the bot, read
your messages to it, and send buttons that perform these actions when pressed.
Keep `.env`, backups, the bot token, and the `identity` volume private. Restrict
access to the settings file to its owner, either the service user or root.
Access to the local operator socket grants control over Executor.

## First installation and updates

Verify the official GitHub repository address independently and copy the
**Install** command only from its release page. Anyone who can replace the
command can also replace its verification key. Keep the repository address
bookmarked. The Spreadex website supplies only your numeric Owner ID for
installation. Enter it when the installer prompts you.

The command installs curl and OpenSSL from Ubuntu if needed. OpenSSL checks
the exact installer against the Ed25519 key and signature in the command
before the installer can run as root. The signature covers the Docker image
digest, Spreadex WSS address and public key, and the update URL and public key.
Source builds rely on the source and connection settings from the trusted release.

On official installations, `sudo spreadex update` accepts only images from
the verified release list. The signed installer pins the list URL and public
key. If either value in `.env` is missing or differs, the update stops before
contacting Docker. Only source builds allow manual image selection.

[Auto-update](README.md#updating-and-moving-to-another-vps) is off by default.
Enabling it in your paired private chat authorizes the VPS to install future
signed releases without asking you each time. The installer sets up a systemd
timer. The bot changes only a local setting and has no Docker or `sudo` access.
Engine can defer a restart for the current connection. It cannot enable updates,
choose the image, or supply a shell command to the VPS.

Lighter requests are signed by a prebuilt native library from the `lighter-sdk`
package, pinned by hash in `requirements.lock`; its source is not part of Executor.
[Installation instructions](README.md)

## Approvals and protective limits

Spreadex decides when to enter and exit and sends signed commands. Executor
checks the accounts, instruments, size and leverage against the authorization
for each order. You can approve openings individually in your personal bot
or set [limits without confirmation](README.md#personal-bot-controls).
For an active entry, lowering the trigger below the approved threshold,
increasing slippage or portion size, or switching portion modes requires
your approval even within those automatic limits.
Only you add keys, change approval limits, disconnect Spreadex and authorize auto-update.

Executor also has protective limits:

- Connecting an existing position always requires your confirmation in the
  personal bot, regardless of position size or leverage.
- For new openings, automatic approval applies only to one-time orders sized
  in USD, up to a daily amount. Beyond that, and for every continuous order,
  the bot asks you.
- The volume of one order's repeated entries is capped.
- Before granting a new BinAlpha approval, Executor checks the ticker and
  token ID against Binance data. It caches the token list for up to 10 minutes.
  If verification fails, Executor withholds the new approval. Closing an
  existing position does not require this check.
- Before each entry, Executor checks each order's price and size against its
  own fresh quotes. For a pair it also checks the active spread threshold
  with the local quote tolerance. This check cannot guarantee a market fill price.

If a response is lost, Executor keeps the reservation and reconciles the order,
including after a restart. Full logs remain on the VPS.

## Limiting and revoking access

- Disable withdrawals and transfers. Restrict key access to your VPS IP
  address where the exchange supports it. Lighter Core
  requires a market-restricted API key. GRVT requires a Trading Account key
  and a dedicated signer. Limit the key to View and Trade.
  For Bitget Classic, GRVT, Lighter on
  Robinhood Chain, and Phemex, Executor reports that withdrawal permissions are unknown.
  For Binance Alpha, permissions depend on the Binance session. [Exchange requirements](README.md)
- **🔌 Disconnect Spreadex** in your personal bot blocks new orders, retries
  and approvals. It cancels unsent leverage changes and closes the connection.
  Executor can still check results and finish cancelling an order it has already sent.
  To close open positions, use the exchange. If the bot is unavailable, run
  `sudo docker compose exec executor spreadex-executor disable` from your
  installation directory.
- If you lose control of your VPS or bot, revoke affected API keys on the exchange,
  end any Binance Alpha session you used, and replace the bot token. Check your
  open positions and orders on the exchange.

Report security issues privately to support through the Spreadex website. Include
the version, the affected feature, and reproduction steps using synthetic data.
Keep credentials, tokens, sessions, and logs with account data on your server.
