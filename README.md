# Spreadex Executor

**English** · [Русский](README-ru.md)

Executor stores exchange credentials on your VPS and sends orders directly
to the exchange. You control it through your personal Telegram bot.

**[Installation](#from-installation-to-your-first-trade) · [Exchanges](#exchanges-on-a-personal-vps) · [Management](#managing-executor-on-your-vps) · [Updates](#updating-and-moving-to-another-vps) · [Troubleshooting](#troubleshooting)**

## Minimum VPS requirements

- **CPU and memory** — 1 vCPU and 1 GB RAM.
- **Storage** — 10 GB SSD.
- **Operating system** — Ubuntu 24.04 x86-64.
- **Network** — a static public IPv4 address.

We recommend a server in Tokyo to reduce network latency between your VPS and Spreadex.

Executor connects to Spreadex over outbound WSS and needs no inbound port.

## From installation to your first trade

1. Connect to your VPS over SSH. Create a personal Telegram bot through
   [@BotFather](https://t.me/BotFather) and have its token ready.

2. On Spreadex, open **Account → Trading → Set up your own server** and
   keep the setup window open.
   Open the official Spreadex Executor repository on GitHub using the address
   you verified independently. Open the latest stable release under
   [**Releases**](https://github.com/ndashnik/spreadex-executor/releases/latest).
   Copy the entire command under **Install** and run it in your VPS terminal.

   The command checks the installer signature before running the file with
   `sudo`. If verification fails, stop and check the release. Never run a
   downloaded installer directly. When prompted for the Owner ID, select
   **Copy Owner ID** under **1. Installation** on the site and paste the number
   into the terminal. The installer sets up Python 3, Docker and Compose
   if needed and pulls the image by digest.

   Enter your VPS IPv4 address. At **Telegram bot token**, paste the token
   once and press Enter. The mask `••••••••…` indicates that the field has
   a value. It stays the same regardless of input length.

   The installer checks the token directly with Telegram. Check the bot name
   shown after **Telegram bot verified**. If the token is invalid, the installer
   asks for it again. If the connection fails, it retries once.
   Executor starts from `/opt/spreadex-executor`.
   [Troubleshooting](#troubleshooting)

3. Wait for **Spreadex Executor is running**. If you see **TELEGRAM**, copy
   the entire line starting with `/start`, including the code. Send it in a
   private chat with your bot and wait for confirmation. If you tap Start
   without a code or send an incorrect code, the bot explains how to try again.
   An already linked bot does not need another code.
   In **2. Registration**, paste the Executor public key into the website and
   select **Register server**. The setup window advances to **3. Activation**.

4. **Activate your server.** You can connect exchanges later. If you have
   already added keys, Executor checks them during activation. If a check fails,
   follow the website prompt to correct the key permissions or allowed IPs
   on the exchange. [Recheck the key](#checking-or-replacing-credentials)
   on the new VPS, then retry activation.

   If you are switching servers, close managed positions on your current server,
   cancel open orders, and complete reconciliation. If you are moving from
   Spreadex hosting, disconnect your previous accounts in **Account → Trading**.
   The setup window checks for the new server automatically while it is open.
   When it shows **Server online**, check the sender listed above **Send
   Telegram code**. The Spreadex bot sends your first code. When you replace
   a VPS, the bot linked to the previous server sends it. Select the button
   and open the indicated chat.

   Compare the **New server ID** on the website with the one in Telegram.
   If they match, tap **Copy code** in the message. On the Spreadex website,
   go to **3. Activation**, paste the code into **Activation code** and select
   **Activate server**. The code is valid for 5 minutes. Do not send it in chat.
   You can enter the code immediately. The countdown on the button shows
   when you can request another code.

5. Create an exchange key with read and trade permissions. Disable withdrawals
   and transfers. Restrict the key to your VPS IP if the exchange supports it.
   In **Account → Trading**, select the IP above the add-account command to
   copy the address you entered during installation.

   In **Account → Trading**, copy the command under
   **Connect your first exchange** and run it in your VPS terminal.

   ```bash
   sudo spreadex add-account
   ```

   Choose the exchange by number. Press Enter to use the suggested account
   name or enter your own (up to 80 characters). If the name contains invalid
   characters, the wizard asks for it again before requesting credentials.

   The exchange number and account name are visible. All other fields show
   only `••••••••…`, including wallet addresses and account indices. Wait for each field name to
   appear, paste its value and press Enter. If the wizard cannot read a key,
   enter `y` at `Try again?` and re-enter your credentials.

   The wizard checks your credentials with the exchange. If a check starts too soon, it
   waits once without asking for the keys again. After connecting, enter
   `y` to add another exchange or press Enter to finish.
   If the command asks for `--exchange` or `--label`,
   [update Executor](#updating-and-moving-to-another-vps) and try again.
   The first exchange appears automatically in **Account → Trading**.
   After adding more accounts, return to the website tab or select **Refresh**.

6. Set up a trade on the website. Unless it fits your approval limits (see below),
   your personal bot asks for confirmation. Check both accounts, instruments,
   sizes, and the **price ratio**. With `1:1`, Executor compares prices directly.
   With `1:1000`, it multiplies the first instrument’s price (🟢) by 1000
   before comparing prices. The message keeps the terms and your decision.

   - **Approve** in the bot authorizes the request. If the website is still
     waiting, it continues automatically. Approval does not guarantee a fill.
   - **Reject** in the bot declines only this request. An existing order can
     still fill on its previous terms. Open positions stay open.
   - **Cancel** on the website stops waiting. To decline the request, tap
     **Reject** in the bot.

   If you approve an entry at 0.47%, you can raise the trigger to 0.6% and
   bring it back to 0.47% without another tap. Lowering it below 0.47%,
   increasing slippage or portion size, or switching portion modes requires
   approval even if you set automatic size and leverage limits.

## Troubleshooting

<details>
<summary>I pasted the token twice or used the wrong bot</summary>

If you see `Invalid Telegram bot token`, wait for the next prompt, paste
the token from [@BotFather](https://t.me/BotFather) once and press Enter. The mask `••••••••…`
appears as soon as you paste.

If **Telegram bot verified** shows the wrong bot, do not send it the code.
Before linking Telegram, you can repeat the installation with the same
Owner ID and enter the correct token. After linking, run
[`sudo spreadex change-token`](#managing-executor-on-your-vps).

</details>

<details>
<summary>I lost the /start code or the bot rejected it</summary>

If Telegram is still unlinked, repeat the installation on the same VPS
with the same Owner ID. Press Enter to keep the saved token. Send your
personal bot the entire new `/start` line, including the code. The old
code expires when a new one is issued. If the terminal says
`Telegram is already linked`, send the bot `/menu`.

</details>

<details>
<summary>My bot does not reply or my activation code has not arrived</summary>

Check the bot name shown after **Telegram bot verified**. Wait for
**Spreadex Executor is running** and send the command in a private chat.
If the installer could not reach Telegram, check that the VPS can reach
`api.telegram.org` and repeat the installation.

Request the activation code on the website. The Spreadex bot sends your
first code. When you replace a VPS, the personal bot on your previous
server sends it. Check the sender above **Send Telegram code**.

</details>

<details>
<summary>I closed the terminal or lost my SSH connection during setup</summary>

Reconnect to your VPS and repeat the installation. If the previous process
is still running, wait for it to finish. If database setup was interrupted,
the installer reads the saved settings and checks the migration history.

If `sudo spreadex update` was interrupted, follow the
[update and restore instructions](#updating-and-moving-to-another-vps).

</details>

<details>
<summary>I entered the wrong Owner ID or IPv4 address</summary>

If you see `Invalid owner ID` or `Invalid static IPv4 address`, repeat the
installation. Copy the Owner ID from the setup window and check the
static public IPv4 address in your VPS provider's dashboard.

Repeating setup cannot change a saved Owner ID or IP address. If you see
`This installation belongs to another owner`, check that you are using
the correct Spreadex account and VPS. If the problem persists, contact
support. Keep the installation directory and Docker volumes intact.

</details>

<details>
<summary>How do I repeat setup and keep my data?</summary>

Run **Install** from the latest official
[release](https://github.com/ndashnik/spreadex-executor/releases/latest)
on the same VPS with the same Owner ID. Stop if the signature check fails.
Setup keeps the installed version, exchange credentials and journal.
Before linking Telegram, enter a new token or press Enter to keep the saved one.

For a source build, run `sudo bash manage.sh install IMAGE` again from
the installation directory, using the original image name and tag.

</details>

<details>
<summary>The website cannot connect to my server</summary>

In **Registration**, make sure you pasted the entire public key including
`BEGIN` and `END` and selected **Register server**. Send your personal bot
`/menu`. If you disabled Spreadex and want to reconnect, tap **Connect Spreadex**.

Run [`sudo spreadex status`](#managing-executor-on-your-vps) on your VPS.
Wait for both services to show `healthy` and for `Spreadex: connected`,
then select **Refresh** on the website. If startup failed, open the installation
directory (`/opt/spreadex-executor` for release installations) and run
`sudo docker compose logs --tail 50 executor postgres`.
Keep logs, `.env`, tokens and pairing codes private.

</details>

## Exchanges on a personal VPS

| Exchange | Required access |
| --- | --- |
| Binance, Bybit, Gate, KuCoin, MEXC, OKX | Use a key with read and trade permissions. Executor verifies that withdrawals are disabled. |
| Aster, Hyperliquid | For Aster, use a Pro API wallet with withdrawals disabled. For Hyperliquid, use an approved agent wallet key. |
| Bitget | Use a key with trade and account read permissions. Disable withdrawals and transfers in Bitget. Executor verifies the withdrawal restriction for UTA keys. For Classic keys, the website shows “Withdrawal permissions unknown”. |
| GRVT | Create a [Trading Account API key](https://help.grvt.io/en/articles/9614688-what-are-api-keys) with only `View` and `Trade`. Disable `Transfer` and restrict access to your VPS IP. The website shows “Withdrawal permissions unknown”. |
| Lighter Core | Restrict the API key to specific spot or perp markets in Lighter. This disables withdrawals and transfers. An IP restriction or expiration date alone is insufficient. |
| Lighter on Robinhood Chain | Use a Robinhood Chain trading API key. The website shows “Withdrawal permissions unknown”. |
| Phemex | Select `Read & Trade` and disable withdrawals on the exchange. The website shows “Withdrawal permissions unknown”. |
| Kraken | For linear `PF_` perpetuals, create a Kraken Futures key with General API set to `Full Access` and Withdrawal API set to `No Access`. Executor checks the permissions and account ID. New positions use isolated margin. |
| Binance Alpha | Use a Binance browser session. See the setup steps below. |

For **GRVT**, enter the API key, Trading Account ID, and the address and private
key of the dedicated API signer on your VPS. **Never enter your main wallet's
private key.** Executor checks the account ID and verifies that the private key
matches the address you entered. Check the signer's permissions in GRVT because
the login response does not list them.

For Lighter Core, first set the allowed markets through the Lighter API and sign
the change with your main wallet. On the VPS, choose **Lighter Core** and enter
the account index, API key index, and API public and private keys. Keep your main
wallet key with you. When rotating the API key, reapply the market restrictions
and include every market where you have an open position.
[How to set Lighter key restrictions](https://docs.lighter.xyz/developers/integration-guides/api-keys#api-key-restrictions)

For Lighter on Robinhood Chain, choose **Lighter on Robinhood Chain** and enter the account
index, API key index, and API public and private keys for that network.

Choose **ECDSA** when creating new keys on either network. Paste the full public key
into **API public key**. Executor calculates the shorter address used by Lighter.

### Binance Alpha

Open Binance Alpha in your browser and go to the **Network** tab in developer
tools. Filter for `get-listen-key`, refresh the page, and choose **Copy as cURL (bash)**
on the matching request. Run the account wizard on your VPS and choose
**Binance Alpha**. Paste the cURL request into the hidden input, then press
Enter on an empty line.
It contains your browser session. Enter it only on your VPS. Binance controls
the withdrawal settings. When the session expires, check the account name
in your personal bot's message, for example **Binance Alpha · Balpha1**.
Copy the command from the message, run it on your VPS and paste
a fresh cURL request for the same account. If deals remain paused after the
session is restored, run the `recheck-account` command from the new message.
You can run `sudo spreadex` from any directory. For `sudo bash manage.sh`,
open the installation directory first.

## Managing Executor on your VPS

Run these commands from any directory on your VPS after a release installation.
For a [source build](#build-the-image-from-source), open the installation
directory and replace `sudo spreadex` with `sudo bash manage.sh`.

| Task | Command |
| --- | --- |
| Check status | `sudo spreadex status` |
| Change the Telegram token | `sudo spreadex change-token` |
| [Open the controls in Telegram](#personal-bot-controls) | Send your bot `/menu` |
| Disconnect or reconnect Spreadex | `sudo spreadex disable` or `sudo spreadex enable` |
| [Add an exchange](#exchanges-on-a-personal-vps) | `sudo spreadex add-account` |
| [Check or replace keys](#checking-or-replacing-credentials) | `sudo spreadex recheck-account` or `sudo spreadex rotate-account` |

**Check status.** Start with the Executor, PostgreSQL and Spreadex lines.
`disabled` means you switched off access. If you see `disconnected`, check
the network. `Configured IPv4` shows the address you entered during setup.
`verified` means Telegram accepted the token. `linked` means you paired a chat.
If verification is unavailable, try again later.

After you install the timer, the `Auto-update` line shows the setting from
your personal bot (`on` or `off`). If it says `unavailable`, check whether
Executor is running.

**Change a token after pairing.** If someone else has the token or the bot
reports another connection, revoke the old token in [@BotFather](https://t.me/BotFather).
Run `sudo spreadex change-token`, paste the new token once and press Enter.
Check the bot name.

- For the same bot, your chat and limits stay in place.
- To switch bots, use a dedicated bot with no other connections. Within two
  minutes, send the entire `/start` line from the terminal to the new bot in
  a private chat from your linked Telegram account. You can cancel with Ctrl+C
  before confirmation.

Executor restarts briefly after verification. Send the bot `/menu`.
If startup fails, the command tries to restore the previous settings.
A revoked token stays invalid. Check `sudo spreadex status` and repeat
the change with a valid token.

If the command is missing, [refresh the VPS commands](#updating-and-moving-to-another-vps).

## Personal bot controls

In your personal bot chat, select **Menu → Open controls** or send `/menu`.
The bot shows the connection status and the number of active deals. If you
set limits, it also shows the limit per exchange, the amount used and the
maximum leverage. **Used** includes approved USD orders for ongoing deals,
including unfilled amounts. Check the exchange for current position values.
If the summary fails to load, the bot still offers **Disconnect Spreadex**.

In an approval request, 🟢 means buy and 🔴 means sell. “Size per exchange”
applies to each exchange. If the amounts differ, the bot shows each amount
next to its matching color.

Executor reconnects automatically. Your personal bot stays silent during
disconnects and recoveries. It can notify you about new releases. Compatible
updates are optional. If your protocol is outdated, update to reconnect.

For an official installation, run `sudo spreadex update` on your VPS when no
orders are being processed. If the message also mentions **Install**, check
the updated version with `sudo spreadex status`. If it matches the message,
run **Install** from the linked release with your existing Owner ID to refresh
the management commands on your VPS. If a newer version was installed, use
**Install** only from that version's release once it is published.
With [auto-update](#updating-and-moving-to-another-vps) on, the bot waits for the new image.
If the server keeps requesting a protocol update for 20 minutes, your personal bot
prompts you once to check `sudo spreadex status`. After the image updates, the bot
still tells you if you need to run **Install**.
For a source build, follow the [manual update instructions](#updating-and-moving-to-another-vps).

If you have an open position and trading notifications enabled, the Spreadex
bot warns you after 5 minutes offline and tells you when the connection returns.

If **Account → Trading** shows **Server offline** or cannot check the server
connection, send `/menu` to your personal bot. If Spreadex is off and you
want to reconnect, tap **Connect Spreadex**. If it is already on or the bot
does not respond, run `sudo spreadex status` on your VPS. Then select
**Refresh** on the website.

- **🔌 Disconnect Spreadex** closes the connection, blocks new submissions and
  retries, and cancels pending leverage requests. Orders already sent can still
  fill. Executor can finish reconciling or cancelling them. Manage open positions
  on the exchange. **✅ Connect Spreadex** keeps your existing approvals.
  Use **Back** or `/menu` to check the connection. After a disconnect, use
  the latest **Connect** button. The bot resends requests that still need
  your decision.

  If the bot is unavailable, disconnect Spreadex from the VPS terminal.
  This works even while the account wizard is open, as long as Executor is running.

  ```bash
  sudo spreadex disable
  ```

  Run `sudo spreadex enable` to reconnect. For source builds, replace
  `sudo spreadex` with `sudo bash manage.sh` in the installation directory.

- Select **⚙️ Limits without confirmation** and send two numbers separated by
  a space. For example, `10000 5` means $10,000 in total and up to 5x leverage.
  Check the summary and tap **Save** on the latest proposal. The bot shows
  the current settings. **🔒 Always ask for confirmation** appears only when
  auto-approval is enabled and disables it immediately. **Back** and **Cancel**
  leave your settings unchanged. If the bot cannot confirm a change,
  check the current limits in the panel before trying again.

  New numbers or a disconnect discard an unsaved proposal. Saved limits
  stay in effect. You can change them while Spreadex is disconnected.

  The per-exchange limit is shared across all deals. Each order counts at the
  larger of its two approved amounts. For example, $5,000 on each side counts
  as $5,000. Closing a deal frees that amount, but the opening still counts
  toward the 24-hour limit from the time of approval.

  A one-time opening sized in USD needs no confirmation if each
  perp leg's leverage is within the limit, it fits the total together with the
  approved openings of your unfinished deals, and the openings approved over
  the last 24 hours stay within three times the limit. When only the 24-hour
  cap is exceeded, the bot shows it in the approval request.
  A continuous order always asks.
  Leverage changes within the configured limit need no confirmation.

  Connecting an existing position always requires your confirmation in the
  personal bot, regardless of your limits. Check both exchanges, pairs,
  accounts, and the price ratio. Connecting a position does not consume the
  allowance for new openings.

- **🌐 Language** switches the bot between English, Russian, Spanish,
  Japanese, Ukrainian, and Hindi. The bot starts in your Telegram language,
  or in English if Telegram uses another one.

The VPS checks each new entry against its own quotes before sending it. The
volume of one order's repeated entries is capped; past the cap its entries
stop. The position stays, exits keep working, and a top-up opens more.

`EXECUTOR_LOG_LEVEL` sets the verbosity of local logs.

An archived position becomes available for a new deal once Spreadex records its
latest reviewed balances and Executor releases ownership.

## Checking or replacing credentials

For a release installation, run these commands from any directory on the VPS.
For a source build, replace `sudo spreadex` with `sudo bash manage.sh` and run
from the installation directory. Choose the account by number or press Enter to exit.

To check the current key and reconcile outstanding orders, run

```bash
sudo spreadex recheck-account
```

If an account needs attention, copy the check command next to it on the website
and run it on your VPS. The account is already selected. For an expired Binance
Alpha session, the button copies the renewal command. Enter the new session
data only in your VPS terminal.

To replace a key or renew a browser session, run

```bash
sudo spreadex rotate-account
```

A replacement key must belong to the same account and cover the markets of
active authorizations, open positions, and unreconciled orders. If the
exchange does not return an account ID (as can happen with Phemex),
finish trading and reconciliation, then cancel any pending authorizations or
wait for them to expire. If orders still need
reconciliation after replacement, run `recheck-account` again.

After a successful replacement, Executor clears the old key from its active
database. Revoke it on the exchange too. For Binance Alpha, end the previous
session. If the new key fails verification, Executor keeps the old key.

Commands from your bot include `--account ID` to select the account directly.
Check the account name in the terminal before entering credentials. If
disconnection is pending, replacing the key allows reconciliation to finish.
Executor then disconnects the account and removes the replacement key from
its active database. If a recheck leaves orders unresolved, check their
status on the exchange.

For scripts, use `docker compose exec -T` to get JSON output from
`recheck-account --account ID`. Pass a private UTF-8 JSON file with `--file`.
Use `--exchange` and `--label` to add an account or `--account ID` to replace
its keys. Executor checks the fields before submission. File commands return
JSON on success and exit without prompting or resubmitting on error.

**Disconnecting an account**

```bash
sudo spreadex disconnect-account
```

Choose the account by number and check its name. Type `yes` to disconnect
or press Enter to cancel. Even with `--account ID`, confirmation is required.
Executor stops managing both legs of each affected deal.
**Positions and orders stay on the exchanges.** Executor removes credentials
from the active database once any outstanding orders have been reconciled.
Backups may still contain encrypted copies. After disconnection, revoke
the key on the exchange. For Binance Alpha, end the Binance session you used.

## Returning to Spreadex servers

1. Close positions and cancel active orders. Keep your VPS connected.
2. On the website, open **Account → Trading → Return to Spreadex servers**
   and select **Send Telegram code**.
3. Check that your personal bot's message says you are returning to Spreadex.
   Enter the code on the website and confirm the switch.
4. Once the site shows Spreadex servers as current, select **Disconnect Spreadex**
   in your personal bot. Your keys stay on the VPS. Revoke them on the exchanges
   and add new keys on the website.

If the code doesn't arrive, check the connection and Executor version on your VPS.
Contact support if you've lost access to the VPS. The switch never happens automatically.

## Updating and moving to another VPS

Compatible updates are optional. You can skip a release that adds an exchange
you don't use. If the wizard doesn't list an exchange you need, check whether
a newer release supports it.

**Auto-update** is off by default. After an official installation, send
`/menu` to your personal bot and tap **🔄 Auto-update · Off**. The button
will show **On ✅**. Tap it again to turn auto-update off. The setting survives
restarts and applies even when you disconnect Spreadex.

Every 10 minutes your VPS checks the signed release list and runs the standard
update when a newer version is available. You can leave positions open.
The VPS retries in one minute if Executor is processing orders, handling
a stop-loss or ADL, reducing or rebalancing a position, unwinding an entry,
or reconciling orders or positions. This includes pauses between portions
of a closing order while the exit condition still holds.
**During the restart, Executor cannot submit orders, including stops.**
If Engine records a stop during a planned update, it resumes the exit after
reconnection and reconciliation, even if the price has moved back.

If the update is interrupted, your VPS continues it within 10 minutes. If the
new version does not start, the VPS keeps retrying and installs a corrected
release as soon as one is available. Check the state with `sudo spreadex status`.
If you prefer not to wait, you can
[restore the previous version](#recover-from-an-interrupted-update). Then turn
auto-update off in the bot right away, or the VPS will install the new version again.

If the button is missing, update the image manually and repeat **Install**
from that same release with your existing Owner ID to install the systemd timer
on your VPS. If you see `Auto-update unavailable`, you can still finish
pairing Telegram. Check systemd and repeat **Install** from that same release.
Source installations use manual updates.

**To update an official installation manually**, run this command on your VPS.

```bash
sudo spreadex update
```

Manual image selection is disabled. The command selects an update from the
signed release list and checks the image while Executor is running.
It then backs up the database, runs migrations, and starts
the new version with your exchange keys, settings, journal, and current
Spreadex access setting. If orders still need reconciliation, wait and run the
command again. Exchange positions and orders stay on the exchange during the
short restart. You can retry with the same command after an interruption. Once
a backup exists, the command can select a corrected signed release that includes
the migrations already applied to your journal.

After a successful update, the command removes earlier official images and old
database backups to free disk space. The backup made during this update stays in
`backups/`. If the update does not finish, nothing is removed. Remove images you
built from source yourself.

For a source installation, build the new source version with a distinct tag and
pass that tag to `sudo bash manage.sh update IMAGE` from your installation
directory. The installation directory holds your local configuration and must
stay in place.

**Get new VPS commands.** `sudo spreadex update` updates the image and keeps
your local `manage.sh` and `compose.yml`. If a command is missing after updating,
repeat **Install** from the same [release](https://github.com/ndashnik/spreadex-executor/releases)
with the same Owner ID. When the images match, the signed installer refreshes
`manage.sh`, keeping your Telegram pairing, settings and data.
The PostgreSQL image is updated separately.

### Recover from an interrupted update

If you used the release command, run this command to restore after an
interrupted update. It works from any directory on the VPS.

```bash
sudo spreadex restore
```

For a source installation, run `sudo bash manage.sh restore` from the
installation directory. If the interruption occurred before the backup
completed, the previous image resumes with the current journal. If migration
may have started and the new image has yet to start, restore checks and reloads
the backup. After the new image reaches startup, restore keeps the current
journal and requires a matching schema. If the schema changed, use a corrected
release that supports the current journal. If you used the release command,
rerun the `update` command above. For a source installation, build the corrected
image and run `sudo bash manage.sh update IMAGE` from your installation directory.

### Move to another VPS

Moving to another VPS requires both Docker volumes. The `.dump` file in
`backups/` supports update recovery. It excludes PostgreSQL roles and the keys
stored in the `identity` volume.

Keep the static IPv4 address. Finish any interrupted
update and run `sudo docker compose stop` on the old VPS. Transfer the installation
directory privately, including `.env`, `engine.pub`, and `.executor-update/`, along
with both Docker volumes, `postgres` and `identity`. Preserve file permissions
and the Compose project name. Transfer the image as well.
For a release installation, keep the path `/opt/spreadex-executor` and recreate
the shortcut on the new VPS if it is missing.

```bash
sudo ln -sT /opt/spreadex-executor/manage.sh /usr/local/bin/spreadex
```

Assign the original IPv4 address to the new VPS, run `sudo docker compose up -d`,
and check positions and orders on the exchange. Disable Spreadex in the bot
before stopping the old VPS if you want it to stay off after the move.
If you used auto-update, repeat **Install** for the installed release on the
new VPS. The setting travels with the `identity` volume. Each VPS needs its
own systemd timer.

## Build the image from source

Install `python3`, `docker.io` and `docker-compose-v2` on Ubuntu. From the release source
directory on your VPS, run:

```bash
sudo docker build --pull --no-cache --platform linux/amd64 -t spreadex-executor:0.1.4 .
```

Save `engine.pub` from the same trusted GitHub release in that directory and
run `sudo bash manage.sh install spreadex-executor:0.1.4`. Enter the Owner ID from
**Set up your own server**, your VPS IPv4 address, the WSS address from the
release and your Telegram bot token. Link your bot, register the public key and
activate the server as described above.

For a source build, run commands from the installation directory on your VPS.
If you copy a command from the website, replace only `sudo spreadex` with
`sudo bash manage.sh`. Keep all arguments, including `--account` if present.

| Action | Command |
| --- | --- |
| Add an exchange | `sudo bash manage.sh add-account` |
| Check the connection | `sudo bash manage.sh recheck-account` |
| Replace keys | `sudo bash manage.sh rotate-account` |

[License: PolyForm Shield 1.0.0](LICENSE) · [Security and revoking access](SECURITY.md) · [Third-party licenses](licenses/THIRD-PARTY.md)
