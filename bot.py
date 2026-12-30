"""Owner-only Telegram control. This client never sends exchange credentials.

One panel switches Spreadex on or off, sets the limits within which new
authorizations need no tap, and picks the bot's language. Everything else the
bot sends is a request for the owner's decision or a notice about this server.
"""
import asyncio
import re
import secrets
from contextlib import suppress
from decimal import Decimal
from functools import cache
from html import escape
from importlib.metadata import version
from pathlib import Path

import aiohttp

from executor.bot_texts import TEXTS, placement_code_message
from executor.common.availability import AvailabilityLog, failure_reason
from executor.instructions import AUTO_APPROVAL_DAILY_LIMITS, LEVERAGE_MAX
from executor.models import MARKET_PERP, MARKET_SPOT, exchange_name
from executor.protocol import GuardPublicError
from executor.updates import UpdateNotice, recorded_version, release_version

TOKEN_CONFLICT = "token_conflict"
UPDATE_REQUIRED = "update_required"
_LIMITS = re.compile(r"^\s*(\d{1,12}(?:[.,]\d{1,2})?)\s+(\d{1,2})\s*[xх]?\s*$", re.IGNORECASE)
_POLL_SECONDS = 2
_MENU_RETRY_SECONDS = 60


class TokenConflict(RuntimeError):
    """Another client polls this bot or a webhook is set."""


def _money(value) -> str:
    return f"{Decimal(str(value)):,.2f}".rstrip("0").rstrip(".").replace(",", " ")


def parse_limits(text: str) -> tuple[Decimal, int] | None:
    match = _LIMITS.match(text)
    if match is None:
        return None
    limit, leverage = Decimal(match[1].replace(",", ".")), int(match[2])
    return (limit, leverage) if limit > 0 and 1 <= leverage <= LEVERAGE_MAX else None


def bot_language(code) -> str:
    """The bot language for a Telegram profile tag such as ``es-ES``."""
    base = str(code or "").lower().replace("_", "-").split("-", 1)[0]
    return base if base in TEXTS else "en"


def _limit_values(t, limit, leverage, *, used=None) -> str:
    lines = [t["limit_amount"].format(limit=_money(limit))]
    if used is not None:
        lines.append(t["limit_used"].format(usd=_money(used)))
    lines.append(t["max_leverage"].format(leverage=leverage))
    return "\n".join(lines)


def panel_text(status, language) -> str:
    t = TEXTS[language]
    link = (t["link_off"] if not status["engineEnabled"]
            else t["link_on"] if status["connected"] else t["link_lost"])
    deals = t["open_deals"].format(deals=status["deals"])
    limit = status["approvalLimitUsd"]
    if limit is None:
        approved = t["approved_usd"].format(usd=_money(status["openUsd"]))
        return "\n".join((link, t["approve_each"], deals, approved))
    limits = _limit_values(t, limit, status["approvalMaxLeverage"], used=status["openUsd"])
    return "\n".join((link, deals, limits))


def _approval_number(value, language: str, *, group_thousands: bool = True) -> str:
    # Never round two distinct limits to the same displayed amount.
    number = format(Decimal(str(value)), ",f" if group_thousands else "f").replace(",", " ")
    if "." in number:
        number = number.rstrip("0").rstrip(".")
    return number.replace(".", ",") if language in {"ru", "uk", "es"} else number


def _card_field(value: str) -> str:
    # Keep user labels and tickers on one line without direction overrides or markup.
    plain = "".join(char if char.isprintable() else " " for char in value)
    return escape(" ".join(plain.split()), quote=False)


def _approval_pair(leg, texts, same_exchange: bool) -> str:
    base, quote, market = leg["baseAsset"], leg["quoteAsset"], leg["market"]
    pair = f"{base}/{quote}"
    if market == MARKET_SPOT or (same_exchange and market == MARKET_PERP):
        pair += f" ({texts[market]})"
    if market == MARKET_PERP:
        # Hide only exact pair spellings. ETHFI and ETH share a prefix.
        symbol = leg["rawSymbol"]
        if symbol.upper() not in (base, base + quote, f"{base}_{quote}", f"{base}-{quote}",
                                  f"{base}-{quote}-SWAP", f"{base}{quote}M"):
            pair += f" · {symbol}"
    return _card_field(pair)


def _approval_amount(row, role: str, language: str) -> str:
    params = row["open_params"]
    size = params["size"]
    value = size[role + "Value"]
    if size["unit"] == "usd":
        amount = _approval_number(value, language)
        return f"{amount} $" if language in {"ru", "uk", "es"} else f"${amount}"
    if params["budget"] != "position":
        # A renewed token order includes the quantity it already opened.
        key = role + "Qty"
        prior = (row.get("allowance_base") or {}).get(key, 0)
        value = Decimal(str(row["open_target"][key])) + Decimal(str(prior))
    return f"{_approval_number(value, language)} {_card_field(row[role + '_leg']['baseAsset'])}"


def approval_text(row, language) -> str:
    """Telegram HTML for one immutable proposal. Only the button carries its ID."""
    t = TEXTS[language]
    buy, sell, params = row["buy_leg"], row["sell_leg"], row["open_params"]
    same_exchange = buy["exchange"] == sell["exchange"]
    labels = {role: _card_field(row[role + "_account_label"]) for role in ("buy", "sell")}
    if labels["buy"].casefold() == labels["sell"].casefold() and row["buy_account_id"] != row["sell_account_id"]:
        for role in labels:
            labels[role] += " · " + row[role + "_account_id"][-6:]
    title = t["connect_position"] if params is None else t["confirm_deal"]
    if row.get("is_revision"):
        title = t["confirm_edit"]
    lines = [f"<b>{title}</b>", ""]
    margin = (params or {}).get("margin") or {}
    leverage = []
    for role, marker, leg in (("buy", "🟢", buy), ("sell", "🔴", sell)):
        exchange = _card_field(exchange_name(leg["exchange"], compact=True))
        pair = _approval_pair(leg, t, same_exchange)
        lines.append(f"{marker} {exchange} {pair} · {labels[role]}")
        if role in margin:
            venue = f"{marker} {exchange}" if same_exchange else exchange
            terms = margin[role]
            value = _approval_number(terms["leverage"], language) + "x"
            if terms.get("scope") == "account":
                value += " · " + _card_field(terms["mode"].capitalize())
            leverage.append(f"{t['leverage'].format(exchange=venue)}: <b>{value}</b>")
    ratio = _approval_number(row["anchor"]["value"], language, group_thousands=False)
    ratio_line = f"{t['price_ratio']}: <b>1:{ratio}</b>"
    if params is None:
        return "\n".join((*lines, "", ratio_line))

    left, right = (_approval_amount(row, role, language) for role in ("buy", "sell"))
    shared = left == right and not same_exchange
    size = t["size_per_exchange"] if shared else t["size"]
    if params["budget"] == "position":
        size = t["position_limit"]
    amount = left if shared else f"🟢 {left} · 🔴 {right}"
    spread = _approval_number(params["triggerSpreadPct"], language)
    slippage = _approval_number(params["slippagePct"], language)
    if params["manualPortionPct"] is not None:
        portion = f"{t['portion']}: <b>{_approval_number(params['manualPortionPct'], language)}%</b>"
    else:
        unit = "$" if params["size"]["unit"] == "usd" else " / ".join(dict.fromkeys(
            _card_field(leg["baseAsset"]) for leg in (buy, sell)))
        portion = f"{t['max_portion']}: <b>{_approval_number(params['orderLimit'], language)} {unit}</b>"
    lines.extend(["", f"{size}: <b>{amount}</b>", *leverage, ratio_line,
                  f"{t['entry_spread']}: <b>{spread}%</b>",
                  f"{t['slippage']}: <b>{slippage}%</b>", portion])
    return "\n".join(lines)


@cache
def _installed_version() -> str:
    return version("spreadex-executor")


def release_message(notice: UpdateNotice, t, *, installed: str, installer: str | None,
                    automatic: bool, official: bool | None, required: bool) -> str | None:
    update, install = notice.steps(installed, installer, automatic=automatic, official=official is True)
    if not (update or install):
        return None
    title = ("update_mandatory" if required else "update_available") if update else "update_installed"
    parts = [f"<b>{t[title].format(version=notice.version)}</b>"]
    if notice.description:
        parts.append(escape(notice.description, quote=False))
    parts.append(t["update_when"])
    if update:
        if official:
            parts.append("<code>sudo spreadex update</code>")
        elif official is False:
            parts.extend([t["update_source"], "<code>sudo bash manage.sh update IMAGE</code>"])
    if install:
        if update:
            # The signed channel can already contain a newer image than this announcement.
            parts.append("<code>sudo spreadex status</code>")
            parts.append(t["update_check"].format(version=notice.version))
        url = f"https://github.com/ndashnik/spreadex-executor/releases/tag/v{notice.version}"
        parts.append(t["update_install"].format(link=f'<a href="{url}">{t["update_release"]}</a>'))
    return "\n\n".join(parts)


class OwnerBot:
    def __init__(self, owner, token, *, release_updates: bool | None = None):
        if not token or "/" in token:
            raise ValueError("a local Telegram bot token is required")
        self.owner, self.token = owner, token
        self.release_updates = release_updates
        self._announced: tuple[int, ...] | None = None
        self._pending_marker: tuple[Path, str] | None = None
        self.session = None
        # Keep a decided ID (None) until the journal stops returning it.
        self.notified: dict[str, str | None] = {}
        self.token_conflict = False
        self._entering_limits = False
        self._limit_draft: tuple[str, tuple[Decimal, int]] | None = None
        # Buttons from an earlier process are not accepted after a restart.
        self._confirmation = secrets.token_hex(8)
        self.availability = AvailabilityLog("executor_owner_bot")

    async def request(self, method, payload):
        status = None
        try:
            async with self.session.post(f"https://api.telegram.org/bot{self.token}/{method}",
                                         json=payload, allow_redirects=False) as response:
                status = response.status
                if status == 409:
                    raise TokenConflict("owner bot token is used elsewhere")
                if status != 200:
                    raise RuntimeError("owner bot request failed")
                body = await response.json()
                if body.get("ok") is not True:
                    raise RuntimeError("owner bot request refused")
                result = body["result"]
        except Exception as exc:
            self.availability.record(method, method=method, reason=failure_reason(exc), status=status)
            raise
        self.availability.record(method, method=method, status=status)
        return result

    def _callback_data(self, action):
        # A disconnect invalidates outstanding permissions, never a stop.
        session_bound = action == "engine:1" or action.startswith(("approve:", "reject:", "limits:save:"))
        token = self.owner.connection_token if session_bound else self._confirmation
        return f"{action}:{token}"

    def _button(self, text, action):
        return dict(text=text, callback_data=self._callback_data(action))

    async def send(self, chat, text, *, buttons=None, parse_mode=None):
        payload = dict(chat_id=chat, text=text)
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if buttons is not None:
            payload["reply_markup"] = dict(inline_keyboard=buttons)
        return await self.request("sendMessage", payload)

    async def _send_notice(self, chat, message, command=None, *, title=None):
        if not title and not command:
            return await self.send(chat, message)
        text = escape(message, quote=False)
        if title:
            text = f"<b>{_card_field(title)}</b>\n{text}"
        if command:
            cli = "sudo spreadex" if self.release_updates else "sudo bash manage.sh"
            text += f"\n\n<code>{cli} {escape(command, quote=False)}</code>"
        return await self.send(chat, text, parse_mode="HTML")

    async def _edit(self, callback, text, *, buttons=None, parse_mode=None):
        message = callback["message"]
        payload = dict(chat_id=message["chat"]["id"], message_id=message.get("message_id"), text=text)
        if parse_mode:
            payload["parse_mode"] = parse_mode
        if buttons is not None:
            payload["reply_markup"] = dict(inline_keyboard=buttons)
        await self.request("editMessageText", payload)

    def _toggle(self, status, t):
        return (self._button(t["disconnect"], "engine:0") if status["engineEnabled"]
                else self._button(t["connect"], "engine:1"))

    async def _panel(self, language):
        t = TEXTS[language]
        try:
            status = await self.owner.status()
        except Exception as exc:
            # The owner can still stop trading without a working summary.
            self.availability.record("panel", method="panel", reason=failure_reason(exc))
            return t["panel_unavailable"], [[self._button(t["disconnect"], "engine:0")]]
        self.availability.record("panel", method="panel")
        buttons = [[self._toggle(status, t)], [self._button(t["limits"], "limits")]]
        if self.release_updates and (enabled := self.owner.auto_update) is not None:
            buttons.append([self._button(t["auto_on" if enabled else "auto_off"],
                                         "auto:0" if enabled else "auto:1")])
        buttons.append([self._button(t["language"], "language")])
        return panel_text(status, language), buttons

    async def send_placement_code(self, identity, code):
        chat, language = await self._confirmation_chat()
        text, buttons = placement_code_message(identity, code, language)
        await self._send_confirmation(chat, text, buttons=buttons)

    async def send_leverage_request(self, request):
        chat, language = await self._confirmation_chat()
        t = TEXTS[language]
        lines = [t["leverage_request"]]
        for role, target in request.changes.items():
            leg = request.scope.buy_leg if role == "buy" else request.scope.sell_leg
            current = request.facts["margin"][role]
            side = t["buy_side"] if role == "buy" else t["sell_side"]
            lines.append(f"{leg.exchange} {leg.raw_symbol} · {side} · {current['mode']} · "
                         f"{current['leverage']}x → {target}x")
        await self._send_confirmation(chat, "\n".join(lines), buttons=[[
            self._button(t["apply"], f"lev:1:{request.id}"), self._button(t["cancel"], f"lev:0:{request.id}"),
        ]])

    async def _confirmation_chat(self):
        state = await self.owner.guard.store.owner_state()
        chat = state["telegram_chat_id"] if state is not None else None
        if type(chat) is not int or chat <= 0 or self.session is None or self.session.closed:
            raise GuardPublicError("executor_confirmation_unavailable")
        return chat, state["language"]

    async def _send_confirmation(self, chat, text, *, buttons=None):
        try:
            await self.send(chat, text, buttons=buttons)
        except Exception:
            raise GuardPublicError("executor_confirmation_unavailable") from None

    async def update(self, update, *, callbacks: asyncio.TaskGroup | None = None):
        if not isinstance(update, dict) or type(update.get("update_id")) is not int or update["update_id"] < 0:
            return
        # Accept each Telegram action durably before applying it. A replayed
        # update after a restart is never applied twice. If the process fails
        # during application, the owner repeats the action.
        configured = await self.owner.guard.store.accept_owner_update(update["update_id"])
        if configured is None:
            return
        chat_id, language = configured["telegram_chat_id"], configured["language"]
        t = TEXTS[language]
        message = update.get("message")
        if isinstance(message, dict):
            chat, sender = message.get("chat", {}), message.get("from", {})
            # A private chat and its sender must be the same Telegram user.
            if chat.get("type") != "private" or sender.get("id") != chat.get("id"):
                return
            text = message.get("text", "")
            if chat_id is None:
                parts = text.strip().split(maxsplit=1)
                if not parts or parts[0] != "/start":
                    return
                language = bot_language(sender.get("language_code"))
                t = TEXTS[language]
                if len(parts) == 1:
                    await self.send(chat["id"], t["pair_hint"])
                elif await self.owner.pair(chat_id=chat["id"], code=parts[1], language=language):
                    text, buttons = await self._panel(language)
                    await self.send(chat["id"], f"{t['paired']}\n\n{text}", buttons=buttons)
                else:
                    await self.send(chat["id"], f"{t['pair_failed']} {t['pair_hint']}")
                return
            if chat["id"] != chat_id:
                return
            # Only the latest proposal can be saved, even if Telegram still
            # displays the buttons of an older or cancelled message.
            self._limit_draft = None
            if (limits := parse_limits(text)) is not None:
                limit, leverage = limits
                self._entering_limits = False
                draft_id = str(update["update_id"])
                summary = "\n\n".join((t["save_limits"], _limit_values(t, limit, leverage),
                                       t["limits_shared"], t["limits_help"]))
                await self.send(chat_id, summary,
                                buttons=[[self._button(t["save"], f"limits:save:{draft_id}"),
                                          self._button(t["cancel"], f"limits:cancel:{draft_id}")]])
                self._limit_draft = draft_id, limits
            elif (text and not text.startswith("/")
                  and (self._entering_limits or text.lstrip()[:1].isdecimal())):
                await self.send(chat_id, "⚠️ " + t["limits_input"].format(max_leverage=LEVERAGE_MAX),
                                buttons=[[self._button(t["back"], "panel")]])
            else:
                self._entering_limits = False
                text, buttons = await self._panel(language)
                await self.send(chat_id, text, buttons=buttons)
            return
        callback = update.get("callback_query")
        if not isinstance(callback, dict) or chat_id is None:
            return
        if (callback.get("from", {}).get("id") != chat_id
                or callback.get("message", {}).get("chat", {}).get("id") != chat_id):
            return
        data = callback.get("data", "")
        command = data.rpartition(":")[0] if isinstance(data, str) else ""
        if not command or data != self._callback_data(command):
            await self._answer(callback, t["stale_button"])
            text, buttons = await self._panel(language)
            await self.send(chat_id, text, buttons=buttons)
            return
        action = self._apply(callback, command, configured)
        if callbacks is not None and data.startswith("lev:1:"):
            # An exchange request can wait on rate limits. Keep accepting
            # the owner's other actions while the approved change runs.
            callbacks.create_task(action)
        else:
            await action

    async def _answer(self, callback, text):
        # A slow action can outlive Telegram's callback-answer deadline.
        with suppress(Exception):
            await self.request("answerCallbackQuery", dict(callback_query_id=callback["id"], text=text[:200]))

    def _limits_menu(self, t, limit, leverage, *, saved=False):
        buttons = [[self._button(t["back"], "panel")]]
        if limit is None:
            summary = t["approve_each"]
            title = t["limits_off"]
        else:
            summary = _limit_values(t, limit, leverage) + "\n" + t["limits_shared"]
            title = t["limits_saved"]
            buttons.insert(0, [self._button(t["always_ask"], "limits:off")])
        if saved:
            return f"{title}\n\n{summary}", buttons
        prompt = t["limits_input"].format(max_leverage=LEVERAGE_MAX)
        return f"{t['limits']}\n\n{summary}\n\n{prompt}", buttons

    async def _menu(self, data, configured):
        language = configured["language"]
        t = TEXTS[language]
        if data.startswith("limits:"):
            action, _, draft_id = data.rpartition(":")
            draft = self._limit_draft
            if data == "limits:off":
                limits = None, None
            elif draft and draft_id == draft[0] and action in ("limits:save", "limits:cancel"):
                limits = draft[1]
            else:
                return None
            # Consume before I/O, even if editing the message subsequently fails.
            self._limit_draft = None
            self._entering_limits = False
            if action == "limits:cancel":
                return await self._panel(language)
            await self.owner.set_approval_limits(*limits)
            return self._limits_menu(t, *limits, saved=True)

        self._limit_draft = None
        self._entering_limits = data == "limits"
        if data == "limits":
            return self._limits_menu(t, configured["approval_limit_usd"], configured["approval_max_leverage"])
        if data == "language":
            choices = [self._button(texts["language_name"], f"language:{code}") for code, texts in TEXTS.items()]
            return t["choose_language"], [choices[:3], choices[3:], [self._button(t["back"], "panel")]]
        if data in ("engine:0", "engine:1"):
            # A completed switch must not depend on an exposure query.
            status = await self.owner.set_engine_enabled(data == "engine:1")
            text = t["link_enabled"] if status["engineEnabled"] else t["link_off"].rstrip()
            return text, [[self._toggle(status, t)], [self._button(t["back"], "panel")]]
        if data in ("auto:0", "auto:1") and self.release_updates:
            self.owner.set_auto_update(data == "auto:1")
            return await self._panel(language)
        if data.startswith("language:") and data[9:] in TEXTS:
            language = data[9:]
            await self.owner.set_language(language)
        elif data != "panel":
            return None
        return await self._panel(language)

    async def _apply(self, callback, data, configured):
        language = configured["language"]
        t, buttons = TEXTS[language], None
        body = None
        try:
            if data.startswith(("approve:", "reject:")):
                action, identifier = data.split(":", 1)
                key = self._callback_data(f"approve:{identifier}")
                body = self.notified.get(key)
                if body is None:
                    await self._answer(callback, t["stale_button"])
                    return
                if action == "approve":
                    await self.owner.approve(identifier)
                    text = t["approved"]
                else:
                    await self.owner.reject(identifier)
                    text = t["rejected"]
                self.notified[key] = None
            elif data.startswith(("lev:1:", "lev:0:")):
                _, decision, identifier = data.split(":", 2)
                result = await self.owner.confirm_leverage(identifier, approved=decision == "1")
                text = (t["leverage_cancelled"] if result is None
                        else t["leverage_partial"] if result["errors"] else t["leverage_applied"])
            else:
                menu = await self._menu(data, configured)
                if menu is None:
                    await self._answer(callback, t["stale_button"])
                    return
                text, buttons = menu
            self.availability.record("action", method="action")
        except Exception as exc:
            unavailable = isinstance(exc, GuardPublicError) and exc.code == "executor_confirmation_unavailable"
            if not unavailable:
                self.availability.record("action", method="action", reason=failure_reason(exc))
            if data.startswith("limits:"):
                # A timeout can occur after commit. Show the saved settings
                # without replaying the change or reviving the consumed draft.
                summary, buttons = await self._panel(language)
                text = f"{t['limits_check']}\n\n{summary}"
            elif unavailable or data.startswith(("approve:", "reject:", "engine:")):
                # A pending deal can be confirmed again after reconnecting. A leverage request expires.
                text = t["action_failed"]
                if unavailable and not self.owner.engine_enabled.is_set():
                    text = t["link_off"].splitlines()[0]
                elif isinstance(exc, PermissionError) or data.startswith("lev:"):
                    text = t["stale_button"]
                await self._answer(callback, text)
                return
            else:
                text, buttons = t["action_failed"], None
        await self._answer(callback, text.partition("\n\n")[0])
        with suppress(Exception):
            if body is not None:
                await self._edit(callback, f"<b>{text}</b>\n\n{body}", buttons=[], parse_mode="HTML")
            else:
                await self._edit(callback, text, buttons=buttons)

    async def notify_pending(self):
        store = self.owner.guard.store
        # A reconnect invalidates the whole batch, including reads still in flight.
        connection = self.owner.connection_token
        configured = await store.owner_state()
        chat, language = configured["telegram_chat_id"], configured["language"]
        if chat is None:
            return
        t = TEXTS[language]
        if self.token_conflict:
            await self.send(chat, t[TOKEN_CONFLICT])
            self.token_conflict = False
        if configured["engine_enabled"]:
            pending = await self.owner.pending()
            # The button itself identifies the offer. After reconnecting only
            # still-pending deals get a fresh button.
            current = {self._callback_data(f"approve:{row['id']}") for row in pending}
            self.notified = {key: body for key, body in self.notified.items() if key in current}
            for row in pending:
                if not self.owner.engine_enabled.is_set() or connection != self.owner.connection_token:
                    break
                button = self._button(t["approve"], f"approve:{row['id']}")
                data = button["callback_data"]
                if data in self.notified:
                    continue
                # A journal read can precede the site's automatic decision.
                # Only preview here. An already active import still needs a tap.
                cap = None
                if not row.get("is_active") and (row.get("is_revision") or configured.get("approval_limit_usd") is not None):
                    automatic, cap = await store.opening_approval(configured, row)
                    if connection != self.owner.connection_token:
                        break
                    if automatic:
                        continue
                # Text comes from the immutable local journal, never a site string.
                text = approval_text(row, language)
                body = text.partition("\n\n")[2]
                if cap is not None:
                    notice = t["daily_notice"].format(limit=_money(cap), multiple=AUTO_APPROVAL_DAILY_LIMITS)
                    text = f"{notice}\n\n{text}"
                actions = [button]
                if not row.get("is_active"):
                    actions.append(self._button(t["reject"], f"reject:{row['id']}"))
                # A tap can arrive before Telegram acknowledges delivery.
                self.notified[data] = body
                try:
                    await self.send(chat, text, buttons=[actions], parse_mode="HTML")
                except Exception:
                    if self.notified.get(data) is not None:
                        self.notified.pop(data)
                    raise
        await self._notify_alpha_session(chat, t)
        await self._notify_update(chat, t)
        # A disk failure must retry only the write, even if the notice is gone.
        if self._pending_marker is not None:
            marker, announced = self._pending_marker
            temporary = marker.with_suffix(".tmp")
            temporary.write_text(announced, encoding="ascii")
            temporary.replace(marker)
            self._pending_marker = None

    async def _notify_update(self, chat, t):
        notice = self.owner.update_notice
        due = self.owner.update_notice_due
        if notice is None and not due:
            return
        automatic = self.owner.auto_update is True
        # A rejected protocol requires a newer image. An inapplicable release
        # must neither hide the warning nor suggest installing an older version.
        if (notice is not None and self.owner.channel is None
                and (automatic
                     or release_version(notice.version) <= release_version(_installed_version()))):
            if not due:
                return
            notice = None
        # Switching modes during an outage can require different instructions.
        # Keep the current outage's set even if Telegram outlives a reconnect.
        if due:
            notified = self.owner.notified_update_modes
            notified.add(automatic)
        try:
            if due and automatic:
                # Do not mark the release announced. Install may still be due after restart.
                await self._send_notice(chat, t["auto_update_pending"], "status")
                return
            if notice is None:
                message = t[UPDATE_REQUIRED]
                command = "update" if self.release_updates else None
                if self.release_updates is False:
                    message += f"\n{t['update_source']}"
                    command = "update IMAGE"
                await self._send_notice(chat, message, command)
                return
            await self._notify_release(chat, t, notice)
            # Do not consume an announcement received during Telegram I/O.
            if self.owner.connected and self.owner.update_notice is notice:
                self.owner.update_notice = None
        except Exception:
            if due:
                notified.discard(automatic)
            raise

    async def _notify_release(self, chat, t, notice):
        # One owner, one notification loop, one durable high-water mark. Failed
        # Telegram sends must be retryable; an image restart must not resend.
        marker = self.owner.guard.guard_settings.key_directory / "announced-release"
        if self._announced is None:
            saved = recorded_version(marker)
            self._announced = release_version(saved) if saved else ()
        target = release_version(notice.version)
        if self._announced >= target:
            return
        message = release_message(notice, t, installed=_installed_version(),
                                  installer=self.owner.installer_version if notice.install_since else None,
                                  automatic=self.owner.auto_update is True, official=self.release_updates,
                                  required=self.owner.channel is None)
        if message is None:
            return
        await self.send(chat, message, parse_mode="HTML")
        self._announced = target
        self._pending_marker = marker, notice.version

    async def _notify_alpha_session(self, chat, t):
        store = self.owner.guard.store
        notice = await store.next_alpha_session_notice(user_id=self.owner.owner_id)
        if notice is None:
            return
        account_id = notice["resource_id"]
        event = notice["event_type"]
        title = exchange_name("binalpha")
        label = notice["account_label"]
        command = None
        message = t["alpha_check"]
        if label and isinstance(account_id, str) and re.fullmatch(r"[0-9a-f]{32}", account_id):
            if label.casefold() != title.casefold():
                title += f" · {label}"
            if event == "account.session_expired":
                command = f"rotate-account --account {account_id}"
                message = t["alpha_expired"]
            elif event == "account.session_restored":
                message = t["alpha_restored"]
                if notice["issue_code"] == "execution_recovery_required":
                    command = f"recheck-account --account {account_id}"
                    message += t["alpha_paused"]
        # A successful key recheck clears the issue without a session-restored event.
        resolved = event == "account.reverification_failed" and label is not None and notice["issue_code"] is None
        try:
            if not resolved:
                if command and not self.release_updates:
                    message += f"\n{t['source_directory']}"
                await self._send_notice(chat, message, command, title=title)
        except Exception:  # Already recorded by the Telegram transport.
            delivered = False
        else:
            delivered = True
        await store.settle_alpha_session_notice(notice["id"], delivered=delivered, user_id=self.owner.owner_id)

    async def _send_notices(self):
        # A delayed or rejected send must not stop the owner from disconnecting.
        while True:
            try:
                await self.notify_pending()
                self.availability.record("notify", method="notify")
            except Exception as exc:
                self.availability.record("notify", method="notify", reason=failure_reason(exc))
            await asyncio.sleep(_POLL_SECONDS)

    async def _register_menu(self, chat_id, language):
        # Telegram failures are logged by request. Keep polling and emergency controls available.
        with suppress(Exception):
            await self.request("setMyCommands", {
                "scope": {"type": "chat", "chat_id": chat_id},
                "commands": [{"command": "menu", "description": TEXTS[language]["menu"]}],
            })
            return True
        return False

    async def run(self):
        async with (
            aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=35)) as self.session,
            asyncio.TaskGroup() as callbacks,
        ):
            callbacks.create_task(self._send_notices())
            menu_task = menu_scope = None
            retry_at = 0
            loop = asyncio.get_running_loop()
            while True:
                try:
                    configured = await self.owner.guard.store.owner_state()
                    scope = configured["telegram_chat_id"], configured["language"]
                    if menu_task is not None and menu_task.done():
                        retry_at = float("inf") if menu_task.result() else loop.time() + _MENU_RETRY_SECONDS
                        menu_task = None
                    if scope[0] is not None and menu_task is None and (scope != menu_scope or loop.time() >= retry_at):
                        menu_scope = scope
                        menu_task = callbacks.create_task(self._register_menu(*scope))
                    offset = configured["telegram_offset"]
                    updates = await self.request("getUpdates", dict(offset=offset, timeout=_POLL_SECONDS,
                        allowed_updates=["message", "callback_query"]))
                    if offset and not updates:
                        await self.owner.guard.store.owner_updates_confirmed(offset)
                    for update in updates:
                        await self.update(update, callbacks=callbacks)
                    self.availability.record("poll", method="poll")
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    if isinstance(exc, TokenConflict):
                        self.token_conflict = True
                    # aiohttp exceptions can include the token-bearing URL.
                    self.availability.record("poll", method="poll", reason=failure_reason(exc))
                    await asyncio.sleep(_POLL_SECONDS)
