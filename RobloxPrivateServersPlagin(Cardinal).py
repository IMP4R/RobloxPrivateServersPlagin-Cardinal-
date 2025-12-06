from __future__ import annotations
import json
import telebot
from typing import TYPE_CHECKING
import logging
import time
import queue
import threading
import os
import requests
import re
from datetime import datetime, timedelta
from FunPayAPI.updater.events import NewMessageEvent, LastChatMessageChangedEvent, NewOrderEvent

if TYPE_CHECKING:
    from cardinal import Cardinal

NAME = "RobloxPrivateServersPlagin"
VERSION = "0.0.1"
DESCRIPTION = "Управление частными серверами роблокс."
CREDITS = "@Ushiromiya_Batora"
UUID = "2b7699c1-7ae1-43c5-b533-fd8895b5bef8"
SETTINGS_PAGE = False

logger = logging.getLogger(f"FPC.{UUID}")

SETTINGS = {
    "roblox_token": '',
    "servers": [],
    "orders": [],
}

roblox_token = ""
servers = []
orders = []
bot_thread = None
mediator_event_queue = queue.Queue()

def event_hook(cardinal: Cardinal, e: NewMessageEvent | LastChatMessageChangedEvent | NewOrderEvent):
    mediator_event_queue.put(e)

def init(cardinal: Cardinal):
    from FunPayAPI import Account, Runner, types, enums
    from FunPayAPI.types import SubCategoryTypes
    from typing import Dict, Optional, List

    global orders, roblox_token, servers

    class FunPayService:
        def __init__(self):
            self.account = cardinal.account
            self.runner = cardinal.runner
            self.orders_queue = queue.Queue()
            self.messages_queue = queue.Queue()
            self.messages_receive_queue = queue.Queue()
            self.listener_thread = None
            self.sender_thread = None
            self._stop_event = threading.Event()

        def _event_listener(self):
            while not self._stop_event.is_set():
                try:
                    event = mediator_event_queue.get(timeout=0.1)
                    if event.type is enums.EventTypes.NEW_ORDER:
                        skip = True
                        for orderID in orders:
                            lot = self.account.get_user(self.account.id).get_lot(orderID)
                            if lot and lot.description in event.order.description:
                                skip = False
                                break
                        if skip:
                            continue
                        order_data = {
                            "order_id": event.order.id,
                            "buyer_username": event.order.buyer_username,
                            "description": event.order.description,
                            "price": event.order.price,
                            "amount": event.order.parse_amount(),
                            "timestamp": time.time()
                        }
                        self.orders_queue.put(order_data)

                    elif event.type is enums.EventTypes.NEW_MESSAGE:
                        if event.message.by_bot:
                            continue
                        self.messages_receive_queue.put({
                            "buyer_username": event.message.author,
                            "text": event.message.text,
                            "timestamp": time.time()
                        })
                except queue.Empty:
                    pass
                except Exception:
                    time.sleep(1)

        def _message_sender(self):
            while not self._stop_event.is_set():
                try:
                    msg = self.messages_queue.get(timeout=0.1)
                    chat = self.account.get_chat_by_name(msg["buyer_username"], True)
                    self.account.send_message(chat.id, msg["message"])
                except queue.Empty:
                    continue
                except Exception:
                    pass

        def start(self):
            if not self.listener_thread or not self.listener_thread.is_alive():
                self.listener_thread = threading.Thread(target=self._event_listener, daemon=True)
                self.listener_thread.start()
            if not self.sender_thread or not self.sender_thread.is_alive():
                self.sender_thread = threading.Thread(target=self._message_sender, daemon=True)
                self.sender_thread.start()

        def stop(self):
            self._stop_event.set()

        def get_order(self, timeout=1) -> Optional[Dict]:
            try:
                return self.orders_queue.get(timeout=timeout)
            except queue.Empty:
                return None

        def get_message(self, timeout=0.1) -> Optional[Dict]:
            try:
                return self.messages_receive_queue.get(timeout=timeout)
            except queue.Empty:
                return None

        def send_message(self, username: str, text: str):
            self.messages_queue.put({"buyer_username": username, "message": text})

    class RobloxService:
        def regenerate_link(self, server_url: str) -> str | None:
            headers = {
                "Cookie": f".ROBLOSECURITY={roblox_token}",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                "Content-Type": "application/json;charset=UTF-8",
                "Origin": "https://www.roblox.com",
                "Referer": "https://www.roblox.com/",
            }
            try:
                r = requests.post("https://auth.roblox.com/v2/logout", headers={k: v for k, v in headers.items() if k != "X-CSRF-Token"}, timeout=10)
                csrf = r.headers.get("x-csrf-token")
                if not csrf:
                    return None
                headers["X-CSRF-Token"] = csrf
                vip_id = server_url.split("/")[-1]
                url = f"https://games.roblox.com/v1/vip-servers/{vip_id}"
                requests.patch(url, headers=headers, json={"active": False}, timeout=30)
                time.sleep(0.3)
                requests.patch(url, headers=headers, json={"active": True}, timeout=30)
                time.sleep(0.3)
                r = requests.patch(url, headers=headers, json={"newJoinCode": True}, timeout=30)
                if r.status_code == 200:
                    link = r.json().get("link") or r.json().get("joinLink") or r.json().get("joinCodeUrl")
                    if link and not link.startswith("http"):
                        link = f"https://www.roblox.com/games/start?privateServerLinkCode={link}"
                    return link
            except Exception:
                return None

    class JSONDatabase:
        def __init__(self, path: str):
            self.path = path
            self.lock = threading.RLock()
            if not os.path.exists(path):
                self.save({"free_servers": [], "used_servers": []})

        def load(self) -> Dict:
            try:
                with open(self.path, "r", encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                return {"free_servers": [], "used_servers": []}

        def save(self, data: Dict):
            with self.lock:
                with open(self.path, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2, ensure_ascii=False)

        def add_free(self, url: str, link: str):
            data = self.load()
            data["used_servers"] = [s for s in data["used_servers"] if s["configure_url"] != url]
            if not any(s["configure_url"] == url for s in data["free_servers"]):
                data["free_servers"].append({"configure_url": url, "invite_link": link, "added_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
            self.save(data)

        def add_used(self, url: str, link: str, hours: int):
            data = self.load()
            data["free_servers"] = [s for s in data["free_servers"] if s["configure_url"] != url]
            free_at = datetime.now() + timedelta(hours=hours)
            data["used_servers"].append({"configure_url": url, "invite_link": link, "free_at": free_at.strftime("%Y-%m-%d %H:%M:%S"), "hours": hours})
            self.save(data)

        def pop_free(self) -> Optional[Dict]:
            data = self.load()
            if data["free_servers"]:
                srv = data["free_servers"].pop(0)
                self.save(data)
                return srv
            return None

        def free_expired(self, roblox_svc) -> None:
            data = self.load()
            now = datetime.now()
            changed = False
            for srv in data["used_servers"][:]:
                if datetime.strptime(srv["free_at"], "%Y-%m-%d %H:%M:%S") <= now:
                    new_link = roblox_svc.regenerate_link(srv["configure_url"]) or srv["invite_link"]
                    data["free_servers"].append({"configure_url": srv["configure_url"], "invite_link": new_link, "added_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
                    data["used_servers"].remove(srv)
                    changed = True
            if changed:
                self.save(data)

    class ServersManager:
        def __init__(self, roblox_svc):
            self.db = JSONDatabase(os.path.join(os.path.dirname(os.path.abspath(__file__)), "servers_database.json"))
            self.roblox = roblox_svc
            self.waiting_queue = []
            self.waiting_lock = threading.Lock()
            self.funpay = None

        def get_free(self) -> Optional[Dict]:
            return self.db.pop_free()

        def occupy(self, url: str, link: str, hours: int):
            self.db.add_used(url, link, hours)

        def add_to_waiting(self, buyer: str, order_data: dict, hours: int):
            with self.waiting_lock:
                self.waiting_queue.append({"buyer": buyer, "order": order_data, "hours": hours})

        def remove_from_waiting(self, buyer: str, order_id: str) -> bool:
            with self.waiting_lock:
                for i, item in enumerate(self.waiting_queue):
                    if item["buyer"] == buyer and item["order"]["order_id"] == order_id:
                        self.waiting_queue.pop(i)
                        return True
                return False

        def try_issue_waiting(self) -> bool:
            if not self.waiting_queue:
                return False
            with self.waiting_lock:
                user = self.waiting_queue[0]
                needed = user["order"]["amount"]
            collected = []
            for _ in range(needed):
                srv = self.get_free()
                if not srv:
                    for s in collected:
                        self.db.add_free(s["configure_url"], s["invite_link"])
                    return False
                collected.append(srv)
            with self.waiting_lock:
                self.waiting_queue.pop(0)
            links = "\n\n".join(s["invite_link"] for s in collected)
            msg = f"""✅ Ваш сервер готов после ожидания!

        🔗 Ссылка для присоединения: {links}

        ⏰ Время аренды: {user["hours"]} часов (таймер запущен)

        Спасибо за ожидание! Приятной игры! 🎮"""
            if self.funpay:
                self.funpay.send_message(user["buyer"], msg)
            for s in collected:
                self.occupy(s["configure_url"], s["invite_link"], user["hours"])
            return True

        def check_timers_and_queue(self):
            self.db.free_expired(self.roblox)
            while self.try_issue_waiting():
                pass

        def get_next_free_time(self) -> Optional[float]:
            used = self.db.load()["used_servers"]
            if not used:
                return None
            return min(datetime.strptime(s["free_at"], "%Y-%m-%d %H:%M:%S").timestamp() for s in used)

    class FunPayBot:
        def __init__(self):
            self.fp = FunPayService()
            self.roblox = RobloxService()
            self.servers = ServersManager(self.roblox)
            self.servers.funpay = self.fp
            self._stop = threading.Event()

        def initialize(self):
            for url in servers[:]:
                current = [s["configure_url"] for s in self.servers.db.load()["free_servers"] + self.servers.db.load()["used_servers"]]
                if url not in current:
                    link = self.roblox.regenerate_link(url)
                    if link:
                        self.servers.db.add_free(url, link)
            threading.Thread(target=self.background_check, daemon=True).start()
            self.fp.start()
            return True

        def background_check(self):
            while not self._stop.is_set():
                self.servers.check_timers_and_queue()
                time.sleep(5)

        def _parse_hours(self, desc: str) -> Optional[int]:
            d = desc.lower()
            if re.search(r'12\s*(часов|часа|час|ч)', d):
                return 12
            if re.search(r'24\s*(часов|часа|час|ч)|сутки', d):
                return 24
            if re.search(r'8\s*(часов|часа|час|ч)', d):
                return 8
            if re.search(r'6\s*(часов|часа|час|ч)', d):
                return 6
            if re.search(r'4\s*(часа|часов|час|ч)', d):
                return 4
            if re.search(r'2\s*(часа|часов|час|ч)', d):
                return 2
            if re.search(r'1\s*(час|ч)', d):
                return 1
            match = re.search(r'(\d+)\s*(часов|часа|час|ч|hour|hours|h)', d)
            if match:
                return int(match.group(1))
            return None

        def process_message(self, data: dict):
            text = data["text"].strip()
            buyer = data["buyer_username"]

            if re.search(r'отмена\s+[a-z0-9]+', text, re.I):
                match = re.search(r'отмена\s+([a-z0-9]+)', text, re.I)
                order_id = match.group(1).upper()

                if self.servers.remove_from_waiting(buyer, order_id):
                    try:
                        self.fp.account.refund(order_id)
                        self.fp.send_message(buyer, f"✅ Заказ {order_id} отменён. Деньги возвращены.")
                    except Exception:
                        self.fp.send_message(buyer, f"✅ Заказ {order_id} удалён из очереди, но возврат не удался (уже прошёл слишком большой срок).")
                else:
                    self.fp.send_message(buyer, f"❌ Заказ {order_id} не найден в очереди ожидания.")

        def process_order(self, data: dict):
            hours = self._parse_hours(data["description"])
            if not hours:
                self.fp.send_message(data["buyer_username"], "❌ Не удалось определить время аренды.")
                self.fp.account.refund(data["order_id"])
                return

            amount = data["amount"]
            collected = []
            for _ in range(amount):
                srv = self.servers.get_free()
                if not srv:
                    for s in collected:
                        self.servers.db.add_free(s["configure_url"], s["invite_link"])
                    next_free = self.servers.get_next_free_time()
                    if next_free and (next_free - time.time()) <= 36000:
                        wait_min = max(1, int((next_free - time.time()) / 60))
                        msg = f"""⏳ Серверы заняты, но скоро освободятся!

        🕐 Примерное время ожидания: ~{wait_min} минут
        📋 Ваша позиция в очереди: {len(self.servers.waiting_queue) + 1}

        Вы можете:
        Подождать - мы пришлем вам ссылку автоматически, как только сервер освободится
        Вернуть деньги - напишите «Отмена {data["order_id"]}»

        Сервер будет зарезервирован специально для вас после освобождения!"""
                        self.fp.send_message(data["buyer_username"], msg)
                        self.servers.add_to_waiting(data["buyer_username"], data, hours)
                    else:
                        self.fp.send_message(data["buyer_username"], "⏳ Нет свободных серверов. Деньги возвращены.")
                        self.fp.account.refund(data["order_id"])
                    return
                collected.append(srv)

            links = "\n\n".join(s["invite_link"] for s in collected)
            qty_text = f" [{amount} шт.]" if amount > 1 else ""
            self.fp.send_message(data["buyer_username"], f"""✅ Ваш приватный сервер готов!

    🔗 Ссылка для присоединения: {links}

    ⏰ Время аренды: {hours} часов

    📝 Инструкция:
    1. Нажмите на ссылку выше
    3. Наслаждайтесь игрой!

    ⚠️ Внимание: Сервер автоматически закроется через {hours} часов.

    Если возникли проблемы - свяжитесь с поддержкой!""")
            for s in collected:
                self.servers.occupy(s["configure_url"], s["invite_link"], hours)

        def run(self):
            while not self._stop.is_set():
                try:
                    order = self.fp.get_order(0.1)
                    if order:
                        self.process_order(order)

                    message = self.fp.get_message(0.1)
                    if message:
                        self.process_message(message)

                    time.sleep(0.3)
                except Exception as e:
                    print(f"Ошибка в цикле бота: {e}")
                    time.sleep(1)

    tg = cardinal.telegram
    bot = tg.bot
    db_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "servers_database.json")

    settings_file = f"storage/plugins/{UUID}.json"
    if os.path.exists(settings_file):
        with open(settings_file, "r", encoding="utf-8") as f:
            loaded = json.load(f)
            roblox_token = loaded.get("roblox_token", "")
            servers = loaded.get("servers", [])
            orders = loaded.get("orders", [])

    def save_config():
        SETTINGS["roblox_token"] = roblox_token
        SETTINGS["servers"] = servers
        SETTINGS["orders"] = orders
        with open(f"storage/plugins/{UUID}.json", "w", encoding="utf-8") as f:
            json.dump(SETTINGS, f, indent=4, ensure_ascii=False)

    def add_server_now(url: str, chat_id: int):
        url = url.strip()
        if url in servers:
            bot.send_message(chat_id, "⚠️ Уже есть")
            return
        servers.append(url)
        save_config()
        link = RobloxService().regenerate_link(url)
        data = {"free_servers": [], "used_servers": []}
        if os.path.exists(db_path):
            try:
                with open(db_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
            except Exception:
                pass
        data["free_servers"] = [s for s in data["free_servers"] if s["configure_url"] != url]
        data["used_servers"] = [s for s in data["used_servers"] if s["configure_url"] != url]
        data["free_servers"].append({"configure_url": url, "invite_link": link or "pending", "added_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
        with open(db_path, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        bot.send_message(chat_id, f"✅ Добавлен!\n🔗 {link}" if link else "✅ Добавлен, активируется потоком")

    def del_server_now(url: str, chat_id: int):
        url = url.strip()
        if url not in servers:
            bot.send_message(chat_id, "❌ Не найден")
            return
        servers.remove(url)
        save_config()
        if os.path.exists(db_path):
            try:
                with open(db_path, "r", encoding="utf-8") as f:
                    data = json.load(f)
                data["free_servers"] = [s for s in data["free_servers"] if s["configure_url"] != url]
                data["used_servers"] = [s for s in data["used_servers"] if s["configure_url"] != url]
                with open(db_path, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2, ensure_ascii=False)
                bot.send_message(chat_id, "✅ Удалён полностью")
            except Exception:
                bot.send_message(chat_id, "✅ Удалён из списка")

    def handle_token(m):
        global roblox_token
        roblox_token = m.text.strip()
        save_config()
        bot.send_message(m.chat.id, "✅ Токен сохранён")
        tg.clear_state(m.chat.id, m.from_user.id)

    def handle_add_lot(m):
        oid = m.text.strip()
        if oid not in orders:
            orders.append(oid)
            save_config()
            bot.send_message(m.chat.id, f"✅ Лот {oid} добавлен")
        else:
            bot.send_message(m.chat.id, "⚠️ Уже есть")
        tg.clear_state(m.chat.id, m.from_user.id)

    def handle_del_lot(m):
        oid = m.text.strip()
        if oid in orders:
            orders.remove(oid)
            save_config()
            bot.send_message(m.chat.id, f"✅ Лот {oid} удалён")
        else:
            bot.send_message(m.chat.id, "❌ Не найден")
        tg.clear_state(m.chat.id, m.from_user.id)

    def handle_add_server(m):
        add_server_now(m.text, m.chat.id)
        tg.clear_state(m.chat.id, m.from_user.id)

    def handle_del_server(m):
        del_server_now(m.text, m.chat.id)
        tg.clear_state(m.chat.id, m.from_user.id)

    def run_bot(m):
        global bot_thread
        if bot_thread and bot_thread.is_alive():
            bot.send_message(m.chat.id, "⚠️ Уже запущен")
            return
        if not roblox_token:
            msg = bot.send_message(m.chat.id, "🔐 Введите .ROBLOSECURITY:")
            tg.set_state(m.chat.id, msg.id, m.from_user.id, "WAIT_TOKEN")
            return
        def start():
            b = FunPayBot()
            if b.initialize():
                b.run()
        bot_thread = threading.Thread(target=start, daemon=True)
        bot_thread.start()
        bot.send_message(m.chat.id, "✅ Сервис запущен!")

    tg.msg_handler(handle_token, func=lambda m: tg.check_state(m.chat.id, m.from_user.id, "WAIT_TOKEN"))
    tg.msg_handler(handle_add_lot, func=lambda m: tg.check_state(m.chat.id, m.from_user.id, "WAIT_LOT"))
    tg.msg_handler(handle_del_lot, func=lambda m: tg.check_state(m.chat.id, m.from_user.id, "WAIT_DEL_LOT"))
    tg.msg_handler(handle_add_server, func=lambda m: tg.check_state(m.chat.id, m.from_user.id, "WAIT_SERVER"))
    tg.msg_handler(handle_del_server, func=lambda m: tg.check_state(m.chat.id, m.from_user.id, "WAIT_DEL_SERVER"))

    tg.msg_handler(run_bot, commands=["run_robloxvips"])
    tg.msg_handler(lambda m: tg.set_state(m.chat.id, bot.send_message(m.chat.id, "🔐 Новый токен:").id, m.from_user.id, "WAIT_TOKEN"), commands=["change_roblox_token"])
    tg.msg_handler(lambda m: tg.set_state(m.chat.id, bot.send_message(m.chat.id, "📝 ID лота:").id, m.from_user.id, "WAIT_LOT"), commands=["add_robloxvip_lot"])
    tg.msg_handler(lambda m: tg.set_state(m.chat.id, bot.send_message(m.chat.id, "🗑️ ID лота:").id, m.from_user.id, "WAIT_DEL_LOT"), commands=["delete_robloxvip_lot"])
    tg.msg_handler(lambda m: bot.send_message(m.chat.id, "📦 Лоты:\n" + "\n".join(f"• {x}" for x in orders) if orders else "Пусто"), commands=["show_robloxvip_lot"])
    tg.msg_handler(lambda m: tg.set_state(m.chat.id, bot.send_message(m.chat.id, "🌐 Ссылка на сервер:").id, m.from_user.id, "WAIT_SERVER"), commands=["add_robloxvip_server"])
    tg.msg_handler(lambda m: tg.set_state(m.chat.id, bot.send_message(m.chat.id, "🗑️ URL для удаления:").id, m.from_user.id, "WAIT_DEL_SERVER"), commands=["delete_robloxvip_server"])
    tg.msg_handler(lambda m: bot.send_message(m.chat.id, "🌐 Серверы:\n" + "\n".join(f"• {x}" for x in servers) if servers else "Пусто"), commands=["show_robloxvip_servers"])
    tg.msg_handler(lambda m: bot.send_message(m.chat.id, f"🔐 Токен: {'✓' if roblox_token else '✗'}\nЛоты: {len(orders)}\nСерверы: {len(servers)}"), commands=["show_robloxvip_all"])

    cardinal.add_telegram_commands(UUID, [
        ("run_robloxvips", "Запустить", True),
        ("change_roblox_token", "Сменить токен", True),
        ("add_robloxvip_lot", "Добавить лот", True),
        ("delete_robloxvip_lot", "Удалить лот", True),
        ("show_robloxvip_lot", "Лоты", True),
        ("add_robloxvip_server", "Добавить сервер", True),
        ("delete_robloxvip_server", "Удалить сервер", True),
        ("show_robloxvip_servers", "Серверы", True),
        ("show_robloxvip_all", "Состояние", True),
    ])

BIND_TO_PRE_INIT = [init]
BIND_TO_NEW_MESSAGE = [event_hook]
BIND_TO_NEW_ORDER = [event_hook]
BIND_TO_DELETE = None