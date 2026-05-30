import asyncio

from loguru import logger
from yandex_bot_client import Bot, Message, CallbackQuery, Keyboard, F

from core.config import settings
from core.logger import setup_logging
from microservices.bot.subscriber_store import RedisSubscriberStore

STATE_MODE_KEY = "admin_menu_mode"
MODE_ADD = "await_add_email"
MODE_REMOVE = "await_remove_email"


def _get_user_login(message: Message) -> str:
    """Возвращает логин пользователя из сообщения."""
    from_user = getattr(message, "from_user", None)
    if not from_user:
        return ""
    return str(getattr(from_user, "login", "") or "").strip()


def _get_user_id(message: Message) -> str:
    """Возвращает идентификатор пользователя из сообщения."""
    from_user = getattr(message, "from_user", None)
    if not from_user:
        return ""
    return str(getattr(from_user, "id", "") or "").strip()


def _is_admin(login: str) -> bool:
    """Проверяет, является ли логин администратором."""
    return str(login or "").strip() in set(settings.bot_admins or [])


def _normalize_login(value: str) -> str:
    """Нормализует логин."""
    return str(value or "").strip()


def _looks_like_email(value: str) -> bool:
    """Проверяет, похожа ли строка на email."""
    v = _normalize_login(value)
    return "@" in v and "." in v.split("@", 1)[-1]


def _admin_menu_keyboard() -> list:
    """Строит клавиатуру административного меню."""
    return (
        Keyboard()
        .row(
            Keyboard.button("➕ Добавить", callback_data={"action": "menu_add"}),
            Keyboard.button("➖ Удалить", callback_data={"action": "menu_remove"}),
            Keyboard.button("✅ Закрыть меню", callback_data={"action": "menu_close"}),
        )
        .build()
    )


async def _send_admin_menu(bot: Bot, store: RedisSubscriberStore) -> None:
    """Отправляет текущее меню управления подписчиками."""
    pending = await store.get_all_pending()
    subs_raw = await store.get_all_subscribers()

    # В списке показываем человекочитаемые логины; технические alias (uuid/id) не выводим.
    subscribers = [s for s in subs_raw if "@" in s]

    lines = ["👥 Подписчики (новые сверху)"]
    if subscribers:
        lines.append(f"✅ Подписаны ({len(subscribers)}):")
        lines.extend([f"• {s}" for s in subscribers])
    if pending:
        lines.append(f"⏳ Ожидают ({len(pending)}):")
        lines.extend([f"• {p}" for p in pending])
    if not subscribers and not pending:
        lines.append("Список пуст.")
    lines.append("Действие: кнопки ниже.")
    await bot.reply("\n".join(lines), _admin_menu_keyboard())


async def main() -> None:
    """Запускает точку входа микросервиса."""
    setup_logging("npd_bot_subscription")
    logger.info("🚀 npd-bot-subscription запускается...")

    if not settings.yandex_bot_api_key:
        raise ValueError("YANDEX_BOT_API_KEY не задан. Невозможно запустить bot subscription service.")

    store = RedisSubscriberStore()
    bot = Bot(settings.yandex_bot_api_key)

    @bot.message_handler("/start")
    async def on_start(message: Message) -> None:
        """Обработчик команды запуска подписки."""
        login = _get_user_login(message)
        user_id = _get_user_id(message)
        if not login:
            await bot.reply("Не удалось определить ваш login, повторите позже.")
            return

        aliases = [login]
        if "@" in login:
            aliases.append(login.split("@", 1)[0].strip())
        if user_id:
            aliases.append(user_id)
        await store.save_aliases(login, aliases)
            
        if _is_admin(login):
            # Сохраняем только канонический email-логин, чтобы избежать
            # дублирования получателей (email/short/uuid) и шумных warning в рассылке.
            if _looks_like_email(login):
                await store.add_subscriber(login)
            bot.state(login)[STATE_MODE_KEY] = ""
            await bot.reply(f"Вы администратор ({login}). Вам алерты приходят по умолчанию. Используйте /subscribers для управления доступом.")
            return

        subscribers = await store.get_all_subscribers()
        if login in subscribers:
            await bot.reply("Вы уже подписаны на бизнес-алерты NPD.")
            return
            
        pending = await store.get_all_pending()
        if login in pending:
            await bot.reply("Ваша заявка уже рассматривается администраторами.")
            return

        await store.add_pending(login)
        await bot.reply("Заявка на подписку отправлена администраторам. Ожидайте подтверждения.")
        logger.info("📩 Новая заявка на подписку от пользователя {}", login)
        
        # Уведомляем админов о новой заявке
        for admin in settings.bot_admins:
            kb = Keyboard().row(
                Keyboard.button("✅ Принять", callback_data={"action": "approve", "login": login}),
                Keyboard.button("❌ Отклонить", callback_data={"action": "reject", "login": login}),
                Keyboard.button("⏭ Пропустить", callback_data={"action": "skip", "login": login})
            ).build()
            try:
                await bot.send_message(admin, f"📩 Новая заявка на подписку от: {login}", keyboard=kb)
            except Exception as e:
                logger.warning(f"Не удалось уведомить админа {admin}: {e}")

    @bot.message_handler("/stop")
    async def on_stop(message: Message) -> None:
        """Обработчик команды отписки."""
        login = _get_user_login(message)
        if not login:
            await bot.reply("Не удалось определить ваш login, повторите позже.")
            return
            
        if _is_admin(login):
            await bot.reply("Вы администратор. Вы не можете отписаться от алертов.")
            return
            
        await store.remove_subscriber(login)
        await store.remove_pending(login)
        await bot.reply("Вы отписаны от бизнес-алертов NPD.")
        logger.info("✅ Отписан пользователь {}", login)

    @bot.message_handler("/status")
    async def on_status(message: Message) -> None:
        """Обработчик команды проверки статуса подписки."""
        login = _get_user_login(message)
        if not login:
            await bot.reply("Не удалось определить ваш login.")
            return
            
        if _is_admin(login):
            await bot.reply("Вы администратор (полный доступ).")
            return
            
        subscribers = await store.get_all_subscribers()
        if login in subscribers:
            await bot.reply("Вы подписаны на бизнес-алерты.")
        else:
            pending = await store.get_all_pending()
            if login in pending:
                await bot.reply("Ваша заявка на подписку находится на рассмотрении.")
            else:
                await bot.reply("Вы не подписаны. Нажмите /start для отправки заявки.")

    @bot.message_handler("/subscribers")
    async def on_subscribers(message: Message) -> None:
        """Обработчик команды управления подписчиками."""
        login = _get_user_login(message)
        if not _is_admin(login):
            await bot.reply("У вас нет прав администратора для этой команды.")
            return
        bot.state(login)[STATE_MODE_KEY] = ""
        await _send_admin_menu(bot, store)

    @bot.message_handler(filters=lambda update: bool(update.get("text")))
    async def on_admin_email_input(message: Message) -> None:
        """Обработчик ввода email в админ-режиме."""
        login = _get_user_login(message)
        if not _is_admin(login):
            return

        text = _normalize_login(getattr(message, "text", ""))
        mode = str(bot.state(login).get(STATE_MODE_KEY) or "")
        if mode not in {MODE_ADD, MODE_REMOVE}:
            return

        if not _looks_like_email(text):
            await bot.reply("Введите корректный логин в формате email")
            return

        target_login = text
        pending = set(await store.get_all_pending())
        subscribers = set(await store.get_all_subscribers())

        if mode == MODE_ADD:
            if target_login not in pending:
                await bot.reply("Добавить можно только пользователя со статусом ожидания. Проверьте email в списке.")
                return
            await store.add_subscriber(target_login)
            await store.remove_pending(target_login)
            await bot.reply(f"✅ Пользователь {target_login} добавлен в подписчики.")
            try:
                await bot.send_message(target_login, "✅ Ваша заявка одобрена. Вы подписаны на бизнес-алерты.")
            except Exception:
                pass
        elif mode == MODE_REMOVE:
            if target_login not in subscribers and target_login not in pending:
                await bot.reply("Пользователь не найден ни в подписчиках, ни в ожидании.")
                return
            await store.remove_subscriber(target_login)
            await store.remove_pending(target_login)
            await bot.reply(f"🗑 Пользователь {target_login} удален из подписчиков/ожидания.")
            try:
                await bot.send_message(target_login, "ℹ️ Ваша подписка на алерты отключена администратором.")
            except Exception:
                pass

        bot.state(login)[STATE_MODE_KEY] = ""
        await _send_admin_menu(bot, store)

    @bot.callback_handler(filters=F.callback_data.has("action"))
    async def on_admin_action(callback: CallbackQuery) -> None:
        """Обработчик нажатий кнопок в админ-меню."""
        admin_login = str(getattr(getattr(callback, "from_user", None), "login", "") or "").strip()
        if not _is_admin(admin_login):
            return

        data = callback.payload or {}
        action = str(data.get("action") or "").strip()

        # Старые кнопки меню (из предыдущих сообщений) обрабатываем мягко.
        if action in {"approve", "reject", "skip", "remove"}:
            await bot.reply("Это старое меню. Используйте /subscribers для нового управления.")
            return

        if action == "menu_add":
            bot.state(admin_login)[STATE_MODE_KEY] = MODE_ADD
            await bot.reply("Введите email пользователя для добавления (только из списка ожидания).")
            return

        if action == "menu_remove":
            bot.state(admin_login)[STATE_MODE_KEY] = MODE_REMOVE
            await bot.reply("Введите email пользователя для удаления из подписчиков/ожидания.")
            return

        if action == "menu_close":
            bot.state(admin_login)[STATE_MODE_KEY] = ""
            await bot.reply("Меню закрыто. Вы в режиме ожидания алертов.")
            return

        await bot.reply("Неизвестное действие. Используйте /subscribers.")

    logger.info("📡 Bot subscription polling started")
    await bot.run()


if __name__ == "__main__":
    asyncio.run(main())
