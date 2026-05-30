from typing import List, Optional
import aiohttp
from loguru import logger
from yandex_bot_client import Bot

from .alert import Alert, AlertLevel
from .subscriber_store import BaseSubscriberStore, RedisSubscriberStore

class AlertService:
    """
    Сервис для рассылки алертов через Яндекс.Мессенджер.
    """
    def __init__(
        self, 
        api_key: Optional[str], 
        admins: List[str], 
        subscriber_store: Optional[BaseSubscriberStore] = None
    ):
        """Инициализирует экземпляр класса."""
        self.api_key = api_key
        self.admins = set(admins) if admins else set()
        self.subscriber_store = subscriber_store or RedisSubscriberStore()
        
        if not self.api_key:
            raise ValueError("YANDEX_BOT_API_KEY не задан. Бот не может быть инициализирован.")
            
        self.bot = Bot(self.api_key)

    async def _ensure_bot_session(self) -> None:
        """Гарантирует бот сессию."""
        session = getattr(self.bot, "_session", None)
        if session is not None and not session.closed:
            return
        self.bot._session = aiohttp.ClientSession(
            headers={
                "Authorization": f"OAuth {self.api_key}",
                "Content-Type": "application/json",
            }
        )

    async def send_alert(self, alert: Alert):
        """
        Отправляет алерт нужным пользователям в зависимости от его уровня.
        - Админы получают ВСЕ алерты (BUSINESS, WARNING, ERROR).
        - Обычные подписчики получают ТОЛЬКО BUSINESS алерты.
        """
        text = alert.format_message()

        # Определяем получателей
        recipients = set(self.admins)
        
        # Если это бизнес-алерт, добавляем обычных подписчиков
        if alert.level == AlertLevel.BUSINESS:
            subscribers = await self.subscriber_store.get_all_subscribers()
            recipients.update(subscribers)
            
        valid_recipients = self._filter_recipients(recipients)
        if not valid_recipients:
            logger.debug(f"Нет получателей для алерта уровня {alert.level.value}.")
            return

        await self._ensure_bot_session()
            
        try:
            logger.log("ALERT", f"Отправка алерта '{alert.level.value}' {len(valid_recipients)} получателям.")
        except Exception:
            logger.info(f"Отправка алерта '{alert.level.value}' {len(valid_recipients)} получателям.")
        
        # Отправляем сообщения каждому получателю
        for login in valid_recipients:
            await self._send_to_user(login, text)

    @staticmethod
    def _is_deliverable_login(login: str) -> bool:
        """Проверяет, что получатель подходит для прямой доставки в Я.Мессенджер."""
        token = str(login or "").strip()
        return bool(token) and ("@" in token)

    def _filter_recipients(self, recipients: set[str]) -> List[str]:
        """Оставляет только валидных получателей и пишет диагностику по отфильтрованным."""
        valid: List[str] = []
        for raw in sorted(recipients):
            token = str(raw or "").strip()
            if not token:
                continue
            if self._is_deliverable_login(token):
                valid.append(token)
                continue
            logger.warning(
                "Пропускаем получателя алерта с неподдерживаемым login форматом: {}",
                token,
            )
        return valid

    async def _send_to_user(self, login: str, text: str):
        """
        Внутренний метод для отправки сообщения конкретному пользователю.
        """
        try:
            result = await self.bot.send_message(login, text)
            if not result:
                logger.warning(f"Не удалось отправить алерт пользователю: {login} (API вернуло None)")
        except Exception as exc:
            logger.warning(f"Ошибка при отправке алерта пользователю {login}: {exc}")
