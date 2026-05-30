import aiohttp
import json
import asyncio
import random
import time
from typing import Dict, Any, Optional, Set
from loguru import logger

from core.alerts import publish_alert
from core.config import settings
from connection.redis.runtime import RedisRuntime

class KaitenClient:
    """Клиент Kaiten API с ретраями и ротацией API-ключей."""

    _RATE_LIMIT_RETRY_WAITS_SEC = (0.5, 1.0, 3.0, 5.0, 10.0)

    def __init__(self):
        """Инициализирует экземпляр класса."""
        self.base_url = settings.kaiten_base_url
        self.api_keys = list(settings.kaiten_api_keys or ([] if not settings.kaiten_api_key else [settings.kaiten_api_key]))
        self.api_key = self.api_keys[0] if self.api_keys else settings.kaiten_api_key
        self.headers = self._build_default_headers()
        if self.api_key:
            self.headers["Authorization"] = f"Bearer {self.api_key}"
        # Семафор для ограничения параллельных запросов в Kaiten API.
        self._request_semaphore = asyncio.Semaphore(settings.kaiten_max_concurrency)
        self._session: Optional[aiohttp.ClientSession] = None
        self._session_loop: Optional[asyncio.AbstractEventLoop] = None
        # Состояние здоровья пула токенов (без исключения из ротации).
        self._token_fail_streak: Dict[str, int] = {}
        self._token_last_alert_at: Dict[str, float] = {}
        self._token_alert_cooldown_sec = 300.0
        self._token_rr_cursor = 0
        self._token_cooldown_until: Dict[str, float] = {}
        self._token_cooldown_sec = 1.5
        self._rr_runtime: Optional[RedisRuntime] = None
        self._rr_runtime_checked = False

    def _build_default_headers(self) -> Dict[str, str]:
        """Базовые заголовки HTTP-клиента Kaiten."""
        # Kaiten иногда отдаёт br, который aiohttp/brotlicffi не может распаковать (400 на read).
        # gzip/deflate стабильно работают — br не запрашиваем.
        return {
            "Content-Type": "application/json",
            "Accept-Encoding": "gzip, deflate",
        }

    async def _get_session(self) -> aiohttp.ClientSession:
        """Вернуть активную HTTP-сессию или создать новую для текущего loop."""
        current_loop = asyncio.get_running_loop()
        if (
            self._session is None
            or self._session.closed
            or self._session_loop is not current_loop
        ):
            if self._session is not None and not self._session.closed:
                await self._session.close()
            self._session = aiohttp.ClientSession(headers=self.headers)
            self._session_loop = current_loop
        return self._session

    async def close(self) -> None:
        """Корректно закрыть HTTP-сессию клиента."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None
        self._session_loop = None

    def _pick_api_key(self) -> Optional[str]:
        """Выбирает токен Kaiten для запроса (распределение нагрузки)."""
        return self._pick_api_key_for_attempt(set())

    def _ensure_token_runtime_state(self) -> None:
        """Инициализирует runtime-состояние токенов при необходимости."""
        if not hasattr(self, "_token_fail_streak"):
            self._token_fail_streak = {}
        if not hasattr(self, "_token_last_alert_at"):
            self._token_last_alert_at = {}
        if not hasattr(self, "_token_alert_cooldown_sec"):
            self._token_alert_cooldown_sec = 300.0
        if not hasattr(self, "_token_rr_cursor"):
            self._token_rr_cursor = 0
        if not hasattr(self, "_token_cooldown_until"):
            self._token_cooldown_until = {}
        if not hasattr(self, "_token_cooldown_sec"):
            self._token_cooldown_sec = 1.5
        if not hasattr(self, "_rr_runtime"):
            self._rr_runtime = None
        if not hasattr(self, "_rr_runtime_checked"):
            self._rr_runtime_checked = False

    def _get_global_rr_start_index(self, candidates_count: int) -> Optional[int]:
        """Возвращает стартовый индекс глобального round-robin из Redis."""
        if candidates_count <= 0:
            return None
        self._ensure_token_runtime_state()
        if not bool(getattr(settings, "redis_required", False)):
            return None
        if not self._rr_runtime_checked:
            try:
                self._rr_runtime = RedisRuntime(required=False)
            except Exception:
                self._rr_runtime = None
            self._rr_runtime_checked = True
        runtime = self._rr_runtime
        client = getattr(runtime, "client", None) if runtime is not None else None
        if client is None:
            return None
        key = f"{settings.redis_key_prefix}:kaiten:token_rr_cursor"
        try:
            seq = int(client.incr(key))
        except Exception as exc:
            logger.log("SYSTEM", "ℹ️ Kaiten token RR fallback to local cursor: {}", exc)
            return None
        return max(0, (seq - 1) % candidates_count)

    def _get_available_api_keys(self) -> list[str]:
        """Возвращает доступные API-ключи для ротации."""
        self._ensure_token_runtime_state()
        keys = [str(k).strip() for k in (getattr(self, "api_keys", None) or []) if str(k).strip()]
        if not keys:
            fallback = str(getattr(self, "api_key", "") or "").strip()
            return [fallback] if fallback else []
        return keys

    def _pick_api_key_for_attempt(self, attempted_tokens: Set[str]) -> Optional[str]:
        """Выбирает ключ для попытки запроса с учетом уже использованных."""
        self._ensure_token_runtime_state()
        candidates = self._get_available_api_keys()
        if not candidates:
            return None
        now = time.monotonic()
        cooldown_until = getattr(self, "_token_cooldown_until", {})
        ready = [k for k in candidates if now >= float(cooldown_until.get(k, 0.0))]
        # Сначала отдаем приоритет "свежим" ключам в пределах текущего запроса.
        pool = [k for k in ready if k not in attempted_tokens]
        if not pool:
            pool = ready
        # Fail-safe: если все ключи в cooldown, используем весь пул
        # (иначе можем полностью остановить трафик).
        if not pool:
            pool = [k for k in candidates if k not in attempted_tokens] or candidates

        token = random.choice(pool)
        self._token_rr_cursor = (candidates.index(token) + 1) % max(1, len(candidates))
        return token

    def _mark_token_success(self, token: Optional[str]) -> None:
        """Сбрасывает счетчик ошибок для успешного токена."""
        self._ensure_token_runtime_state()
        sid = str(token or "").strip()
        if not sid:
            return
        self._token_fail_streak[sid] = 0

    def _mark_token_failure(
        self,
        token: Optional[str],
        status_code: int,
        reason: str,
        attempt_no: int = 1,
        max_retries: int = 5,
    ) -> None:
        """Учитывает сбой токена и публикует warning-алерт."""
        self._ensure_token_runtime_state()
        sid = str(token or "").strip()
        if not sid:
            return
        if status_code not in {403, 429}:
            return
        self._token_fail_streak[sid] = int(self._token_fail_streak.get(sid, 0)) + 1
        if int(status_code) == 429:
            self._token_cooldown_until[sid] = max(
                float(self._token_cooldown_until.get(sid, 0.0)),
                time.monotonic() + float(self._token_cooldown_sec),
            )
        warning_from_attempt = max(1, int(max_retries) - 1)
        if int(attempt_no) < warning_from_attempt:
            logger.log(
                "SYSTEM",
                "ℹ️ Kaiten token degraded (soft): status={} attempt={}/{} reason={}",
                status_code,
                attempt_no,
                max_retries,
                reason,
            )
            return
        logger.warning(
            "⚠️ Kaiten token unhealthy: status={} attempt={}/{} reason={}",
            status_code,
            attempt_no,
            max_retries,
            reason,
        )
        self._publish_token_issue_alert_once(sid, status_code, reason)

    def _publish_token_issue_alert_once(self, token: str, status_code: int, reason: str) -> None:
        """Публикует алерт о проблемном токене не чаще cooldown-периода."""
        self._ensure_token_runtime_state()
        now = time.monotonic()
        key = f"{token}:{status_code}"
        last_ts = float(self._token_last_alert_at.get(key, 0.0))
        if last_ts and (now - last_ts) < float(self._token_alert_cooldown_sec):
            return
        self._token_last_alert_at[key] = now
        masked = f"{token[:4]}...{token[-4:]}" if len(token) > 8 else token
        publish_alert(
            level="warning",
            title="Kaiten token degraded",
            message=(
                f"Token {masked} returned status {status_code}. "
                f"Reason: {reason}. Requests continue with full token pool."
            ),
            service="kaiten-client",
            context={"status_code": int(status_code), "token_masked": masked},
        )

    @staticmethod
    def _is_valid_kaiten_id(raw_id: Optional[str]) -> bool:
        """Проверяет корректность идентификатора ресурса Kaiten."""
        sid = str(raw_id or "").strip()
        return bool(sid) and sid.isdigit()

    @staticmethod
    def _extract_resource_id(endpoint: str, resource_prefix: str) -> Optional[str]:
        """Извлекает идентификатор ресурса из endpoint `/{resource}/{id}`."""
        normalized = str(endpoint or "").strip()
        if not normalized.startswith(resource_prefix):
            return None
        tail = normalized[len(resource_prefix):]
        if not tail:
            return None
        first_segment = tail.split("?", 1)[0].split("/", 1)[0].strip()
        return first_segment or None

    def _is_invalid_single_resource_get(self, method: str, endpoint: str) -> bool:
        """Возвращает `True`, если GET по одиночному ресурсу имеет мусорный id."""
        if str(method).upper() != "GET":
            return False

        card_id = self._extract_resource_id(endpoint, "/cards/")
        if card_id is not None and not self._is_valid_kaiten_id(card_id):
            logger.warning("🚫 Пропускаем GET /cards с невалидным id: {}", card_id)
            return True

        board_id = self._extract_resource_id(endpoint, "/boards/")
        if board_id is not None and not self._is_valid_kaiten_id(board_id):
            logger.warning("🚫 Пропускаем GET /boards с невалидным id: {}", board_id)
            return True

        return False

    @staticmethod
    def _is_single_card_get(method: str, endpoint: str) -> bool:
        """Проверяет, что запрос читает конкретную карточку `/cards/{id}`."""
        if str(method).upper() != "GET":
            return False
        normalized = str(endpoint or "").strip()
        return normalized.startswith("/cards/") and "?" not in normalized

    @staticmethod
    def _is_single_board_get(method: str, endpoint: str) -> bool:
        """Проверяет, что запрос читает конкретную доску `/boards/{id}`."""
        if str(method).upper() != "GET":
            return False
        normalized = str(endpoint or "").strip()
        return normalized.startswith("/boards/") and "?" not in normalized

    @staticmethod
    def _is_deleted_checklist_item_race(status: int, response_text: str) -> bool:
        """Определяет 404 гонку, когда подпункт уже удален другим сервисом."""
        if int(status) != 404:
            return False
        text = str(response_text or "")
        return "Checklist item with id" in text and "not found" in text

    async def _make_request(self, method: str, endpoint: str, data: Optional[Dict] = None, params: Optional[Dict] = None, max_retries: int = 5) -> Optional[Dict[str, Any]]:
        """Базовый метод для выполнения запросов к Kaiten API с повторными попытками"""
        method = str(method or "").strip().upper()
        endpoint = str(endpoint or "").strip()
        if not method:
            logger.error("❌ Kaiten API request skipped: empty HTTP method")
            return None
        if not endpoint.startswith("/"):
            logger.error("❌ Kaiten API request skipped: invalid endpoint '{}'", endpoint)
            return None
        if self._is_invalid_single_resource_get(method, endpoint):
            return None

        url = f"{self.base_url}{endpoint}"
        
        # Ограничиваем количество параллельных запросов
        async with self._request_semaphore:
            attempted_tokens: Set[str] = set()
            rate_limit_api_key: Optional[str] = None
            attempt = 0
            while attempt < max_retries:
                try:
                    attempt_no = attempt + 1
                    started_at = time.perf_counter()
                    if rate_limit_api_key:
                        selected_api_key = rate_limit_api_key
                    else:
                        selected_api_key = self._pick_api_key_for_attempt(attempted_tokens)
                        attempted_tokens.add(str(selected_api_key or ""))
                    request_headers = dict(getattr(self, "headers", {}) or {})
                    if selected_api_key:
                        request_headers["Authorization"] = f"Bearer {selected_api_key}"
                    logger.log(
                        "API_INPUT",
                        "🌐 Kaiten API request: method={}, endpoint={}, attempt={}/{}, params={}, body={}",
                        method,
                        endpoint,
                        attempt_no,
                        max_retries,
                        json.dumps(params, ensure_ascii=False) if params else "{}",
                        json.dumps(data, ensure_ascii=False) if data else "{}",
                    )
                    session = await self._get_session()
                    async with session.request(method, url, json=data, params=params, headers=request_headers) as response:
                        response_text = await response.text()
                        elapsed_ms = int((time.perf_counter() - started_at) * 1000)
                        logger.log(
                            "API_OUTPUT",
                            "🌐 Kaiten API response: method={}, endpoint={}, attempt={}/{}, status={}, elapsed_ms={}",
                            method,
                            endpoint,
                            attempt_no,
                            max_retries,
                            response.status,
                            elapsed_ms,
                        )

                        if response.status in [200, 201]:
                            self._mark_token_success(selected_api_key)
                            rate_limit_api_key = None
                            if response_text:
                                return await response.json()
                            return {}
                        elif response.status == 403:
                            # Для GET /cards/{id} 403 часто означает удаленную/скрытую карточку.
                            # В этом кейсе не делаем ретраи и не шумим warning-логами.
                            if self._is_single_card_get(method, endpoint):
                                logger.log(
                                    "SYSTEM",
                                    "🗑️ Карточка недоступна (удалена или нет доступа): {} {}",
                                    method,
                                    endpoint,
                                )
                                return None
                            if self._is_single_board_get(method, endpoint):
                                logger.log(
                                    "SYSTEM",
                                    "🗂️ Доска недоступна (удалена или нет доступа): {} {}",
                                    method,
                                    endpoint,
                                )
                                return None
                            # Для остальных 403 также не делаем ретраи по запросу пользователя.
                            logger.log("SYSTEM", "🚫 Forbidden 403: {} {}", method, endpoint)
                            return None
                        else:
                            if self._is_deleted_checklist_item_race(response.status, response_text):
                                logger.log(
                                    "SYSTEM",
                                    "⚠️ Гонка данных: пункт checklist уже удалён, пропускаем запрос без ретрая: {} {} | {}",
                                    method,
                                    endpoint,
                                    response_text,
                                )
                                return None
                            self._mark_token_failure(
                                selected_api_key,
                                response.status,
                                response_text,
                                attempt_no=attempt_no,
                                max_retries=max_retries,
                            )
                            # Для остальных ошибок делаем повторные попытки
                            if attempt < max_retries - 1:
                                if response.status == 429:
                                    rate_limit_api_key = selected_api_key
                                    wait_time = self._RATE_LIMIT_RETRY_WAITS_SEC[
                                        min(attempt, len(self._RATE_LIMIT_RETRY_WAITS_SEC) - 1)
                                    ]
                                    logger.log(
                                        "SYSTEM",
                                        "🔄 Ошибка 429, повтор {}/{} через {}сек (тот же токен, без reroute)",
                                        attempt_no,
                                        max_retries,
                                        wait_time,
                                    )
                                else:
                                    rate_limit_api_key = None
                                    wait_time = float((attempt + 1) * 2)
                                    wait_time += random.uniform(0.0, 0.7)
                                    if attempt_no < max(1, max_retries - 1):
                                        logger.log(
                                            "SYSTEM",
                                            "🔄 Ошибка {}, повторная попытка {}/{} через {}сек",
                                            response.status,
                                            attempt_no,
                                            max_retries,
                                            wait_time,
                                        )
                                    else:
                                        logger.warning(
                                            "🔄 Ошибка {}, повторная попытка {}/{} через {}сек",
                                            response.status,
                                            attempt_no,
                                            max_retries,
                                            wait_time,
                                        )
                                await asyncio.sleep(wait_time)
                                attempt += 1
                                continue
                            else:
                                logger.error(f"❌ Ошибка API запроса после {max_retries} попыток: {response.status} - {response_text}")
                                return None
                except Exception as e:
                    if attempt < max_retries - 1:
                        attempt_no = attempt + 1
                        wait_time = (attempt + 1) * 2
                        logger.debug(
                            "🌐 Kaiten API exception: method={}, endpoint={}, attempt={}/{}, error={}",
                            method,
                            endpoint,
                            attempt_no,
                            max_retries,
                            str(e),
                        )
                        if attempt_no < max(1, max_retries - 1):
                            logger.log(
                                "SYSTEM",
                                "🔄 Ошибка соединения, повторная попытка {}/{} через {}сек: {}",
                                attempt_no,
                                max_retries,
                                wait_time,
                                e,
                            )
                        else:
                            logger.warning(
                                "🔄 Ошибка соединения, повторная попытка {}/{} через {}сек: {}",
                                attempt_no,
                                max_retries,
                                wait_time,
                                e,
                            )
                        await asyncio.sleep(wait_time)
                        attempt += 1
                        continue
                    else:
                        logger.error(f"❌ Ошибка запроса после {max_retries} попыток: {e}")
                        return None
            
            return None
    
    async def get_board(self, board_id: str) -> Optional[Dict[str, Any]]:
        """Получить информацию о доске"""
        return await self._make_request("GET", f"/boards/{board_id}")

    async def delete_board(self, board_id: str, space_id: str) -> bool:
        """Удалить доску (с параметром force для принудительного удаления)
        
        API Kaiten требует параметр force и в query string, и в теле запроса одновременно.
        """
        endpoint = f"/spaces/{space_id}/boards/{board_id}"
        logger.debug(f"🔧 DELETE запрос: {endpoint} с force (query + body)")
        # API Kaiten требует force и в query параметрах, и в теле запроса
        result = await self._make_request("DELETE", endpoint, 
                                         params={"force": "true"},
                                         data={"force": True})
        return result is not None
    
    async def create_board_copy(self, space_id: str, title: str, source_board_id: str) -> Optional[str]:
        """Создать копию доски и вернуть ID созданной доски"""
        board_data = {
            "title": title,
            "source_board_id": int(source_board_id),
            "clone_cards": True,
            "columns": [],
            "lanes": [{"row_count": 1, "title": "", "sort_order": 1}],
            "move_parents_to_done": True,
            "first_image_is_cover": False,
            "reset_lane_spent_time": False,
            "automove_cards": False
        }
        
        logger.info(f"🔧 Создание копии доски: {board_data['title']}")
        result = await self._make_request("POST", f"/spaces/{space_id}/boards", board_data)
        # Убираем избыточный лог ответа API
        
        if result and 'jobId' in result:
            # Ждем создания доски с повторными попытками
            board_id = await self._wait_for_board_creation(space_id, title)
            if board_id:
                logger.info(f"✅ Найдена доска '{title}': {board_id}")
            else:
                logger.error(f"❌ Доска '{title}' не была создана в течение ожидаемого времени")
            return board_id
        else:
            logger.error(f"❌ Ошибка создания доски - нет jobId в ответе")
        return None
    
    async def _wait_for_board_creation(self, space_id: str, title: str, max_attempts: int = 10, delay: int = 4) -> Optional[str]:
        """Ждем создания доски с повторными попытками поиска"""
        for attempt in range(max_attempts):
            await asyncio.sleep(delay)
            board_id = await self._find_board_by_title(space_id, title)
            if board_id:
                return board_id
            logger.info(f"🔄 Попытка {attempt + 1}/{max_attempts}: доска '{title}' еще не найдена, ждем...")
        
        return None
    
    async def _find_board_by_title(self, space_id: str, title: str) -> Optional[str]:
        """Найти доску по названию"""
        boards = await self._make_request("GET", f"/spaces/{space_id}/boards")
        # Убираем избыточный лог поиска
        # Убираем избыточный лог списка досок
        
        if boards:
            for board in boards:
                if board.get('title') == title:
                    logger.info(f"✅ Найдена доска: {board.get('id')} - {board.get('title')}")
                    return str(board.get('id'))
        logger.warning(f"⚠️ Доска '{title}' не найдена в пространстве {space_id}")
        return None
    
    async def move_board_to_space(self, board_id: str, target_space_id: str, source_space_id: str) -> bool:
        """Переместить доску в другое пространство"""
        move_data = {
            "move_from_space_id": int(source_space_id),
            "notify": False
        }
        result = await self._make_request("PATCH", f"/spaces/{target_space_id}/boards/{board_id}", move_data)
        return result is not None
    
    async def update_board_position(self, board_id: str, space_id: str, left: int = 0, top: int = 1000, sort_order: int = 2000) -> bool:
        """Обновить позицию доски"""
        position_data = {"left": left, "top": top, "sort_order": sort_order, "notify": False}
        result = await self._make_request("PATCH", f"/spaces/{space_id}/boards/{board_id}", position_data)
        return result is not None
    
    async def get_card(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Получить информацию о карточке"""
        return await self._make_request("GET", f"/cards/{card_id}")

    async def update_card(self, card_id: str, update_data: Dict[str, Any]) -> bool:
        """Обновление одной карточки (`PATCH /cards/{id}`).

        Документированный массовый `PATCH /cards` в Kaiten — операция по фильтрам с ответом 202 и
        фоновым job; её не используем в местах, где нужна синхронная цепочка (перенос → родитель,
        описание, пересчёт расписания).
        """
        if "notify" not in update_data:
            update_data["notify"] = False
        result = await self._make_request("PATCH", f"/cards/{card_id}", update_data)
        return result is not None
    
    async def add_parent_to_card(self, child_card_id: str, parent_card_id: str) -> bool:
        """Добавляет родительскую связь к карточке (ребенок -> родитель)"""
        try:
            relation_data = {
                "card_id": int(parent_card_id),
                "notify": False
            }
            result = await self._make_request("POST", f"/cards/{child_card_id}/parents", relation_data)
            if result:
                logger.debug(f"✅ Установлена родительская связь: {parent_card_id} -> {child_card_id}")
                return True
            else:
                logger.error(f"❌ Ошибка установки родительской связи для карточки {child_card_id}")
                return False
        except Exception as e:
            logger.error(f"❌ Ошибка добавления родителя к карточке {child_card_id}: {e}")
            return False
    
    async def get_board_cards(self, board_id: str, limit: int = 100, offset: int = 0) -> Optional[list]:
        """Получить страницу карточек доски."""
        try:
            cards = await self._make_request(
                "GET", f"/cards?board_id={board_id}&limit={limit}&offset={offset}"
            )
            return cards if cards else []
        except Exception as e:
            logger.error(f"❌ Ошибка получения карточек доски {board_id}: {e}")
            return []

    async def get_all_board_cards(self, board_id: str, page_size: int = 100) -> list:
        """Получить все карточки доски с пагинацией."""
        all_cards = []
        offset = 0
        while True:
            chunk = await self.get_board_cards(board_id, limit=page_size, offset=offset)
            if not chunk:
                break
            all_cards.extend(chunk)
            if len(chunk) < page_size:
                break
            offset += page_size
        return all_cards