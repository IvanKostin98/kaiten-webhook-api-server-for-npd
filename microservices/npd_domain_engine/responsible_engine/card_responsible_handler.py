from typing import Dict, Any, Optional
from loguru import logger

from microservices.npd_workflow_engine.handlers.base_handler import BaseHandler
from core.config import settings
from microservices.npd_domain_engine.checklist_engine.checklist_metadata_store import ChecklistMetadataStore
from microservices.npd_domain_engine.responsible_engine.application.responsible_assignment_service import (
    ResponsibleAssignmentService,
)
from microservices.npd_domain_engine.responsible_engine.domain.card_update_context import CardUpdateContext
from microservices.npd_domain_engine.responsible_engine.domain.trigger_policy import ResponsibleTriggerPolicy
from microservices.npd_domain_engine.responsible_engine.infrastructure.card_repository import ResponsibleCardRepository
from core.utils.card_phase import resolve_card_phase
from core.utils.field_ownership import PHASE_QUEUE, PHASE_WORK


class CardResponsibleHandler(BaseHandler):
    """Обработчик назначения ответственных при перемещении карточки в 'В работе'"""
    
    def __init__(self, kaiten_client, metadata_store: Optional[ChecklistMetadataStore] = None):
        """Инициализирует экземпляр класса."""
        super().__init__(kaiten_client)
        self.metadata_store = metadata_store or ChecklistMetadataStore()
        self._init_components()

    def _init_components(self) -> None:
        """Инициализирует внутренние сервисы и репозитории обработчика."""
        self.policy = ResponsibleTriggerPolicy(
            trigger_board_id=settings.trigger_board_id,
            work_column_id=settings.work_column_id,
        )
        if hasattr(self, "kaiten_client"):
            self.card_repository = ResponsibleCardRepository(self.kaiten_client)
            self.assignment_service = ResponsibleAssignmentService(
                kaiten_client=self.kaiten_client,
                metadata_store=self.metadata_store,
            )

    def _ensure_components(self) -> None:
        """
        Инициализирует зависимости для тестов, где объект создан через __new__.
        Это сохраняет обратную совместимость старых unit-тестов.
        """
        if not hasattr(self, "metadata_store"):
            self.metadata_store = ChecklistMetadataStore()
        if (
            not hasattr(self, "policy")
            or (hasattr(self, "kaiten_client") and (not hasattr(self, "card_repository") or not hasattr(self, "assignment_service")))
        ):
            self._init_components()
    
    async def handle(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Запускает логику назначения ответственных по событию карточки."""
        if payload.get("event") != "card:update":
            return None
        self._ensure_components()

        context = self._extract_context(payload)
        if not context:
            return None

        column_changed = bool(
            context.new_column_id
            and context.new_column_id != context.old_column_id
        )

        # Kaiten часто шлёт только card:update goals_done (без checklist_item:update) — догон волны 2+.
        if "goals_done" in context.changes and not column_changed:
            return await self._try_catch_up_launch_waves(context.card_id, source="goals_done")

        # Проверяем, является ли новая колонка колонкой "В работе"
        moved_to_work = False
        old_column_is_work = False

        from core.utils.board_resolver import resolve_actual_board_id
        kaiten = getattr(self, "kaiten_client", None)
        actual_board_id = await resolve_actual_board_id(context.card_id, payload, kaiten) or context.board_id

        if (
            actual_board_id != settings.trigger_board_id
            and column_changed
            and str(context.new_column_id) != str(settings.work_column_id)
            and hasattr(self, "kaiten_client")
            and hasattr(self.kaiten_client, "get_board")
        ):
            board_info = await self.kaiten_client.get_board(actual_board_id)
            if board_info:
                for column in board_info.get('columns', []):
                    col_id = str(column.get('id'))
                    col_title = column.get('title', '').lower()
                    is_work_col = 'работе' in col_title or 'work' in col_title
                    
                    if is_work_col:
                        if context.new_column_id and context.new_column_id == col_id and context.new_column_id != context.old_column_id:
                            moved_to_work = True
                        if context.old_column_id == col_id:
                            old_column_is_work = True

        # fallback: если доска не доступна, используем настроенный work_column_id
        if not moved_to_work and column_changed:
            moved_to_work = str(context.new_column_id) == str(settings.work_column_id)
        if not old_column_is_work and context.old_column_id:
            old_column_is_work = str(context.old_column_id) == str(settings.work_column_id)

        if moved_to_work and column_changed:
            moved_to_work = await self._is_queue_to_work_transition(
                context,
                actual_board_id,
                preliminary_moved_to_work=moved_to_work,
            )

        decision = self.policy.evaluate(context, moved_to_work=moved_to_work, old_column_is_work=old_column_is_work)
        if not decision.should_process:
            return None

        card_id = context.card_id
        if not decision.moved_to_work:
            if not hasattr(self, "card_repository"):
                raise AttributeError("CardResponsibleHandler.card_repository is not initialized")
            card_full = await self.card_repository.get_card(card_id)
            if not card_full:
                return None
            if not await self._is_card_in_work(card_full):
                return None
            if not await self._card_needs_sync(str(card_id), card_full):
                return None
            logger.info(f"🩹 Карточка {card_id} в 'В работе' требует догоняющего назначения ответственных")
        else:
            logger.info(f"🎯 Карточка {card_id} перемещена в 'В работе', назначаем ответственных")

        result = await self._assign_responsibles_to_card(
            card_id,
            initial_move_to_work=decision.moved_to_work,
        )

        return result

    async def handle_catch_up_if_needed(self, card_id: str) -> Optional[Dict[str, Any]]:
        """Если карточка уже в «В работе», но ответственные не синхронизированы — назначаем (после PATCH чеклиста)."""
        return await self._try_catch_up_launch_waves(card_id, source="checklist_item")

    async def _try_catch_up_launch_waves(
        self,
        card_id: str,
        *,
        source: str = "checklist_item",
    ) -> Optional[Dict[str, Any]]:
        """Догоняет следующую волну типа запуска (stage_2+), если карточка в работе."""
        if not card_id:
            return None
        self._ensure_components()
        if not hasattr(self, "card_repository"):
            raise AttributeError("CardResponsibleHandler.card_repository is not initialized")
        card_full = await self.card_repository.get_card(card_id)
        if not card_full:
            logger.debug(
                "Process|LaunchWaveCatchUpSkipped|card_id={}|source={}|reason=card_not_found",
                card_id,
                source,
            )
            return None
        if str(card_full.get("board_id") or "") == str(settings.trigger_board_id):
            logger.debug(
                "Process|LaunchWaveCatchUpSkipped|card_id={}|source={}|reason=trigger_board",
                card_id,
                source,
            )
            return None
        if not await self._is_card_in_work(card_full):
            logger.debug(
                "Process|LaunchWaveCatchUpSkipped|card_id={}|source={}|reason=not_in_work|column_id={}",
                card_id,
                source,
                card_full.get("column_id"),
            )
            return None
        if not await self._card_needs_sync(str(card_id), card_full):
            logger.debug(
                "Process|LaunchWaveCatchUpSkipped|card_id={}|source={}|reason=no_sync_needed",
                card_id,
                source,
            )
            return None
        logger.info(
            "Process|LaunchWaveCatchUpStarted|card_id={}|source={}",
            card_id,
            source,
        )
        return await self._assign_responsibles_to_card(card_id, initial_move_to_work=False)

    async def _is_queue_to_work_transition(
        self,
        context: CardUpdateContext,
        board_id: str,
        *,
        preliminary_moved_to_work: bool,
    ) -> bool:
        """True только при переходе из «Очередь» в «В работе» (первая волна типа запуска)."""
        if not preliminary_moved_to_work:
            return False
        if not context.new_column_id or context.new_column_id == context.old_column_id:
            return False
        if not hasattr(self, "kaiten_client") or not context.old_column_id:
            return False

        cache: Dict[str, Dict[str, str]] = {}
        get_board = self.kaiten_client.get_board
        old_phase = await resolve_card_phase(
            {"board_id": board_id, "column_id": context.old_column_id},
            get_board=get_board,
            cache=cache,
        )
        if old_phase != PHASE_QUEUE:
            backlog_ids = {str(cid).strip() for cid in (settings.backlog_column_ids or []) if str(cid).strip()}
            if not backlog_ids or str(context.old_column_id) not in backlog_ids:
                return False

        new_phase = await resolve_card_phase(
            {"board_id": board_id, "column_id": context.new_column_id},
            get_board=get_board,
            cache=cache,
        )
        if new_phase == PHASE_WORK:
            return True
        return str(context.new_column_id) == str(settings.work_column_id)

    async def _is_card_in_work(self, card_full: Dict[str, Any]) -> bool:
        """True, если карточка в колонке «В работе» (по фазе доски, не только WORK_COLUMN_ID из env)."""
        column_id = str(card_full.get("column_id") or "").strip()
        board_id = str(card_full.get("board_id") or "").strip()
        if not column_id:
            return False
        if board_id and board_id == str(settings.trigger_board_id):
            return False
        if column_id == str(settings.work_column_id):
            return True
        if not hasattr(self, "kaiten_client") or not board_id:
            return False

        cache: Dict[str, Dict[str, str]] = {}
        get_board = self.kaiten_client.get_board
        phase = await resolve_card_phase(
            {"board_id": board_id, "column_id": column_id},
            get_board=get_board,
            cache=cache,
        )
        if phase == PHASE_WORK:
            return True

        board_info = await get_board(board_id)
        if not board_info:
            return False
        for column in board_info.get("columns", []) or []:
            col_id = str(column.get("id") or "").strip()
            if col_id != column_id:
                continue
            title = str(column.get("title") or "").lower()
            return ("работе" in title) or ("work" in title) or ("working" in title)
        return False

    def _extract_card_data(self, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Извлекает ключевые поля карточки из payload."""
        context = self._extract_context(payload)
        if not context:
            return None
        return {
            "id": context.card_id,
            "board_id": context.board_id,
            "new_column_id": context.new_column_id,
            "old_column_id": context.old_column_id,
        }

    @staticmethod
    def _extract_context(payload: Dict[str, Any]) -> Optional[CardUpdateContext]:
        """Извлекает контекст."""
        context = CardUpdateContext.from_payload(payload)
        if not context.card_id:
            return None
        return context

    async def _card_needs_sync(self, card_id: str, card_full: Dict[str, Any]) -> bool:
        """Проверяет, нужна ли догоняющая синхронизация ответственных."""
        if not hasattr(self, "assignment_service"):
            raise AttributeError("CardResponsibleHandler.assignment_service is not initialized")
        return await self.assignment_service.card_needs_sync(card_id, card_full)

    async def _assign_responsibles_to_card(self, card_id: str, *, initial_move_to_work: bool = False):
        """Назначает ответственных через родительскую карточку (волнами типа запуска)."""
        try:
            # НОВЫЙ СПОСОБ: находим родительскую карточку через parents_ids
            parent_card_id = await self._get_parent_card_id(card_id)
            if not parent_card_id:
                logger.warning(f"⚠️ У карточки {card_id} нет родительской карточки")
                return None

            logger.info(f"🔗 Найдена родительская карточка: {parent_card_id}")
            
            # Используем общий метод с известным parent_card_id
            return await self._assign_responsibles_to_card_by_parent(
                card_id,
                parent_card_id,
                initial_move_to_work=initial_move_to_work,
            )
            
        except Exception as e:
            logger.error(f"❌ Ошибка назначения ответственных: {e}")
            return None

    async def _get_parent_card_id(self, card_id: str) -> Optional[str]:
        """Возвращает идентификатор родительской карточки."""
        try:
            if not hasattr(self, "card_repository"):
                raise AttributeError("CardResponsibleHandler.card_repository is not initialized")
            parent_id = await self.card_repository.resolve_parent_card_id(str(card_id))
            if parent_id:
                logger.debug(f"✅ Найдена родительская карточка: {parent_id}")
                return parent_id
            logger.warning(f"⚠️ У карточки {card_id} нет родительских связей")
            return None
        except Exception as e:
            logger.error(f"❌ Ошибка получения родительской карточки: {e}")
            return None

    async def _assign_responsibles_to_card_by_parent(
        self,
        card_id: str,
        parent_card_id: str,
        *,
        initial_move_to_work: bool = False,
    ):
        """Назначает ответственных по метаданным родительской карточки."""
        try:
            if not hasattr(self, "assignment_service"):
                raise AttributeError("CardResponsibleHandler.assignment_service is not initialized")
            return await self.assignment_service.assign_by_parent(
                str(card_id),
                str(parent_card_id),
                initial_move_to_work=initial_move_to_work,
            )
            
        except Exception as e:
            logger.error(f"❌ Ошибка назначения ответственных: {e}")
            return None