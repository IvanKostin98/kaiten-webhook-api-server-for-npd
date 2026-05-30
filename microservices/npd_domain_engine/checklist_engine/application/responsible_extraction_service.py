import time
from typing import Any, Dict, List

from loguru import logger

from core.config import settings


class ResponsibleExtractionService:
    """Извлекает и нормализует ответственных из полей карточки."""

    def __init__(self, manager):
        """Инициализирует экземпляр класса."""
        self.manager = manager

    async def extract_from_card(self, card: Dict[str, Any]) -> Dict[str, List[str]]:
        """Извлекает ВСЕХ ответственных из полей карточки проекта (оптимизировано)."""
        responsibles: Dict[str, List[str]] = {}

        try:
            properties = card.get("properties", {})
            field_mapping = settings.field_mapping

            def add_user_to_responsible(responsible_type: str, user_id: str) -> None:
                """Добавляет пользователя в список для типа ответственного."""
                user_id = str(user_id or "").strip()
                if not user_id:
                    return
                responsibles.setdefault(responsible_type, [])
                if user_id not in responsibles[responsible_type]:
                    responsibles[responsible_type].append(user_id)

            def iter_field_entries(field_value: Any) -> List[Any]:
                """Преобразует значение поля в список элементов."""
                if field_value is None:
                    return []
                if isinstance(field_value, list):
                    return field_value
                if isinstance(field_value, dict):
                    for nested_key in ("value", "users", "items"):
                        nested = field_value.get(nested_key)
                        if isinstance(nested, list):
                            return nested
                    return [field_value]
                return [field_value]

            def resolve_responsible_type_from_property_key(prop_key: Any) -> str:
                """Определяет тип ответственного по ключу свойства."""
                key = str(prop_key or "").strip()
                if not key:
                    return ""
                by_id = str(field_mapping.get(key) or "").strip()
                if by_id:
                    return by_id
                if key.isdigit():
                    by_id = str(field_mapping.get(f"id_{key}") or "").strip()
                    if by_id:
                        return by_id

                key_norm = self.manager._normalize_responsible_type(key)
                key_compact = self.manager._compact_responsible_type(key)
                if not key_norm and not key_compact:
                    return ""

                prefix = str(getattr(settings, "responsible_field_prefix", "") or "").strip()
                for mapped in field_mapping.values():
                    candidate = str(mapped or "").strip()
                    if not candidate:
                        continue
                    candidate_norm = self.manager._normalize_responsible_type(candidate)
                    candidate_compact = self.manager._compact_responsible_type(candidate)
                    match_norm = {candidate_norm}
                    match_compact = {candidate_compact} if candidate_compact else set()
                    if prefix:
                        prefixed = f"{prefix} {candidate}"
                        match_norm.add(self.manager._normalize_responsible_type(prefixed))
                        prefixed_compact = self.manager._compact_responsible_type(prefixed)
                        if prefixed_compact:
                            match_compact.add(prefixed_compact)
                    if key_norm in match_norm:
                        return candidate
                    if key_compact and key_compact in match_compact:
                        return candidate
                return ""

            unresolved_uid_to_fields: Dict[str, List[str]] = {}
            for field_id, field_value in properties.items():
                responsible_type = resolve_responsible_type_from_property_key(field_id)
                if not responsible_type:
                    continue

                entries = iter_field_entries(field_value)
                for user_data in entries:
                    direct_user_id = ""
                    user_uid = ""
                    if isinstance(user_data, str):
                        token = user_data.strip()
                        if token.isdigit():
                            direct_user_id = token
                        else:
                            user_uid = token
                    elif isinstance(user_data, (int, float)) and not isinstance(user_data, bool):
                        number = int(user_data)
                        if number > 0:
                            direct_user_id = str(number)
                    elif isinstance(user_data, dict):
                        direct_user_id = str(
                            user_data.get("id")
                            or user_data.get("user_id")
                            or ""
                        ).strip()
                        if not direct_user_id:
                            fallback_direct = str(user_data.get("value") or "").strip()
                            if fallback_direct.isdigit():
                                direct_user_id = fallback_direct
                        user_uid = str(user_data.get("uid") or "").strip()

                    if direct_user_id and direct_user_id.isdigit():
                        add_user_to_responsible(responsible_type, direct_user_id)
                        continue

                    if not user_uid:
                        continue
                    unresolved_uid_to_fields.setdefault(user_uid, []).append(responsible_type)

            if not unresolved_uid_to_fields:
                return responsibles

            uuid_to_id = await self.get_users_uid_map()
            if not uuid_to_id:
                logger.warning("⚠️ Не удалось получить map uid->id для резолва ответственных")
                return responsibles

            unresolved_count = 0
            for user_uid, responsible_types in unresolved_uid_to_fields.items():
                user_id = uuid_to_id.get(user_uid)
                if user_id:
                    for responsible_type in responsible_types:
                        add_user_to_responsible(responsible_type, user_id)
                else:
                    unresolved_count += 1

            if unresolved_count:
                logger.warning(
                    "⚠️ Не удалось сопоставить uid ответственных с user_id: {} шт.",
                    unresolved_count,
                )
            return responsibles
        except Exception as exc:
            logger.error(f"❌ Ошибка извлечения ответственных: {exc}")
            return {}

    async def get_users_uid_map(self) -> Dict[str, str]:
        """Возвращает карту соответствия `uid -> user_id`."""
        now = time.monotonic()
        if (
            self.manager._users_uid_to_id_cache
            and (now - self.manager._users_uid_cache_fetched_at) < self.manager._users_uid_cache_ttl_sec
        ):
            return dict(self.manager._users_uid_to_id_cache)

        all_users = await self.manager.kaiten_client._make_request("GET", "/users?limit=1000")
        if not all_users:
            all_users = await self.manager.kaiten_client._make_request("GET", "/users?limit=300")
        if not all_users:
            return dict(self.manager._users_uid_to_id_cache)

        uid_to_id: Dict[str, str] = {}
        for user in all_users:
            user_uuid = str((user or {}).get("uid") or "").strip()
            user_id = (user or {}).get("id")
            if user_uuid and user_id is not None:
                uid_to_id[user_uuid] = str(user_id)

        if uid_to_id:
            self.manager._users_uid_to_id_cache = uid_to_id
            self.manager._users_uid_cache_fetched_at = now
        return dict(uid_to_id)

