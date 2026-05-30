from enum import Enum
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple
import re

class AlertLevel(Enum):
    """Поддерживаемые уровни алертов для бота."""
    BUSINESS = "business"
    WARNING = "warning"
    ERROR = "error"

@dataclass
class Alert:
    _BLOCKERS_MAX_ITEMS = 10
    _BLOCKERS_MAX_CHARS = 2200
    _GENERIC_LIST_MAX_ITEMS = 8
    _GENERIC_LIST_MAX_CHARS = 1400
    _GENERIC_VALUE_MAX_CHARS = 900
    _DETAILS_TOTAL_MAX_CHARS = 3200

    """
    Класс, представляющий алерт для отправки пользователям.
    """
    level: AlertLevel
    message: str
    title: Optional[str] = None
    service: Optional[str] = None

    @staticmethod
    def _human_title(raw: str) -> str:
        """Приводит технический заголовок к читаемому виду."""
        title = str(raw or "").strip()
        mapping = {
            "НарушениеПорядкаЭтапов": "Нарушение порядка этапов",
            "ПросроченныйПунктЧеклиста": "Просрочен пункт согласования",
            "ПреждевременноеСогласованиеБезОтветственного": "Преждевременное согласование без ответственного",
        }
        return mapping.get(title, title)

    @staticmethod
    def _reason_for_title(title: str, raw_message: str = "") -> Optional[str]:
        """Возвращает пояснение для известных типов алертов."""
        if title == "Преждевременное согласование без ответственного":
            key_values = dict(Alert._parse_pipe_key_values(raw_message))
            users_count_raw = str(key_values.get("ответственных_на_триггере") or "1").strip()
            try:
                users_count = max(int(users_count_raw), 1)
            except ValueError:
                users_count = 1
            if users_count > 1:
                return (
                    "Пункт отмечен до назначения ответственных из карточки-триггера. "
                    f"Снимите галочку с пункта — тогда программа сможет разбить его на подпункты "
                    f"({users_count} ответственных по этому типу)."
                )
            return (
                "Пункт отмечен до назначения ответственного из карточки-триггера. "
                "Снимите галочку с пункта — тогда программа сможет назначить ответственного."
            )

        mapping = {
            "Нарушение порядка этапов": "Нельзя завершить текущий пункт: не закрыты предыдущие этапы.",
            "Просрочен пункт согласования": "Срок пункта уже в прошлом, запускается каскадный пересчет сроков.",
        }
        return mapping.get(title)

    @staticmethod
    def _parse_pipe_key_values(raw: str) -> List[Tuple[str, str]]:
        """Разбирает строку вида `key=value|...` в пары ключ-значение."""
        result: List[Tuple[str, str]] = []
        for chunk in str(raw or "").split("|"):
            part = chunk.strip()
            if not part or "=" not in part:
                continue
            key, value = part.split("=", 1)
            key = key.strip()
            value = value.strip()
            if key and value:
                result.append((key, value))
        return result

    @staticmethod
    def _format_blockers(value: str) -> str:
        """Форматирует блокирующие пункты: сортировка + ограничение длины."""
        raw_items = [part.strip() for part in str(value or "").split(";") if str(part or "").strip()]
        if not raw_items:
            return str(value or "").strip()

        def stage_key(text: str) -> int:
            match = re.search(r"\[stage\s+(\d+)\]", text, flags=re.IGNORECASE)
            return int(match.group(1)) if match else 10**6

        sorted_items = sorted(raw_items, key=lambda item: (stage_key(item), item.lower()))
        total_count = len(sorted_items)

        lines: List[str] = []
        used_chars = 0
        taken = 0
        for idx, item in enumerate(sorted_items, start=1):
            if taken >= Alert._BLOCKERS_MAX_ITEMS:
                break
            line = f"{idx}) {item}"
            extra = len(line) + (1 if lines else 0)
            if used_chars + extra > Alert._BLOCKERS_MAX_CHARS:
                break
            lines.append(line)
            used_chars += extra
            taken += 1

        remaining = total_count - taken
        if remaining > 0:
            lines.append(f"... и еще {remaining} пункт(ов)")
        return "\n".join(lines)

    @staticmethod
    def _format_generic_list(value: str) -> str:
        """Форматирует длинные списки `a; b; c` в компактный нумерованный вид."""
        raw_items = [part.strip() for part in str(value or "").split(";") if str(part or "").strip()]
        if len(raw_items) < 2:
            return str(value or "").strip()
        lines: List[str] = []
        used_chars = 0
        taken = 0
        for idx, item in enumerate(raw_items, start=1):
            if taken >= Alert._GENERIC_LIST_MAX_ITEMS:
                break
            line = f"{idx}) {item}"
            extra = len(line) + (1 if lines else 0)
            if used_chars + extra > Alert._GENERIC_LIST_MAX_CHARS:
                break
            lines.append(line)
            used_chars += extra
            taken += 1
        remaining = len(raw_items) - taken
        if remaining > 0:
            lines.append(f"... и еще {remaining} пункт(ов)")
        return "\n".join(lines)

    @staticmethod
    def _truncate_value(value: str, max_chars: int) -> str:
        """Обрезает слишком длинные значения с пометкой."""
        text = str(value or "").strip()
        if len(text) <= max_chars:
            return text
        trimmed = text[:max_chars].rstrip()
        return f"{trimmed} ...[сокращено]"

    @staticmethod
    def _format_details(raw_message: str) -> Optional[str]:
        """Форматирует блок деталей алерта для мессенджера."""
        key_values = Alert._parse_pipe_key_values(raw_message)
        if not key_values:
            return str(raw_message or "").strip() or None
        labels: Dict[str, str] = {
            "карточка": "Карточка",
            "пункт": "Пункт",
            "название_пункта": "Название пункта",
            "инициатор": "Инициатор",
            "тип_ответственного": "Тип ответственного",
            "ответственных_на_триггере": "Ответственных на триггере",
            "режим": "Что сделает программа",
            "родитель": "Карточка-триггер",
            "блокирует": "Блокирующие пункты",
            "срок": "Срок",
            "просрочка_дней": "Просрочка (раб. дн.)",
        }
        lines = []
        for key, value in key_values:
            formatted_value = value
            if key == "блокирует":
                formatted_value = Alert._format_blockers(value)
            elif key == "режим":
                formatted_value = "разбивка на подпункты" if str(value).strip() == "сплит" else "назначение ответственного"
            elif ";" in str(value or ""):
                formatted_value = Alert._format_generic_list(value)
            else:
                formatted_value = Alert._truncate_value(value, Alert._GENERIC_VALUE_MAX_CHARS)
            lines.append(f"• {labels.get(key, key)}: {formatted_value}")
        details_text = "\n".join(lines)
        return Alert._truncate_value(details_text, Alert._DETAILS_TOTAL_MAX_CHARS)
    
    def _header(self) -> str:
        """Формирует шапку алерта с уровнем и сервисом."""
        header = {
            AlertLevel.BUSINESS: "📊 [BUSINESS]",
            AlertLevel.WARNING: "⚠️ [WARNING]",
            AlertLevel.ERROR: "🚨 [ERROR]",
        }.get(self.level, "ℹ️ [INFO]")
        service = str(self.service or "").strip()
        if service:
            header = f"{header} [{service}]"
        return header

    def format_message(self) -> str:
        """
        Форматирует сообщение алерта в зависимости от его уровня.
        """
        header = self._header()
        pretty_title = self._human_title(str(self.title or "").strip())
        reason = self._reason_for_title(pretty_title, self.message)
        details = self._format_details(self.message)

        lines = [header]
        if pretty_title:
            lines.append(f"**{pretty_title}**")
        if reason:
            lines.append(f"❗ {reason}")
        if details:
            lines.append("")
            lines.append("Детали:")
            lines.append(details)
        return "\n".join(lines)
