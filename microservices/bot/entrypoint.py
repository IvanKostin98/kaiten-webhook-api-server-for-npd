import asyncio
from loguru import logger
from core.logger import setup_logging
from microservices.bot.consumer import BotKafkaProcessor

async def main():
    """Запускает точку входа микросервиса."""
    setup_logging("npd_bot_service")
    logger.info("🚀 npd-bot-service запускается...")
    processor = BotKafkaProcessor()
    try:
        await processor.start()
    finally:
        await processor.stop()

if __name__ == "__main__":
    asyncio.run(main())
