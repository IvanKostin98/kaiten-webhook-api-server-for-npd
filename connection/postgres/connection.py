import pandas as pd
import os
import asyncpg
import psycopg
from loguru import logger
import urllib3
from core.config import settings


# Отключаем предупреждения SSL
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

class ConnectionPG_async:
    """Асинхронный контекстный менеджер подключения к PostgreSQL."""
    def __init__(self, host=None, port=None, database=None, user=None, password=None):
        """Дефолтное подключение проставил, бд можно поменять"""
        self.host = host or settings.postgres_host or os.getenv('POSTGRES_HOST')
        self.port = port or settings.postgres_port or os.getenv('POSTGRES_PORT')
        self.database = database or settings.postgres_db or os.getenv('POSTGRES_DB')
        self.user = user or settings.postgres_user or os.getenv('POSTGRES_USER')
        self.password = password or settings.postgres_password or os.getenv('POSTGRES_PASSWORD')
        self.connection = None


    async def __aenter__(self):
        """Открывает асинхронное соединение с базой."""
        try:
            self.connection = await asyncpg.connect(
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password
            )
            # Возвращаем само подключение, чтобы иметь доступ к его методам
            return self.connection
        except Exception as e:
            logger.error(f"Ошибка при подключении: {e}")
            raise  # проброс исключения дальше


    async def __aexit__(self, exc_type, exc, tb):
        """Закрывает асинхронное соединение при выходе из контекста."""
        if self.connection:
            try:
                await self.connection.close()
            except Exception as e:
                logger.error(f"Ошибка при закрытии соединения: {e}")

    async def fetch(self, sql, *args):
        """Возвращает результат запроса."""
        if not self.connection:
            logger.info(f"Нет активного соединения для выполнения запроса.")
            raise RuntimeError("Нет активного соединения для выполнения запроса.")
        try:
            return await self.connection.fetch(sql, *args)
        except Exception as e:
            logger.error(f"Ошибка при выполнении запроса: {e}")
            raise


class ConnectionPG_sync:
    """Синхронный контекстный менеджер подключения к PostgreSQL."""
    
    def __init__(self, 
                 host=None,
                 port=None,
                 database=None,
                 user=None,
                 password=None):
        """Дефолтное подключение проставил, бд можно поменять"""
        self.host = host or settings.postgres_host or os.getenv('POSTGRES_HOST')
        self.port = port or settings.postgres_port or os.getenv('POSTGRES_PORT')
        self.database = database or settings.postgres_db or os.getenv('POSTGRES_DB')
        self.user = user or settings.postgres_user or os.getenv('POSTGRES_USER')
        self.password = password or settings.postgres_password or os.getenv('POSTGRES_PASSWORD')
        self.connection = None

    def __enter__(self):
        """Контекстный менеджер для подключения"""
        try:
            self.connection = psycopg.connect(
                host=self.host,
                port=self.port,
                dbname=self.database,
                user=self.user,
                password=self.password
            )
            return self.connection
        except Exception as e:
            logger.error(f"Ошибка при подключении: {e}")
            raise

    def __exit__(self, exc_type, exc, tb):
        """Закрытие подключения при выходе из контекста"""
        if self.connection:
            try:
                self.connection.close()
            except Exception as e:
                logger.error(f"Ошибка при закрытии соединения: {e}")


class ConnectionPG_methods():
    """Набор утилит для чтения и пакетной записи в PostgreSQL."""
    @staticmethod
    async def PG_dql(sql, *args):
        """Выполняет асинхронный SELECT и возвращает результат как DataFrame."""
        try:
            async with ConnectionPG_async() as db:
                result = await db.fetch(sql, *args)
                # Преобразуем список Record в список словарей
                records = [dict(record) for record in result]
                # Создаем DataFrame из списка словарей
                df = pd.DataFrame(records)
                return df
        except Exception as e:
            logger.error(f"Ошибка: {e}, при выполнении запроса:  {sql}")
            raise
    
    @staticmethod
    def PG_dql_sync(sql, *args):
        """Выполняет синхронный SELECT и возвращает результат как DataFrame."""
        try:
            with ConnectionPG_sync() as db:
                with db.cursor() as cursor:
                    cursor.execute(sql, args)
                    
                    # Получаем названия колонок
                    columns = [desc.name for desc in cursor.description]
                    # Получаем данные
                    result = cursor.fetchall()
                    
                    # Преобразуем в DataFrame
                    df = pd.DataFrame(result, columns=columns)
                    return df
                    
        except Exception as e:
            logger.error(f"Ошибка: {e}, при выполнении запроса: {sql}")
            raise

    @staticmethod
    async def PG_executemany(sql, args_list):
        """Выполняет пакетную асинхронную запись через `executemany`."""
        try:
            async with ConnectionPG_async() as db:
                await db.executemany(sql, args_list)
        except Exception as e:
            logger.error(f"Ошибка: {e}, при выполнении executemany:  {sql}")