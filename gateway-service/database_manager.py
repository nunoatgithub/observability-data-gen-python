import logging
from datetime import datetime
from typing import Optional

from sqlalchemy import create_engine, Column, String, DateTime, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import sessionmaker, Session

logger = logging.getLogger(__name__)

Base = declarative_base()


class KeyValueStore(Base):
    """
    Simple key-value store table for testing database operations and instrumentation.
    """
    __tablename__ = 'key_value_store'

    key = Column(String, primary_key=True)
    value = Column(String, nullable=False)
    updated_at = Column(DateTime, nullable=False, default=datetime.now)


class DatabaseManager:
    """
    Manages PostgreSQL database connections and operations.
    Automatically instrumented by OpenTelemetry for database tracing.
    """

    def __init__(self, database_url: str):
        """
        Initialize database connection and create tables.

        Args:
            database_url: PostgreSQL connection URL
        """
        self.engine = create_engine(
            database_url,
            pool_size=5,
            max_overflow=10,
            pool_pre_ping=True,
            echo=False
        )
        self.SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=self.engine)
        self._init_database()
        logger.info("Database manager initialized successfully")

    def _init_database(self):
        """
        Create database tables if they don't exist.
        """
        try:
            Base.metadata.create_all(bind=self.engine)
            logger.info("Database tables initialized")
        except Exception as e:
            logger.error(f"Error initializing database tables: {e}")
            raise

    def get_session(self) -> Session:
        """
        Get a new database session.

        Returns:
            SQLAlchemy session
        """
        return self.SessionLocal()

    def write_key_value(self, key: str, value: str) -> KeyValueStore:
        """
        Write or update a key-value pair in the database.

        Args:
            key: The key to store
            value: The value to store

        Returns:
            The stored KeyValueStore record
        """
        session = self.get_session()
        try:
            logger.info(f"Writing to database: key={key}")

            # Check if key exists
            existing = session.query(KeyValueStore).filter_by(key=key).first()

            if existing:
                existing.value = value
                existing.updated_at = datetime.now()
                record = existing
                logger.info(f"Updated existing key: {key}")
            else:
                record = KeyValueStore(key=key, value=value, updated_at=datetime.now())
                session.add(record)
                logger.info(f"Inserted new key: {key}")

            session.commit()
            session.refresh(record)

            logger.info(f"Successfully wrote key-value pair: key={key}")
            return record
        except Exception as e:
            session.rollback()
            logger.error(f"Error writing to database: {e}")
            raise
        finally:
            session.close()

    def read_key_value(self, key: str) -> Optional[KeyValueStore]:
        """
        Read a key-value pair from the database.

        Args:
            key: The key to retrieve

        Returns:
            The KeyValueStore record or None if not found
        """
        session = self.get_session()
        try:
            logger.info(f"Reading from database: key={key}")
            record = session.query(KeyValueStore).filter_by(key=key).first()

            if record:
                logger.info(f"Successfully retrieved key: {key}")
            else:
                logger.info(f"Key not found: {key}")

            return record
        except Exception as e:
            logger.error(f"Error reading from database: {e}")
            raise
        finally:
            session.close()

    def health_check(self) -> bool:
        """
        Check if database connection is healthy.

        Returns:
            True if database is accessible, False otherwise
        """
        try:
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception as e:
            logger.error(f"Database health check failed: {e}")
            return False
