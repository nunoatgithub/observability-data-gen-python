import logging
from datetime import datetime
from typing import Optional, Dict, Any

from elasticsearch import Elasticsearch

logger = logging.getLogger(__name__)


class ElasticsearchManager:
    """
    Manages Elasticsearch connections and operations.
    Automatically instrumented by OpenTelemetry for Elasticsearch tracing.
    """

    INDEX_NAME = "observability-test"

    def __init__(self, elasticsearch_url: str):
        """
        Initialize Elasticsearch connection and create index.

        Args:
            elasticsearch_url: Elasticsearch connection URL
        """
        self.client = Elasticsearch(
            [elasticsearch_url],
            request_timeout=30,
            max_retries=3,
            retry_on_timeout=True
        )
        self._init_index()
        logger.info("Elasticsearch manager initialized successfully")

    def _init_index(self):
        """
        Create Elasticsearch index if it doesn't exist.
        """
        try:
            if not self.client.indices.exists(index=self.INDEX_NAME):
                # Create index with mapping similar to Java implementation
                mapping = {
                    "mappings": {
                        "properties": {
                            "content": {"type": "text"},
                            "timestamp": {
                                "type": "date",
                                "format": "strict_date_optional_time||epoch_millis"
                            }
                        }
                    }
                }
                self.client.indices.create(index=self.INDEX_NAME, body=mapping)
                logger.info(f"Created Elasticsearch index: {self.INDEX_NAME}")
            else:
                logger.info(f"Elasticsearch index already exists: {self.INDEX_NAME}")
        except Exception as e:
            logger.error(f"Error initializing Elasticsearch index: {e}")
            raise

    def index_document(self, doc_id: str, content: str, timestamp: datetime) -> Dict[str, Any]:
        """
        Index a document in Elasticsearch.

        Args:
            doc_id: The document ID
            content: The content to index
            timestamp: The timestamp of the document

        Returns:
            The indexing response
        """
        try:
            logger.info(f"Indexing document in Elasticsearch: id={doc_id}")

            document = {
                "content": content,
                "timestamp": timestamp.isoformat()
            }

            response = self.client.index(
                index=self.INDEX_NAME,
                id=doc_id,
                document=document,
                refresh=True  # Make document immediately available for search
            )

            logger.info(f"Successfully indexed document: id={doc_id}, result={response['result']}")
            return response
        except Exception as e:
            logger.error(f"Error indexing document: {e}")
            raise

    def get_document(self, doc_id: str) -> Optional[Dict[str, Any]]:
        """
        Retrieve a document from Elasticsearch.

        Args:
            doc_id: The document ID to retrieve

        Returns:
            The document source or None if not found
        """
        try:
            logger.info(f"Retrieving document from Elasticsearch: id={doc_id}")

            response = self.client.get(index=self.INDEX_NAME, id=doc_id)

            if response['found']:
                logger.info(f"Successfully retrieved document: id={doc_id}")
                return response['_source']
            else:
                logger.info(f"Document not found: id={doc_id}")
                return None
        except Exception as e:
            if hasattr(e, 'status_code') and e.status_code == 404:
                logger.info(f"Document not found: id={doc_id}")
                return None
            logger.error(f"Error retrieving document: {e}")
            raise

    def health_check(self) -> bool:
        """
        Check if Elasticsearch connection is healthy.

        Returns:
            True if Elasticsearch is accessible, False otherwise
        """
        try:
            health = self.client.cluster.health()
            return health['status'] in ['green', 'yellow']
        except Exception as e:
            logger.error(f"Elasticsearch health check failed: {e}")
            return False

