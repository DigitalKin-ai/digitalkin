"""This module is responsible for handling the knowledge service."""

from digitalkin.models.services.knowledge import (
    Citation,
    ConnectionErrorCode,
    ConnectionTool,
    ConnectionToolOutput,
    ConnectionToolset,
    Modality,
)
from digitalkin.services.knowledge.default_knowledge import DefaultKnowledge
from digitalkin.services.knowledge.exceptions import ConnectionToolError, KnowledgeServiceError
from digitalkin.services.knowledge.grpc_knowledge import GrpcKnowledge
from digitalkin.services.knowledge.knowledge_strategy import KnowledgeStrategy

__all__ = [
    "Citation",
    "ConnectionErrorCode",
    "ConnectionTool",
    "ConnectionToolError",
    "ConnectionToolOutput",
    "ConnectionToolset",
    "DefaultKnowledge",
    "GrpcKnowledge",
    "KnowledgeServiceError",
    "KnowledgeStrategy",
    "Modality",
]
