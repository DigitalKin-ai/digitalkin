"""Python enums mirroring the ``agentic_mesh_protocol.graph.v1`` enums.

Every member carries the proto number as its value, so a conversion is ``Scope(number)`` and ``scope.value``.
``*_UNSPECIFIED`` (0) has no member: an unset proto field is ``None`` in the models.
"""

from enum import IntEnum


class Scope(IntEnum):
    """Kind of context a graph belongs to (``GraphScope``)."""

    SETUP_VERSIONS = 2
    USERS = 3
    ORGANIZATIONS = 4


class Visibility(IntEnum):
    """Who can see a graph (``common.v1.Visibility``)."""

    PUBLIC = 1
    PRIVATE = 2
    INTERNAL = 3


class OrgRole(IntEnum):
    """Organization role of a caller (``common.v1.OrgRole``)."""

    ORG_ADMIN = 1
    ORG_MEMBER = 2


class GraphStatus(IntEnum):
    """Lifecycle state of a graph."""

    PROVISIONING = 1
    ACTIVE = 2
    READ_ONLY = 3
    PURGING = 4
    SUSPECT = 5


class RdfFormat(IntEnum):
    """RDF serialization."""

    TURTLE = 1
    N_TRIPLES = 2
    N_QUADS = 3
    TRIG = 4
    JSON_LD = 5
    RDF_XML = 6


class SchemaMode(IntEnum):
    """``OPEN`` accepts any vocabulary; ``STRICT`` enforces a pinned ontology."""

    STRICT = 1
    OPEN = 2


class QueryForm(IntEnum):
    """Form of a SPARQL query."""

    SELECT = 1
    ASK = 2
    CONSTRUCT = 3
    DESCRIBE = 4


class TruncationReason(IntEnum):
    """Why a query result stopped early."""

    NOT_TRUNCATED = 1
    MAX_ROWS = 2
    MAX_BYTES = 3


class ImportMode(IntEnum):
    """``MERGE`` adds to the graph; ``REPLACE`` swaps its whole content."""

    MERGE = 1
    REPLACE = 2


class GateStage(IntEnum):
    """Moment a gate runs."""

    STAGE_SCHEMA = 1
    STAGE_EDIT = 2
    STAGE_IMPORT = 3
    STAGE_AUDIT = 4


class GatePassRule(IntEnum):
    """What the gate query must return for the gate to pass."""

    EMPTY = 1
    ASK_FALSE = 2
    ASK_TRUE = 3


class GateSeverity(IntEnum):
    """A ``BLOCKING`` failure refuses the write; a ``WARNING`` is reported."""

    BLOCKING = 1
    WARNING = 2


class GateScopeClass(IntEnum):
    """How much of the graph a gate reads."""

    LOCAL = 1
    PATH = 2
    GLOBAL = 3


class GateStatus(IntEnum):
    """Outcome of one gate."""

    PASS = 1
    FAIL = 2
    GATE_ERROR = 3


class ValidationVerdict(IntEnum):
    """Outcome of a dry run or an audit."""

    WOULD_PASS = 1
    WOULD_FAIL = 2
    AUDIT_PASS = 3
    AUDIT_FAIL = 4


class VersionKind(IntEnum):
    """What produced a version."""

    CREATE = 1
    PATCH = 2
    IMPORT_MERGE = 3
    IMPORT_REPLACE = 4
    RESTORE = 5
    DROP = 6
    RULES = 7


class GraphAction(IntEnum):
    """Right a call needs on a graph."""

    VIEW = 1
    EDIT = 3
    SET_CURRENT_VERSION = 4
    ARCHIVE = 5
    GRANT = 6
    SET_RULES = 7
    VIEW_CURRENT = 8


class AclEntryOrigin(IntEnum):
    """How an ACL entry was created."""

    MANUAL = 1
    DEPARTURE_RULE = 2
    DELEGATION = 3


class AclEntryState(IntEnum):
    """Whether an ACL entry is in force."""

    ENTRY_ACTIVE = 1
    ENTRY_REVOKED = 2


class ResponsibleChangeReason(IntEnum):
    """Why the responsible user of a graph changed."""

    REASSIGNED = 1
    ACCOUNT_DELETED = 2
    LEFT_ORGANIZATION = 3


class QueryParameterKind(IntEnum):
    """Kind of term a named-query parameter accepts."""

    PARAMETER_IRI = 1
    PARAMETER_LITERAL = 2
    PARAMETER_TERM = 3


class ChangeKind(IntEnum):
    """Direction of one triple of a version diff (facade-only, not a proto enum)."""

    ADDED = 1
    REMOVED = 2
