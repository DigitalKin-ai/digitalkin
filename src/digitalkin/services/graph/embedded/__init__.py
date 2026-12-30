"""Local (in-process) engine of the graph service, split by responsibility.

``strategy.DefaultGraph`` assembles the mixins: ``base`` (identity, limits, worker thread), ``idempotency``, ``acl``
(access, graph map, ACL), ``journal`` (versions, diff), ``bindings`` (ontologies, gates, query sets), ``writes``
(patch, batch, validate, restore, rules), ``query``, ``transfer`` (import, export). ``db`` holds the shared state.
"""
