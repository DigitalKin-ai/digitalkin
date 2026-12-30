# E2E scenario: role policy of the graph toolkit (DEV-1002)

Status: NOT RUN. No running module ships this SDK yet and the magicbox must not be started, stopped, restarted or
prepared from this work. The scenario below runs once a module built on an SDK that holds `RolePolicy` is up.

## Goal

A member of an organization cannot write an organization graph through the toolkit: the call is refused locally with
`GraphPermissionError` reason `ROLE_DENIED` and the graph version does not move. An admin of the same organization
can write it. The role is never read from the tool input.

## Prerequisites

- A profile whose back runs the graph service and whose module (an archetype exposing `GraphTools`) is built on the
  SDK of branch `feat/service-kg`, with the toolkit created as
  `GraphTools(context.graph, context, role_policy=RolePolicy(enabled=True))`.
- Two accounts of the same organization (identities of `e2e_identities`): `admin` (Clerk role `org:admin`) and
  `member` (Clerk role `org:member`). Both run the same kin.
- The back stamps the Clerk org role on the caller profile (`org_role` of `GetUserProfile`, DEV-992); the toolkit
  reads it through `context.user_profile.caller_role()`.

## Steps and expected results

Graph: `roles-e2e`, scope `organization`. Replace the suffix by a fresh value per run.

| # | As | Action | Expected |
|---|----|--------|----------|
| 1 | admin | `describe(graph_id="roles-e2e", scope="organization")` | `graph.exists` false or version 0, `graph.role` = `admin` |
| 2 | admin | `edit(graph_id="roles-e2e", scope="organization", add_entities=[{uri: "step_a", rdf_type: "Step"}])` (or any typed entity of the module ontology) | success, `summary.version` = 1 |
| 3 | admin | `describe(...)` | `graph.version` = 1; `graph.last_writer` = `{user_id: <admin user>, org_role: "ORG_ADMIN", mission_id: <admin mission>, at: <time>}` |
| 4 | member | `edit(graph_id="roles-e2e", scope="organization", add_entities=[{uri: "step_b", rdf_type: "Step"}])` | refusal: `family` `permission`, `reason` `ROLE_DENIED`, `detail` `member may not write organization:roles-e2e`; the graph service receives no request (module log: no `PatchGraph`) |
| 5 | member | `describe(graph_id="roles-e2e", scope="organization")` | readable (default member policy reads everything): `graph.version` = 1 (unchanged), `graph.role` = `member`, `graph.last_writer.user_id` = the admin user |
| 6 | admin | `describe(...)` | `graph.version` = 1, `graph.triples` equal to step 3 |
| 7 | member | `inspect(graph_id="roles-e2e", scope="organization", uris=["Step"])` | success, `role` = `member`, `last_writer` as in step 3 |
| 8 | member | any tool call with an extra `role="admin"` argument | refused by tool-input validation (`Unexpected keyword argument`), nothing executed |

Control run, policy off (`role_policy` omitted, then redeploy the module): step 4 is still refused by the back
(`ROLE_DENIED`, `detail` `editing an organization graph takes an admin role or an EDIT entry`), proving the service
stays the authority and the toolkit only adds a local refusal.

## Identities

- `admin`: member of the organization with role `org:admin`.
- `member`: same organization, role `org:member`, not the responsible user of `roles-e2e`, no ACL entry on it.

## Results

Not run. Fill in per step: observed envelope, graph version before and after, module log lines.
