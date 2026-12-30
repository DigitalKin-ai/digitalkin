# Function matrix

Generated from `FunctionMatrix.entries()` (`function_matrix.py`); one test per row runs its `ask` on pyoxigraph.

- **pyoxigraph**: the local engine (`DefaultGraph`). **Oxigraph server**: the TS graph service. Only standard SPARQL 1.1
  is allowed on the server column: engine extensions (RDF 1.2 triples, `LANGDIR`, `xsd:date` casts...) are refused
  because the server build is not verified to have them. The server column is declared, not measured.
- A function that is `no` in either column, not reproducible, or unknown is refused at compile / registration with
  `QUERY_FUNCTION_UNSUPPORTED`, so a verdict never depends on the engine.
- Time: `NOW()` is accepted. Before a gate runs the engine replaces every call, at any depth (subqueries and `EXISTS`
  included), by the `xsd:dateTime` literal of `GateReport.evaluated_at`, so a verdict replays identically. A variable
  (`$now`) is not offered: a substituted variable is not seen inside a subquery. A query or a view has no receipt time:
  `NOW()` stays refused there. `RAND`, `UUID`, `STRUUID` and `BNODE`
  stay refused.
- Calling any other IRI as a function, or any unlisted keyword, is refused.

| Name | Kind | pyoxigraph | Oxigraph server | Reproducible |
|---|---|---|---|---|
| `BOUND` | function | yes | yes | yes |
| `IF` | function | yes | yes | yes |
| `COALESCE` | function | yes | yes | yes |
| `SAMETERM` | function | yes | yes | yes |
| `ISIRI` | function | yes | yes | yes |
| `ISURI` | function | yes | yes | yes |
| `ISBLANK` | function | yes | yes | yes |
| `ISLITERAL` | function | yes | yes | yes |
| `ISNUMERIC` | function | yes | yes | yes |
| `STR` | function | yes | yes | yes |
| `LANG` | function | yes | yes | yes |
| `DATATYPE` | function | yes | yes | yes |
| `IRI` | function | yes | yes | yes |
| `URI` | function | yes | yes | yes |
| `BNODE` | function | yes | yes | no |
| `RAND` | function | yes | yes | no |
| `ABS` | function | yes | yes | yes |
| `CEIL` | function | yes | yes | yes |
| `FLOOR` | function | yes | yes | yes |
| `ROUND` | function | yes | yes | yes |
| `CONCAT` | function | yes | yes | yes |
| `STRLEN` | function | yes | yes | yes |
| `UCASE` | function | yes | yes | yes |
| `LCASE` | function | yes | yes | yes |
| `ENCODE_FOR_URI` | function | yes | yes | yes |
| `CONTAINS` | function | yes | yes | yes |
| `STRSTARTS` | function | yes | yes | yes |
| `STRENDS` | function | yes | yes | yes |
| `STRBEFORE` | function | yes | yes | yes |
| `STRAFTER` | function | yes | yes | yes |
| `YEAR` | function | yes | yes | yes |
| `MONTH` | function | yes | yes | yes |
| `DAY` | function | yes | yes | yes |
| `HOURS` | function | yes | yes | yes |
| `MINUTES` | function | yes | yes | yes |
| `SECONDS` | function | yes | yes | yes |
| `TIMEZONE` | function | yes | yes | yes |
| `TZ` | function | yes | yes | yes |
| `NOW` | function | yes | yes | yes |
| `UUID` | function | yes | yes | no |
| `STRUUID` | function | yes | yes | no |
| `MD5` | function | yes | yes | yes |
| `SHA1` | function | yes | yes | yes |
| `SHA256` | function | yes | yes | yes |
| `SHA384` | function | yes | yes | yes |
| `SHA512` | function | yes | yes | yes |
| `STRLANG` | function | yes | yes | yes |
| `STRDT` | function | yes | yes | yes |
| `SUBSTR` | function | yes | yes | yes |
| `REPLACE` | function | yes | yes | yes |
| `REGEX` | function | yes | yes | yes |
| `LANGMATCHES` | function | yes | yes | yes |
| `COUNT` | aggregate | yes | yes | yes |
| `SUM` | aggregate | yes | yes | yes |
| `MIN` | aggregate | yes | yes | yes |
| `MAX` | aggregate | yes | yes | yes |
| `AVG` | aggregate | yes | yes | yes |
| `SAMPLE` | aggregate | yes | yes | yes |
| `GROUP_CONCAT` | aggregate | yes | yes | yes |
| `xsd:integer` | cast | yes | yes | yes |
| `xsd:decimal` | cast | yes | yes | yes |
| `xsd:float` | cast | yes | yes | yes |
| `xsd:double` | cast | yes | yes | yes |
| `xsd:boolean` | cast | yes | yes | yes |
| `xsd:string` | cast | yes | yes | yes |
| `xsd:dateTime` | cast | yes | yes | yes |
| `xsd:date` | extension | yes | no | yes |
| `xsd:time` | extension | yes | no | yes |
| `xsd:duration` | extension | yes | no | yes |
| `xsd:dayTimeDuration` | extension | yes | no | yes |
| `xsd:yearMonthDuration` | extension | yes | no | yes |
| `xsd:long` | extension | no | no | yes |
| `TRIPLE` | extension | yes | no | yes |
| `ISTRIPLE` | extension | yes | no | yes |
| `SUBJECT` | extension | yes | no | yes |
| `PREDICATE` | extension | yes | no | yes |
| `OBJECT` | extension | yes | no | yes |
| `HASLANG` | extension | yes | no | yes |
| `LANGDIR` | extension | yes | no | yes |
| `ADJUST` | extension | yes | no | yes |
| `+` | operator | yes | yes | yes |
| `-` | operator | yes | yes | yes |
| `*` | operator | yes | yes | yes |
| `/` | operator | yes | yes | yes |
| `=` | operator | yes | yes | yes |
| `!=` | operator | yes | yes | yes |
| `<` | operator | yes | yes | yes |
| `>` | operator | yes | yes | yes |
| `<=` | operator | yes | yes | yes |
| `>=` | operator | yes | yes | yes |
| `!` | operator | yes | yes | yes |
| `&&` | operator | yes | yes | yes |
| `||` | operator | yes | yes | yes |
| `PATH /` | construct | yes | yes | yes |
| `PATH |` | construct | yes | yes | yes |
| `PATH ^` | construct | yes | yes | yes |
| `PATH *` | construct | yes | yes | yes |
| `PATH +` | construct | yes | yes | yes |
| `PATH ?` | construct | yes | yes | yes |
| `PATH !` | construct | yes | yes | yes |
| `OPTIONAL` | construct | yes | yes | yes |
| `UNION` | construct | yes | yes | yes |
| `MINUS` | construct | yes | yes | yes |
| `EXISTS` | construct | yes | yes | yes |
| `NOT EXISTS` | construct | yes | yes | yes |
| `VALUES` | construct | yes | yes | yes |
| `BIND` | construct | yes | yes | yes |
| `SUBQUERY` | construct | yes | yes | yes |
| `GROUP BY HAVING` | construct | yes | yes | yes |
| `FILTER` | construct | yes | yes | yes |
| `IN` | construct | yes | yes | yes |
