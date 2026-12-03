<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# REST catalog spec (`open-api/rest-catalog-open-api.yaml`)

From rdblue's 328 comments on the REST spec. Other members who back a rule are named.

## Design
- **One wire behavior, with minimal options.** Remove flags that other fields can derive (for example, send the parent snapshot ID instead of `inclusive-start` or `start-exclusive`). "I'm strongly against adding flags like this when the same incremental query can be accomplished without it."
- **Don't mirror the Java API.** "It looks like this simply copies the Java API. That's not what we want to do when designing a REST endpoint." Don't copy `select` vs `project` and similar.
- **No unnecessary nesting.** Drop wrapper objects such as an extra `Filter` or `scan-context` layer when the payload is required anyway, and hoist fields shared by several contexts into a base schema. Expose only the fields the client needs. Drop `size-bytes`, duplicate `partition`, and a schema or spec sent per task.
- **Top-level request and response bodies are objects, never arrays**, so optional keys can be added later.
- **For discriminated unions, use `oneOf` (not `anyOf`)** and restrict the discriminator with `enum`, following the `BaseUpdate` / `action` pattern. Name a type such as `FunctionArgument` rather than writing an inline `anyOf`.
- **Reuse existing schemas.** Extend `Reference` or `SetExpression` and `$ref` `PrimitiveTypeValue`, `CatalogObjectIdentifier`, or `TermReference`, rather than adding parallel or deprecated copies. Values use the table spec's single-value JSON serialization, not `type: string`.
- **Don't enforce everything structurally.** Skip `additionalProperties: false` and separate ID-only and name-only trees when documentation says enough. "I think it is better to approach this problem by specifying whether a given expression must use only ID or name references in its documentation rather than making this spec quite a bit larger."
- **Don't over-constrain servers.** Leave batch sizes, limits, defaults, persistence, trust, and auth server choice to the implementation. Add no `minimum`/`maximum` or key-format mandates without precedent. The spec has no authorization requirements for informational parameters. *(danielcweeks, amogh-jahagirdar, nastra, singhpk234, sungwy agree)*
- **Compatibility with released clients:** add no new required fields or changed response shapes to v1 endpoints, and use a versioned endpoint for incompatible changes. *(danielcweeks, nastra, singhpk234)*

## Null, absent, defaults
- **Say exactly what absence means, once.** Document the assumed value when `endpoints`, `capabilities`, `residual-filter`, `filter`, `default-catalog`, or `snapshot-id` is missing. For example: "If there is no `capabilities` payload, then it is assumed to be `["tables"]`."
- **Explicit `null` and omission are different.** When the server must send something, require `null`, and reserve omission for "not supported". "Sending `null` and omitting the field are different … for a service what to send must always be clear."
- **Don't write "when this is present".** Describe what the entries mean, and mention absence only to say how it's interpreted. "If this property is absent …" is better than repeating the property name.
- Use `required` lists, not `nullable: true`, and don't use `default:`.

## Naming
- **Enum values and keys use kebab-case** (`credential-vending`, `position-deletes`, `return-null`). "Enums prefer kebab-case to snake_case for consistency throughout."
- **operationIds use the verb `fetch`, not `get`, and aren't capitalized.** Names describe what the thing is: `FetchPlanningResult`, `CancelPlanning`, `incremental-scan`, `QueryEventsRequest`. Header names are clear nouns (`X-Supported-Access-Delegation`). Responses specific to one route get route-specific names. Extensible values are string lists, and capabilities are route groups (a `pagination` capability doesn't make sense).

## Status codes and errors *(rdblue; nastra, RussellSpitzer, singhpk234, danielcweeks agree)*
- **409 means a commit conflict.** The client throws `CommitFailedException` and refreshes. It's also used for already-exists. Don't use it for "retry the same request later" or for in-progress states.
- **404 only when the resource identified by the path is missing**, not a parameter.
- **422 for semantically invalid input**, not 413 (which is about request size). Avoid 400 when a more specific code exists.
- **5xx on commit means the outcome is unknown.** The client must check the state before retrying.
- **No-op or informational requests don't error.** Cancel-plan always succeeds (202 or 204), even for an unknown plan ID, and the metrics endpoint doesn't surface 401 or 403. Responses with no body use 204.
- **Errors use `IcebergErrorResponse` with named `examples`.** Document in the route description what each special code means and what the client should do.

## Descriptions
- **Don't duplicate the response codes in the description**, and don't repeat the summary.
- **Give one example**, without "or" alternatives, using the yaml's example slots. No Unicode that people can't type.
- **Mark optional behavior as optional**, for example "The service may additionally send a Retry-After header".
- **Use lowercase `must` and `should`, and drop `may`.**
- **Don't restate other parts of the spec** in schema descriptions, and don't cite standards that aren't needed (such as NIST for SHA-256). "I don't think we need to restate parts of the spec here. This is about the structure and not about how binding or type alignment occurs."
- **Remote signing:** the client builds the request URL, the server only signs it, and batch results carry an index the client maps back. *(sungwy, danielcweeks)*
- **Security-relevant features fail closed.** A client that doesn't understand a read restriction, signing mode, or auth context refuses rather than ignoring it. *(stevenzwu, singhpk234, danielcweeks, sungwy)*

## Events and auditing
- Event payloads include requirements and updates (needed for auditing). Question any field without a clear purpose, define whether events for child objects are recursive, and make sure the schema leaves room for a future catalog sequence number.

## Process
- **Substantive REST spec changes need a vote.** "All REST spec changes require a vote, unless they are not making substantive changes. You can fix typos or reorder things for readability."
