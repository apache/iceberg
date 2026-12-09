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

# test-review rules

Each rule lists the PMC members who raise it. Precedence when they disagree: (1) AGENTS.md and checkstyle, (2) the majority of members who expressed a view, (3) otherwise "Don't flag".

Enforced by checkstyleTest; don't comment on these: `assertThatThrownBy` without a `hasMessage*` call, JUnit 4 or JUnit 5 `Assert`/`Assume` imports, Hamcrest, `@Test(expected=)`, `System.out`, trailing whitespace, double blank lines, test classes not named `Test*`, unrelocated Guava.

## 1. The test must prove the change

[TST-1.1] Assert the exact end state: `containsExactly`, full-object or full-JSON equality, exact counts. Never `> 0`, bare `isEmpty()`, or `isNotNull()` as the only check. No `if` deciding which assertion runs. (members: nastra, rdblue, amogh-jahagirdar, pvary, aokolnychyi, szehon-ho, stevenzwu, singhpk234, RussellSpitzer, danielcweeks) "isEmpty() also passes if discovery breaks." — pvary

[TST-1.2] A bug-fix or new-branch test must fail without the fix. Revert the production change locally, run the single test, restore. Write the most direct reproduction and name the untested branch. (members: nastra, rdblue, amogh-jahagirdar, pvary, RussellSpitzer, szehon-ho, stevenzwu, singhpk234) "this passes for me even without the fix" — nastra

[TST-1.3] Spy and `verify` the call that carries the fix (`verify(builder).credential(...)`), rather than fully mocking the code under test or asserting only `assertThatNoException()`. (members: RussellSpitzer, nastra, pvary, danielcweeks, rdblue) "We are testing our internal workings, not that the change actually solves the original problem" — pvary

[TST-1.4] Assert each precondition with `.as(...)` before the behavior (for example "multiple splits", "4 files before compaction"). (members: pvary, stevenzwu) "Assert the precondition (multiple splits) with a message." — pvary

[TST-1.5] Every matcher must terminate. `assertThat(a.equals(b))`, `assertThat(x.sameSchema(y))`, and `assumeThat(cond)` with no matcher are no-ops. (members: nastra)

## 2. Exceptions

[TST-2.1] Every `assertThatThrownBy` has `.isInstanceOf(...)` and a message check, preferably `.hasMessage("...", args)`. Use `hasMessageContaining`/`hasMessageStartingWith` only for parts that vary per run. (members: nastra, rdblue, stevenzwu, pvary, amogh-jahagirdar, RussellSpitzer) "We should never allow ANY exception to be valid." — rdblue

[TST-2.2] No `@Test(expected=)`, JUnit 4 `Assert`/`Assume`, or try-plus-`fail()`. (members: nastra, pvary, RussellSpitzer, rdblue)

[TST-2.3] After an expected exception, assert the state is unchanged (table not created, snapshot count and refs unchanged). (members: rdblue, stevenzwu)

[TST-2.4] The lambda holds only the throwing call, e.g. `builder::append`. (members: nastra)

## 3. AssertJ usage

[TST-3.1] AssertJ only: no JUnit `Assert*`/`Assumptions`, no `AssertHelpers`, no `AssertionsForClassTypes`, no Java `assert`. (members: nastra, pvary, RussellSpitzer)

[TST-3.2] Compare whole objects with `assertThat(actual).usingRecursiveComparison()` or `.usingComparator(Comparators.forType(t))`, not field by field or `equals`. (members: rdblue, RussellSpitzer, nastra)

[TST-3.3] `containsExactly` when order matters, `containsExactlyInAnyOrder` when it does not. `hasSameElementsAs` ignores order and duplicates, so use it deliberately. (members: nastra, amogh-jahagirdar) "`assertThat(deletedFiles).containsExactly(firstSnapshot.manifestListLocation());`" — amogh-jahagirdar

[TST-3.4] Static-import `assertThat`, `assertThatThrownBy`, `assumeThat` from AssertJ. (members: nastra, pvary; see Decided conflicts)

[TST-3.5] Actual goes in `assertThat(...)`, expected goes in the matcher. (members: nastra) "the advantage is that this will show the content of actual/expected if the assertion ever fails" — nastra

Before/after patterns (members: nastra, amogh-jahagirdar, RussellSpitzer):

| Instead of | Use |
|---|---|
| `assertThat(list.size()).isEqualTo(n)` | `assertThat(list).hasSize(n)` |
| `assertThat(list).hasSize(expected.size())` | `assertThat(list).hasSameSizeAs(expected)` |
| `assertThat(list.isEmpty()).isTrue()` | `assertThat(list).isEmpty()` |
| `assertThat(map.get(k)).isEqualTo(v)` | `assertThat(map).containsEntry(k, v)` |
| `assertThat(x instanceof Foo).isTrue()` | `assertThat(x).isInstanceOf(Foo.class)` |
| `assertThat(it.hasNext()).isFalse()` | `assertThat(it).isExhausted()` |
| `assertThat(file.exists()).isTrue()` | `assertThat(file).exists()` |
| `assertThat(x.equals(y)).isTrue()` | `assertThat(x).isEqualTo(y)` |
| `assertThat(deletedFiles.size()).isGreaterThan(0)` | `assertThat(deletedFiles).containsExactly(f1)` |
| `assertThrows(E.class, () -> call())` or `@Test(expected=E.class)` | `assertThatThrownBy(() -> call()).isInstanceOf(E.class).hasMessage("...")` |
| `assertThatNoException().isThrownBy(...)` as the only check | assert the returned state or `verify(...)` |

[TST-3.6] Compare structs with `asStruct()` or whole objects, never `toString()`. (members: rdblue) "Anything asserted here is over-matching the existing implementation and limits our ability to make changes later." — rdblue

## 4. Descriptions

[TST-4.1] Put `.as("%s ...", arg)` before the terminal matcher (it is ignored after) where AssertJ's output lacks context: boolean assertions, precondition checks, `assumeThat` skips. Skip it on `hasSize`, `isEqualTo`, `isEmpty`, where the output already shows the values. (members: rdblue, amogh-jahagirdar, danielcweeks, stevenzwu, nastra, szehon-ho) "Wont the assert message in the end already have the expected value from hasSize()?" — szehon-ho

[TST-4.2] Use `.as(...)`, not `withFailMessage(...)` or `describedAs(...)`, because `withFailMessage` hides actual and expected. (members: nastra)

## 5. Parameterization and format versions

[TST-5.1] Use JUnit 5 `@ParameterizedTest` with `@ValueSource`, `@EnumSource`, `@MethodSource`, `@FieldSource`, or `@CsvSource`. The JUnit 4 bridge `ParameterizedTestExtension` was removed (#19238); don't reintroduce it. (members: nastra, rdblue, amogh-jahagirdar, singhpk234, RussellSpitzer) "It is an adapter to make existing JUnit4 tests run." — rdblue

[TST-5.2] Keep matrices small: parameterize only the dimension the behavior depends on. Don't multiply file format or parallelism into committer or distribution-logic tests. (members: stevenzwu, pvary, amogh-jahagirdar, nastra) "we need to be careful with the combination explosion of those parameterized tests, which leads to longer run time." — stevenzwu

[TST-5.3] Skip irrelevant combinations with `assumeThat(cond).as("reason")` at the top of the test. Not for preconditions (RussellSpitzer), and never to hide a failure (9.3). (members: nastra, pvary, RussellSpitzer, szehon-ho) "Do not run irrelevant parameter combinations." — pvary

[TST-5.4] For version-dependent behavior, cover the versions with `TestHelpers.ALL_VERSIONS`, `TestHelpers.V2_AND_ABOVE`, or `MAX_FORMAT_VERSION`, e.g. `@FieldSource("org.apache.iceberg.TestHelpers#ALL_VERSIONS")`. No "V2"/"V3" in test names. (members: RussellSpitzer, nastra)

[TST-5.5] Never loop over variants inside a test body. Parameterize, or split into methods. (members: nastra) "If something fails, it won't be clear with which parameter it failed." — nastra

## 6. Placement and ownership

[TST-6.1] Test behavior in the suite of the class that owns it. Integration suites (Spark, Flink, Kafka Connect) check plumbing and configuration, not core features such as `DeleteFilter`. (members: nastra, rdblue, pvary, RussellSpitzer, amogh-jahagirdar, stevenzwu) "Why is this test in Spark? The test is testing a Parquet writer feature." — pvary

[TST-6.2] Add a small test to the existing class that owns the behavior (for example `ViewCatalogTests`, `TestMetadataTables`) rather than a new class. A new test class is package-private. (members: nastra, pvary, singhpk234, stevenzwu, RussellSpitzer) "do we need a dedicated class for this test ? why not add this test with other test ?" — singhpk234

[TST-6.3] Catalog-generic behavior goes in `CatalogTests` or `ViewCatalogTests`, guarded by `assumeThat` on the capability, not repeated in `TestRESTCatalog` or `TestJdbcCatalog`. In `CatalogTests`, assert supplied properties are a subset (`containsAllEntriesOf`), not equal. (members: rdblue, nastra, amogh-jahagirdar, pvary) "Catalogs are free to add default properties and still pass these tests." — rdblue

[TST-6.4] Add no test-only production surface: no public constructor, no `@VisibleForTesting`, no widened visibility for a test. (members: nastra, rdblue, RussellSpitzer, danielcweeks) "it's easier to open up in the future... but it's hard to close this door." — danielcweeks

[TST-6.5] Don't extend a base class when the test exercises one class; test `SchemaUpdate` or the spec builder directly. (members: rdblue, nastra)

## 7. Edge cases

[TST-7.1] For each positive assertion, add its sibling: `isNull` beside `isNotNull`, `in` beside `notIn`; all-null and some-null columns; NaN at start, middle, and end; empty collections and namespaces; a bad value between good ones; negative config. (members: rdblue, nastra, stevenzwu, szehon-ho, pvary, amogh-jahagirdar, RussellSpitzer, singhpk234) "all of the tests only verify the happy path" — nastra

[TST-7.2] Name the untested branch and add a test for it: precondition throws, fallback path, legacy files, already-committed, missing table or namespace, unknown type. (members: stevenzwu, singhpk234, nastra, RussellSpitzer, pvary) "Can we have a test for 'already committed'? Also replace partition?" — pvary

[TST-7.3] Use boundaries that expose off-by-one bugs: block size plus or minus one byte, page sizes that don't divide the total evenly, a count of 1001 to trigger pagination. (members: nastra, RussellSpitzer, danielcweeks) "one byte larger... one byte smaller" — RussellSpitzer

[TST-7.4] Parser tests cover null JSON, `{}`, JSON missing only one required field (rejected), unknown fields (ignored), an omitted optional field (accepted), and a full round trip. (members: nastra, rdblue) "We don't want to fail a request because the client was configured to omit empty fields." — rdblue

## 8. One behavior per test; don't modify existing tests

[TST-8.1] One behavior per test method. Split v1 vs v2, view vs table, branch vs tag, create-existing vs remove-missing, binpack vs sort vs zorder. (members: rdblue, nastra, amogh-jahagirdar, pvary, RussellSpitzer, szehon-ho, stevenzwu, aokolnychyi) "A single long method hides problems because it can only fail once." — rdblue

[TST-8.2] Remove tests that duplicate coverage elsewhere, check trivia (an unmodifiable collection), or assert another component's behavior. (members: rdblue, amogh-jahagirdar, stevenzwu, singhpk234, pvary) "I don't see the utility of this test." — rdblue

[TST-8.3] Put new behavior in a new test. Don't add cases or change assertions in an existing test; existing tests guard backward compatibility. (members: rdblue, nastra, amogh-jahagirdar, szehon-ho) "It's a red flag when existing test cases are changed to add new functionality." — rdblue

## 9. Determinism, flakiness, resources

[TST-9.1] No `Thread.sleep` to synchronize. Wait on the real condition with `await().atMost(<short>).untilAsserted(...)`, or `TestHelpers.waitUntilAfter(snapshot.timestampMillis())`. (members: nastra, rdblue, danielcweeks, aokolnychyi, pvary, szehon-ho, singhpk234, amogh-jahagirdar) "We should never guess how long a test will take. That makes it flaky." — rdblue

[TST-9.2] Close every `AutoCloseable` (FileIO, `CloseableIterable`, catalogs, writers) with try-with-resources, or in `finally` or `@AfterEach`, so cleanup runs when the test fails. Null-guard teardown. (members: nastra, rdblue, aokolnychyi, singhpk234) "can we wrap with try-with resource , so the testIO is closed ?" — singhpk234

[TST-9.3] Don't disable or skip a failing test: no `Assumptions` that hide a failure; `@Disabled` only with an issue URL in its reason. (members: rdblue, stevenzwu, nastra) "I don't think it's a good idea to set a precedent that we will disable tests that aren't passing." — rdblue

[TST-9.4] Use deterministic inputs: fixed seeds, fixed timestamps, no `System.currentTimeMillis()`, no time-zone arithmetic. (members: rdblue, nastra, singhpk234) "can we give this a timestamp in future by 5000 ms to avoid flakyness" — singhpk234

[TST-9.5] Unique table and file names (random component), no fixed ports (use `new Server(0)`), no hardcoded `/tmp` (use `@TempDir`). (members: nastra, singhpk234)

[TST-9.6] Concurrency: simulate conflicts with two instances and explicit call ordering, not thread pools. Give concurrency tests `@Timeout`, and make sure the test fails if the `synchronized` it covers is removed. (members: rdblue, szehon-ho) "this test could pass even after removing `synchronized`." — szehon-ho

[TST-9.7] Don't fix flakiness by raising timeouts; lower retry or wait constants (`COMMIT_MIN/MAX_RETRY_WAIT_MS`, `LOCK_ACQUIRE_INTERVAL_MS`). Use `GcFinalization.awaitFullGc()`, not `System.gc()` loops. (members: nastra)

## 10. Fixtures and expected values

[TST-10.1] Expected values come from outside the code under test: no production formulas, no copies of the implementation. Assert concrete values. Helpers must not loosen expected values. (members: rdblue, pvary, RussellSpitzer, stevenzwu) "Assert concrete values, not output of the code under test." — stevenzwu

[TST-10.2] Round-trip tests (Java serialization and Kryo via `TestHelpers.KryoHelpers.roundTripSerialize`) assert every field, including optional ones, so a dropped field fails. (members: rdblue, aokolnychyi, singhpk234, nastra) "This would still pass if the underlying `Configuration` were just set to null and not serialized at all." — rdblue

[TST-10.3] Don't hardcode file sizes, record counts, or orderings. Read them from the snapshot summary or the written file. (members: RussellSpitzer, szehon-ho, nastra) "This will be *very* brittle" — RussellSpitzer

[TST-10.4] Fixtures must be producible by a real writer: valid spec and schema, unique field IDs, non-zero record counts, the real `formatVersion`, no impossible state (an `EXISTING` entry carrying the current commit's snapshot id). (members: rdblue, stevenzwu) "we want test data that looks as close to real data as possible." — rdblue

[TST-10.5] Expected values use the object model the reader returns (`LocalDate`, `byte[]` for fixed). JSON keys follow the spec: kebab-case, `metadata-location`, `+00:00` not `Z`. (members: rdblue)

[TST-10.6] Test data uses distinct values so replaced and unchanged rows differ, includes a multi-byte character (U+2603) for string handling, and tests filter logic against a counterexample. (members: rdblue) "this should include a test for a multi-byte character. I typically use U+2603." — rdblue

## 11. Setup minimalism and existing infrastructure

[TST-11.1] Use existing helpers and constants instead of literals or copies: `TestHelpers.ALL_VERSIONS`/`V2_AND_ABOVE`/`waitUntilAfter`, `TestHelpers.KryoHelpers`, `TableProperties.*`, `InMemoryOutputFile`, `CatalogTests`, `FileGenerationUtil.generateDataFile`, `Comparators.forType`. (members: nastra, rdblue, RussellSpitzer, pvary, aokolnychyi, amogh-jahagirdar, szehon-ho) "Otherwise a rename breaks the test for no reason." — nastra

[TST-11.2] Keep the distinguishing input inline at the call site: named constants, not `dummy*()`, `newEntry()`, or `createX()` helpers whose defaults the reader must hunt for. A helper takes the checked value as an argument. (members: rdblue, nastra, RussellSpitzer, szehon-ho) "I would rather see slightly longer tests that can be read and understood in one place." — rdblue

[TST-11.3] Configure only what the scenario needs: drop irrelevant properties, options, mocks, and flags. Use `PartitionSpec.unpartitioned()` and minimal `new Schema(required(...))`. (members: nastra, rdblue, szehon-ho) "Readers wonder whether that flag is important." — nastra

[TST-11.4] Use `withSQLConf(...)` (Spark test base) or `spark.newSession()`. Don't mutate a shared session's conf or unset it in `@AfterEach`. (members: aokolnychyi, singhpk234, RussellSpitzer) "Instead of unsetting values in `after`, we normally use `withSQLConf()` method in tests." — aokolnychyi

[TST-11.5] Prefer JUnit 5 extensions (`@RegisterExtension private static final ...`, `RESTServerExtension`) over setup utility classes. (members: nastra, danielcweeks)

[TST-11.6] Import relocated Guava (`org.apache.iceberg.relocated.com.google.common...`) only. (members: nastra)

[TST-11.7] Keep engine suites cheap: one catalog and one file format unless the test is about them, shared setup in `@BeforeEach`, and reusable helpers in utility classes. (members: rdblue)

## 12. Diff hygiene in tests

[TST-12.1] Style: blank line after control-flow blocks, no `final` locals, `this.` only on assignment, `./gradlew spotlessApply`. (members: rdblue, nastra, pvary, amogh-jahagirdar, stevenzwu, aokolnychyi, szehon-ho, RussellSpitzer) "We usually add a new line after the blocks (the most annoying review comment which I also get all the time)" — pvary

[TST-12.2] Revert unrelated test edits: renames, reorders, reformatting, offset shifts, `isEqualTo(1)` to `isOne()`, dropped `Mockito.` prefixes, loosened timeouts, fixture version bumps. Test only the new code. (members: nastra, rdblue, amogh-jahagirdar, pvary, stevenzwu, RussellSpitzer, aokolnychyi, szehon-ho) "reviewers end up having to analyze these lines to make sure things are still OK" — amogh-jahagirdar

[TST-12.3] Put JUnit 5 migrations, flakiness fixes, and backports in separate PRs. For Spark and Flink, change the latest version first and backport separately. (members: pvary, nastra, stevenzwu, RussellSpitzer, szehon-ho) "we typically don't want to introduce code churning without materialized benefits." — stevenzwu

[TST-12.3a] JUnit 4 to 5 migrations go per package, and a base class is never converted before all of its subclasses. (members: pvary, nastra) "this class can only be switched to JUnit5 once all of its subclasses are on JUnit5" — nastra

[TST-12.4] Don't change an existing test's semantics without saying why in the PR. Removing a test raises "are we losing test coverage?" (members: nastra)

## 13. Naming and structure

[TST-13.1] New test classes and methods are package-private. New methods drop the `test` prefix (AGENTS.md). An existing class keeps its own pattern. (members: nastra, amogh-jahagirdar, danielcweeks, pvary, RussellSpitzer, szehon-ho, singhpk234, stevenzwu) "nit: Keep the test naming pattern per file pls." — pvary

[TST-13.2] Delete comments that restate the test name or code, narrate the PR or history, use "we" or "I", or read as AI-generated. Keep a one-line scenario comment only for multi-step race timelines. (members: nastra, rdblue, amogh-jahagirdar, szehon-ho, pvary, danielcweeks, stevenzwu) "AI generated comments are a bit confusing IMO, so let's omit this one here as well" — nastra

[TST-13.3] Name methods for the behavior (`dropAfterRenameDoesntCorruptTable`), not the code path, `testX`, or `name1`. Keep acronyms (`DV`, not `Dv`). Don't call a non-serialization test "RoundTrip". (members: nastra, rdblue, szehon-ho, amogh-jahagirdar, danielcweeks, RussellSpitzer) "'Round trip' usually refers to serialization." — rdblue

[TST-13.4] No TODO in test code: file an issue and reference it. Delete commented-out code and debug prints. (members: danielcweeks, RussellSpitzer, singhpk234, nastra, rdblue) "Strong preference to not in include `TODO`s in the codebase." — danielcweeks

[TST-13.5] Use a named variable instead of an end-of-line argument comment (`null, // sort order id`). (members: nastra, amogh-jahagirdar) "rename a variable instead of an inline comment" — amogh-jahagirdar

[TST-13.6] ASCII only; no arrow characters in test names or comments. (members: RussellSpitzer, rdblue) "Let's remove arrow characters. They're hard to read, at least in github." — rdblue

## Don't flag (contested among these members)

- Deduplicating near-duplicate tests into a helper or parameterization (pvary, singhpk234, RussellSpitzer, stevenzwu) vs inline duplication until 3+ uses (nastra, rdblue, szehon-ho). Rule 11.2 applies to both.
- Format-version breadth: every version (nastra, RussellSpitzer) vs shrinking matrices (pvary, stevenzwu, amogh-jahagirdar). Rules 5.2 and 5.4 apply to their own scopes.
- Temp dirs: `@TempDir` (nastra, RussellSpitzer) vs `InMemoryOutputFile`/`InMemoryCatalog` where no file is needed (rdblue).
- Parser expected output: full JSON string literal (nastra) vs reusing `TableMetadataParser` instead of hard-coded JSON (danielcweeks).
- Skipping version or feature combinations with `assumeThat` (nastra, pvary, szehon-ho) vs scoping the test explicitly, e.g. v3-only (amogh-jahagirdar).
- Scenario descriptions in method Javadoc before annotations (pvary) vs deleting comments that restate the test name (amogh-jahagirdar, nastra).

## Decided conflicts

- AssertJ static import: rdblue rejects static imports; nastra and pvary use them. Decided by checkstyle `AvoidStaticImport`, which excludes `Assertions.*` and `Assumptions.*` (step 1).
- `assertThrows`: rdblue accepts it; nastra bans it. Decided by checkstyle `BanJUnit5Assertions` (step 1).
- `test` prefix: a PR 15854 note asks for it; seven members drop it. Decided by AGENTS.md (step 1).
- Expected values: rdblue hard-codes spec-derived bytes; nastra says "Compute expected values, don't hardcode." Decided by AGENTS.md (step 1); rdblue's point survives in 10.1.
- TODO vs issue: pvary would leave a TODO for deferred behavior; danielcweeks, RussellSpitzer, singhpk234, nastra, rdblue want an issue. Decided by majority, 5 to 1 (step 2). Rule 13.4.
- Labeled null arguments: rdblue wants `null, // sort order id`; nastra and amogh-jahagirdar want named variables. Decided by majority, 2 to 1 (step 2). Rule 13.5.
- `.as(...)` on assertions: rdblue, amogh-jahagirdar, danielcweeks, stevenzwu add it; nastra and szehon-ho drop redundant ones. Decided by majority: all six agree on adding it only where AssertJ output lacks context (step 2). Rule 4.1.
- Exact vs containing messages: nastra, rdblue, stevenzwu, amogh-jahagirdar prefer exact `hasMessage`; RussellSpitzer uses `hasMessageContaining`. Decided by majority, 4 to 1 (step 2), with containing allowed for varying parts (nastra). Rule 2.1.
- Test-only production hooks: pvary proposes a package-private hook overridden in tests; nastra, rdblue, RussellSpitzer, danielcweeks avoid test-only surface. Decided by majority, 4 to 1 (step 2). Rule 6.4.
- JUnit 4 bridge `ParameterizedTestExtension`: nastra uses it; rdblue says new suites must not. Neither step 1 nor step 2 settles it. The class was removed from the repo in #19238, so rule 5.1 follows the repo.
