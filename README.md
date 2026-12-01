# xaplus-engine

A Java transaction processing engine for the [XA](https://pubs.opengroup.org/onlinepubs/009680699/toc.pdf) and
[XA+](https://pubs.opengroup.org/onlinepubs/008057699/toc.pdf) protocols.

The engine is a library that you embed in an application. It runs two-phase commit (2PC) across JDBC and JMS
resources. With XA+, it extends one transaction across several applications: one application is the superior, and the
other applications are subordinates. A transaction log and a recovery process complete in-doubt transactions after a
failure.

## Features

- **Local** transactions on one resource manager, **distributed** transactions on two or more resource managers, and
  **global** transactions across application programs.
- Plain Java API: build the engine with `new XAPlus(...).construct()`, call `setTLogDataSource()` and `register()`
  each XA data source, JMS connection factory or XA+ factory. Then `begin()` or `join(xid)`, `enlistJdbc()`,
  `enlistJms()`, `enlistXAPlus()`, and `commit()` or `rollback()`. The result comes back as a future.
- Transaction log in a PostgreSQL table (`src/main/resources/tlog.sql`). The superior writes the commit or rollback
  decision before phase two.
- Recovery on a timer or on request: the engine reads in-doubt branches with `XAResource.recover()`, finds the
  decision in the log, and commits or rolls back each branch. It forgets branches with heuristic outcomes.
- Transaction timeouts: the engine stops a transaction that does not complete in time and returns a timeout error.

## How it works

```
 Application A (superior)                      Application B (subordinate)
 XAPlusEngine --XA--> PostgreSQL #1            XAPlusEngine --XA--> PostgreSQL #2
      |   |                                         ^
      |   +---------- XA+ (XAPlusResource) ---------+   ready/failed, commit/rollback, retry
      +--> tlog (commit/rollback decisions)
```

- The superior starts the transaction and enlists the subordinate with `enlistXAPlus(serverId)`. The subordinate
  calls `join(xid)`, prepares its own XA branches and reports `ready` or `failed` to the superior.
- The superior commits only when all local branches are prepared and all subordinates are ready.
- After a failure, a subordinate asks the superior for the decision with `retry(xid)`.
- The transport between applications is yours: implement `XAPlusResource` and `XAPlusFactory`.
- Inside, 12 services are event-driven workers (the `com.crionuke.bolts` library) on a fixed thread pool. Each worker
  has a bounded input queue. The services do not call each other: they exchange 58 typed events through one dispatcher.

## Stack

Java 8 (source and target level; the build needs JDK 9 or later for javadoc), Maven, JTA (`javax.transaction`),
JDBC and JMS 2.0 XA APIs, SLF4J.
Tests: JUnit 4, Mockito, Logback, PostgreSQL 13 in Docker with `max_prepared_transactions` enabled.

## Build and test

```bash
mvn package                       # runs the unit tests, builds the jar, the sources jar and the javadoc jar
(cd src/test/env && ./up.sh)      # starts 3 PostgreSQL containers: tlog, pg1, pg2 (uses docker-compose)
mvn test -Pdb-tests               # runs the unit, integration and scenario tests (needs the containers)
(cd src/test/env && ./down.sh)    # stops and removes the containers
```

The tests are in three folders: `src/test/unit-test` (54 tests, no database), `src/test/integration-test` (8 tests
on the tlog, recovery and branch operations) and `src/test/scenario-test` (11 tests: local, distributed and global
commit, rollback and failure cases). `mvn test` runs the unit tests. The `db-tests` profile adds the other two
folders.

## License

[MIT](LICENSE), except the third-party code below.

`XAPlusXid`, `XAPlusUid` and `XAPlusConstantsDecoder` are derived from [Bitronix Transaction
Manager](https://github.com/bitronix/btm) (Copyright (C) 2006-2013 Bitronix Software) and stay under the [Apache
License 2.0](licenses/LICENSE-bitronix-btm.txt). The two recovery error handling blocks in `XAPlusService` are based on BTM
`RecoveryHelper`, stay under the same license and are marked in the code. The main and sources jars carry both
licenses in `META-INF`.
