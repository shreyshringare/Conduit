# Protocol Layer (Maven Scaffolding + Phase C1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Stand up the Maven multi-module skeleton for conduit-platform, then implement Conduit's binary wire protocol layer (Phase C1 from `CLAUDE.build-manual.md`): 8 sealed request record types, 3 response record types, and a frame encoder/decoder that round-trips all of them with byte-exact wire format.

**Architecture:** A 5-module Maven reactor (`conduit-core`, `conduit-client`, `conduit-bench`, `merchantrisk-core`, `merchantrisk-spring`) rooted at a parent POM with a shared `dependencyManagement` block. This plan only populates `conduit-core`'s `dev.conduit.protocol` package — request/response types are immutable Java 21 records with compact-constructor validation, dispatched via exhaustive `sealed` pattern-matching switches (no `instanceof`), and serialized to/from a fixed big-endian binary frame format using `DataInputStream`/`DataOutputStream`.

**Tech Stack:** Java 21 (records, sealed interfaces, pattern matching for switch), Maven, JUnit 5, AssertJ.

---

## File Structure

```
conduit-platform/
├── pom.xml                                          [create] parent reactor POM
├── conduit-core/
│   ├── pom.xml                                       [create]
│   └── src/main/java/dev/conduit/protocol/
│       ├── BrokerMessage.java                         [create] sealed interface, 8 permits
│       ├── BrokerResponse.java                        [create] sealed interface, 3 permits
│       ├── MessageTypes.java                          [create] short constants
│       ├── ProduceRequest.java                        [create] record
│       ├── FetchRequest.java                          [create] record
│       ├── OffsetCommitRequest.java                   [create] record
│       ├── OffsetFetchRequest.java                    [create] record
│       ├── JoinGroupRequest.java                       [create] record
│       ├── HeartbeatRequest.java                       [create] record
│       ├── LeaveGroupRequest.java                      [create] record
│       ├── TopicCreateRequest.java                     [create] record
│       ├── ProduceResponse.java                        [create] record
│       ├── FetchResponse.java                          [create] record (custom equals/hashCode — byte[] field)
│       ├── RateLimitedResponse.java                    [create] record
│       ├── FrameEncoder.java                           [create] BrokerMessage/BrokerResponse -> bytes
│       └── FrameDecoder.java                           [create] bytes -> BrokerMessage/BrokerResponse
│   └── src/test/java/dev/conduit/protocol/
│       ├── ProtocolRequestsTest.java                   [create] compact-constructor validation
│       ├── ResponseTypesTest.java                      [create] compact-constructor validation
│       └── FrameCodecTest.java                         [create] Phase C1 gate — round-trip + corrupt frame
├── conduit-client/pom.xml                             [create]
├── conduit-bench/pom.xml                              [create]
├── merchantrisk-core/pom.xml                          [create]
└── merchantrisk-spring/pom.xml                        [create]
```

One package (`dev.conduit.protocol`), one responsibility per file: each wire type is its own record file, matching `CLAUDE.md`'s per-type file layout and the "no `instanceof`, exhaustive `sealed` switch" constraint (the switches in `FrameEncoder`/`FrameDecoder` are the only place message-type dispatch happens).

---

### Task 1: Maven Multi-Module Scaffolding

**Files:**
- Create: `pom.xml` (repo root)
- Create: `conduit-core/pom.xml`
- Create: `conduit-client/pom.xml`
- Create: `conduit-bench/pom.xml`
- Create: `merchantrisk-core/pom.xml`
- Create: `merchantrisk-spring/pom.xml`

- [ ] **Step 1: Create the parent reactor POM**

`pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>dev.conduit</groupId>
    <artifactId>conduit-platform</artifactId>
    <version>1.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <modules>
        <module>conduit-core</module>
        <module>conduit-client</module>
        <module>conduit-bench</module>
        <module>merchantrisk-core</module>
        <module>merchantrisk-spring</module>
    </modules>

    <properties>
        <maven.compiler.release>21</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <junit.version>5.10.2</junit.version>
        <testcontainers.version>1.19.7</testcontainers.version>
        <jqwik.version>1.8.4</jqwik.version>
        <assertj.version>3.25.3</assertj.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>org.rocksdb</groupId>
                <artifactId>rocksdbjni</artifactId>
                <version>8.3.2</version>
            </dependency>
            <dependency>
                <groupId>io.prometheus</groupId>
                <artifactId>simpleclient</artifactId>
                <version>0.16.0</version>
            </dependency>
            <dependency>
                <groupId>io.prometheus</groupId>
                <artifactId>simpleclient_httpserver</artifactId>
                <version>0.16.0</version>
            </dependency>
            <dependency>
                <groupId>com.fasterxml.jackson.core</groupId>
                <artifactId>jackson-databind</artifactId>
                <version>2.17.0</version>
            </dependency>
            <dependency>
                <groupId>org.yaml</groupId>
                <artifactId>snakeyaml</artifactId>
                <version>2.2</version>
            </dependency>
            <dependency>
                <groupId>org.openjdk.jmh</groupId>
                <artifactId>jmh-core</artifactId>
                <version>1.37</version>
            </dependency>
            <dependency>
                <groupId>org.openjdk.jmh</groupId>
                <artifactId>jmh-generator-annprocess</artifactId>
                <version>1.37</version>
            </dependency>
            <dependency>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-starter-web</artifactId>
                <version>3.2.4</version>
            </dependency>
            <dependency>
                <groupId>org.junit.jupiter</groupId>
                <artifactId>junit-jupiter</artifactId>
                <version>${junit.version}</version>
                <scope>test</scope>
            </dependency>
            <dependency>
                <groupId>org.testcontainers</groupId>
                <artifactId>testcontainers</artifactId>
                <version>${testcontainers.version}</version>
                <scope>test</scope>
            </dependency>
            <dependency>
                <groupId>org.testcontainers</groupId>
                <artifactId>junit-jupiter</artifactId>
                <version>${testcontainers.version}</version>
                <scope>test</scope>
            </dependency>
            <dependency>
                <groupId>net.jqwik</groupId>
                <artifactId>jqwik</artifactId>
                <version>${jqwik.version}</version>
                <scope>test</scope>
            </dependency>
            <dependency>
                <groupId>org.assertj</groupId>
                <artifactId>assertj-core</artifactId>
                <version>${assertj.version}</version>
                <scope>test</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <dependencies>
        <dependency>
            <groupId>org.junit.jupiter</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.assertj</groupId>
            <artifactId>assertj-core</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <pluginManagement>
            <plugins>
                <plugin>
                    <groupId>org.apache.maven.plugins</groupId>
                    <artifactId>maven-compiler-plugin</artifactId>
                    <version>3.13.0</version>
                    <configuration>
                        <release>21</release>
                        <compilerArgs>
                            <arg>--enable-preview</arg>
                        </compilerArgs>
                    </configuration>
                </plugin>
                <plugin>
                    <groupId>org.apache.maven.plugins</groupId>
                    <artifactId>maven-surefire-plugin</artifactId>
                    <version>3.2.5</version>
                    <configuration>
                        <argLine>--enable-preview</argLine>
                    </configuration>
                </plugin>
            </plugins>
        </pluginManagement>
    </build>
</project>
```

- [ ] **Step 2: Create `conduit-core/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>dev.conduit</groupId>
        <artifactId>conduit-platform</artifactId>
        <version>1.0-SNAPSHOT</version>
    </parent>

    <artifactId>conduit-core</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>org.rocksdb</groupId>
            <artifactId>rocksdbjni</artifactId>
        </dependency>
        <dependency>
            <groupId>io.prometheus</groupId>
            <artifactId>simpleclient</artifactId>
        </dependency>
        <dependency>
            <groupId>io.prometheus</groupId>
            <artifactId>simpleclient_httpserver</artifactId>
        </dependency>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers</artifactId>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
        </dependency>
        <dependency>
            <groupId>net.jqwik</groupId>
            <artifactId>jqwik</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 3: Create `conduit-client/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>dev.conduit</groupId>
        <artifactId>conduit-platform</artifactId>
        <version>1.0-SNAPSHOT</version>
    </parent>

    <artifactId>conduit-client</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>dev.conduit</groupId>
            <artifactId>conduit-core</artifactId>
            <version>${project.version}</version>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 4: Create `conduit-bench/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>dev.conduit</groupId>
        <artifactId>conduit-platform</artifactId>
        <version>1.0-SNAPSHOT</version>
    </parent>

    <artifactId>conduit-bench</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>dev.conduit</groupId>
            <artifactId>conduit-core</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>dev.conduit</groupId>
            <artifactId>conduit-client</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.openjdk.jmh</groupId>
            <artifactId>jmh-core</artifactId>
        </dependency>
        <dependency>
            <groupId>org.openjdk.jmh</groupId>
            <artifactId>jmh-generator-annprocess</artifactId>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-shade-plugin</artifactId>
                <version>3.5.2</version>
                <executions>
                    <execution>
                        <phase>package</phase>
                        <goals>
                            <goal>shade</goal>
                        </goals>
                        <configuration>
                            <finalName>benchmarks</finalName>
                            <transformers>
                                <transformer implementation="org.apache.maven.plugins.shade.resource.ManifestResourceTransformer">
                                    <mainClass>org.openjdk.jmh.Main</mainClass>
                                </transformer>
                            </transformers>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 5: Create `merchantrisk-core/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>dev.conduit</groupId>
        <artifactId>conduit-platform</artifactId>
        <version>1.0-SNAPSHOT</version>
    </parent>

    <artifactId>merchantrisk-core</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>dev.conduit</groupId>
            <artifactId>conduit-client</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.yaml</groupId>
            <artifactId>snakeyaml</artifactId>
        </dependency>
        <dependency>
            <groupId>net.jqwik</groupId>
            <artifactId>jqwik</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 6: Create `merchantrisk-spring/pom.xml`**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>dev.conduit</groupId>
        <artifactId>conduit-platform</artifactId>
        <version>1.0-SNAPSHOT</version>
    </parent>

    <artifactId>merchantrisk-spring</artifactId>
    <packaging>jar</packaging>

    <dependencies>
        <dependency>
            <groupId>dev.conduit</groupId>
            <artifactId>merchantrisk-core</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 7: Verify the reactor resolves**

Run: `mvn -q validate`
Expected: no output, exit code 0 (all 6 POMs parse, module graph resolves, no dependency errors)

- [ ] **Step 8: Commit**

```bash
git add pom.xml conduit-core/pom.xml conduit-client/pom.xml conduit-bench/pom.xml merchantrisk-core/pom.xml merchantrisk-spring/pom.xml
git commit -m "chore: scaffold Maven multi-module reactor"
```

---

### Task 2: Protocol Request Types

**Files:**
- Create: `conduit-core/src/main/java/dev/conduit/protocol/BrokerMessage.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/ProduceRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/FetchRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/OffsetCommitRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/OffsetFetchRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/JoinGroupRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/HeartbeatRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/LeaveGroupRequest.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/TopicCreateRequest.java`
- Test: `conduit-core/src/test/java/dev/conduit/protocol/ProtocolRequestsTest.java`

- [ ] **Step 1: Write the failing test**

`conduit-core/src/test/java/dev/conduit/protocol/ProtocolRequestsTest.java`:

```java
package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProtocolRequestsTest {

    @Test
    void produceRequestRejectsBlankTopic() {
        assertThatThrownBy(() -> new ProduceRequest("", 0, true, new byte[]{1}))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestRejectsNegativePartition() {
        assertThatThrownBy(() -> new ProduceRequest("t", -1, true, new byte[]{1}))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestRejectsEmptyPayload() {
        assertThatThrownBy(() -> new ProduceRequest("t", 0, true, new byte[0]))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceRequestAcceptsValidInput() {
        ProduceRequest req = new ProduceRequest("t", 0, true, new byte[]{1, 2});
        assertThat(req.topic()).isEqualTo("t");
        assertThat(req.partition()).isEqualTo(0);
        assertThat(req.requiresAck()).isTrue();
        assertThat(req.payload()).containsExactly((byte) 1, (byte) 2);
    }

    @Test
    void fetchRequestRejectsNegativeOffset() {
        assertThatThrownBy(() -> new FetchRequest("t", 0, -1, 100))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void fetchRequestRejectsZeroMaxBytes() {
        assertThatThrownBy(() -> new FetchRequest("t", 0, 0, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void offsetCommitRequestRejectsBlankGroupId() {
        assertThatThrownBy(() -> new OffsetCommitRequest("", "t", 0, 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void offsetFetchRequestRejectsBlankTopic() {
        assertThatThrownBy(() -> new OffsetFetchRequest("g", "", 0))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void joinGroupRequestRejectsBlankMemberId() {
        assertThatThrownBy(() -> new JoinGroupRequest("g", "", "t"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void heartbeatRequestRejectsBlankGroupId() {
        assertThatThrownBy(() -> new HeartbeatRequest("", "m"))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void leaveGroupRequestRejectsBlankMemberId() {
        assertThatThrownBy(() -> new LeaveGroupRequest("g", ""))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void topicCreateRequestRejectsZeroPartitions() {
        assertThatThrownBy(() -> new TopicCreateRequest("t", 0))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -pl conduit-core -Dtest=ProtocolRequestsTest`
Expected: COMPILATION FAILURE — `BrokerMessage`, `ProduceRequest`, `FetchRequest`, etc. do not exist yet

- [ ] **Step 3: Write `BrokerMessage.java`**

```java
package dev.conduit.protocol;

/**
 * WHY SEALED INTERFACE:
 * Closes the set of request types the broker can ever receive. Any dispatch
 * switch on BrokerMessage is compiler-checked for exhaustiveness — adding a
 * 9th request type without updating every dispatcher is a compile error,
 * not a runtime bug discovered in production.
 *
 * WHY NOT AN ABSTRACT CLASS:
 * Records can't extend a class, and these types are pure immutable data —
 * a sealed interface + records gives exhaustive dispatch without giving up
 * record semantics (compact constructors, generated equals/hashCode).
 */
public sealed interface BrokerMessage
    permits ProduceRequest, FetchRequest, OffsetCommitRequest, OffsetFetchRequest,
            JoinGroupRequest, HeartbeatRequest, LeaveGroupRequest, TopicCreateRequest {
}
```

- [ ] **Step 4: Write `ProduceRequest.java`**

```java
package dev.conduit.protocol;

import java.util.Arrays;
import java.util.Objects;

public record ProduceRequest(String topic, int partition, boolean requiresAck, byte[] payload)
    implements BrokerMessage {

    public ProduceRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (payload == null || payload.length == 0) {
            throw new IllegalArgumentException("payload must not be empty");
        }
    }

    /*
     * WHY CUSTOM equals/hashCode:
     * The generated record equals() compares byte[] payload by reference,
     * not by content — two frames decoded from identical bytes would never
     * be equal. Arrays.equals/Arrays.hashCode give the value semantics the
     * round-trip codec test (and any future caller) actually needs.
     */
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof ProduceRequest other)) return false;
        return partition == other.partition
            && requiresAck == other.requiresAck
            && topic.equals(other.topic)
            && Arrays.equals(payload, other.payload);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, partition, requiresAck, Arrays.hashCode(payload));
    }
}
```

- [ ] **Step 5: Write `FetchRequest.java`**

```java
package dev.conduit.protocol;

public record FetchRequest(String topic, int partition, long offset, int maxBytes)
    implements BrokerMessage {

    public FetchRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
        if (maxBytes <= 0) {
            throw new IllegalArgumentException("maxBytes must be > 0");
        }
    }
}
```

- [ ] **Step 6: Write `OffsetCommitRequest.java`**

```java
package dev.conduit.protocol;

public record OffsetCommitRequest(String groupId, String topic, int partition, long offset)
    implements BrokerMessage {

    public OffsetCommitRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
        if (offset < 0) {
            throw new IllegalArgumentException("offset must be >= 0");
        }
    }
}
```

- [ ] **Step 7: Write `OffsetFetchRequest.java`**

```java
package dev.conduit.protocol;

public record OffsetFetchRequest(String groupId, String topic, int partition)
    implements BrokerMessage {

    public OffsetFetchRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partition < 0) {
            throw new IllegalArgumentException("partition must be >= 0");
        }
    }
}
```

- [ ] **Step 8: Write `JoinGroupRequest.java`**

```java
package dev.conduit.protocol;

public record JoinGroupRequest(String groupId, String memberId, String topic)
    implements BrokerMessage {

    public JoinGroupRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
    }
}
```

- [ ] **Step 9: Write `HeartbeatRequest.java`**

```java
package dev.conduit.protocol;

public record HeartbeatRequest(String groupId, String memberId) implements BrokerMessage {

    public HeartbeatRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
    }
}
```

- [ ] **Step 10: Write `LeaveGroupRequest.java`**

```java
package dev.conduit.protocol;

public record LeaveGroupRequest(String groupId, String memberId) implements BrokerMessage {

    public LeaveGroupRequest {
        if (groupId == null || groupId.isBlank()) {
            throw new IllegalArgumentException("groupId must not be blank");
        }
        if (memberId == null || memberId.isBlank()) {
            throw new IllegalArgumentException("memberId must not be blank");
        }
    }
}
```

- [ ] **Step 11: Write `TopicCreateRequest.java`**

```java
package dev.conduit.protocol;

public record TopicCreateRequest(String topic, int partitions) implements BrokerMessage {

    public TopicCreateRequest {
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("topic must not be blank");
        }
        if (partitions <= 0) {
            throw new IllegalArgumentException("partitions must be > 0");
        }
    }
}
```

- [ ] **Step 12: Run test to verify it passes**

Run: `mvn test -pl conduit-core -Dtest=ProtocolRequestsTest`
Expected: `Tests run: 12, Failures: 0, Errors: 0`

- [ ] **Step 13: Commit**

```bash
git add conduit-core/src/main/java/dev/conduit/protocol/BrokerMessage.java \
        conduit-core/src/main/java/dev/conduit/protocol/ProduceRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/FetchRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/OffsetCommitRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/OffsetFetchRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/JoinGroupRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/HeartbeatRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/LeaveGroupRequest.java \
        conduit-core/src/main/java/dev/conduit/protocol/TopicCreateRequest.java \
        conduit-core/src/test/java/dev/conduit/protocol/ProtocolRequestsTest.java
git commit -m "feat(protocol): add sealed BrokerMessage interface with 8 permitted record types"
```

---

### Task 3: Protocol Response Types

**Files:**
- Create: `conduit-core/src/main/java/dev/conduit/protocol/BrokerResponse.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/ProduceResponse.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/FetchResponse.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/RateLimitedResponse.java`
- Test: `conduit-core/src/test/java/dev/conduit/protocol/ResponseTypesTest.java`

- [ ] **Step 1: Write the failing test**

`conduit-core/src/test/java/dev/conduit/protocol/ResponseTypesTest.java`:

```java
package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResponseTypesTest {

    @Test
    void produceResponseRejectsOffsetBelowNegativeOne() {
        assertThatThrownBy(() -> new ProduceResponse(-2, null))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void produceResponseHasErrorReflectsErrorMessage() {
        assertThat(new ProduceResponse(5, null).hasError()).isFalse();
        assertThat(new ProduceResponse(-1, "boom").hasError()).isTrue();
    }

    @Test
    void fetchResponseEqualsComparesPayloadByValue() {
        FetchResponse a = new FetchResponse(0, new byte[]{1, 2, 3}, null);
        FetchResponse b = new FetchResponse(0, new byte[]{1, 2, 3}, null);
        assertThat(a).isEqualTo(b);
        assertThat(a.hashCode()).isEqualTo(b.hashCode());
    }

    @Test
    void rateLimitedResponseRejectsNonPositiveRetry() {
        assertThatThrownBy(() -> new RateLimitedResponse(0))
            .isInstanceOf(IllegalArgumentException.class);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -pl conduit-core -Dtest=ResponseTypesTest`
Expected: COMPILATION FAILURE — `BrokerResponse`, `ProduceResponse`, `FetchResponse`, `RateLimitedResponse` do not exist yet

- [ ] **Step 3: Write `BrokerResponse.java`**

```java
package dev.conduit.protocol;

/**
 * WHY SEALED INTERFACE:
 * Mirrors BrokerMessage's closed-set design on the response side — any
 * exhaustive switch over BrokerResponse (FrameEncoder, and later
 * ConduitProducer/ConduitConsumer on the client) is compiler-checked.
 *
 * WHY NOT A SINGLE RESPONSE TYPE WITH AN ERROR FLAG:
 * A single generic "Response" record with nullable fields for every
 * possible response shape would let a decoder produce a ProduceResponse
 * with a populated payload field that means nothing. Three distinct
 * record shapes make the impossible states unrepresentable.
 */
public sealed interface BrokerResponse
    permits ProduceResponse, FetchResponse, RateLimitedResponse {
}
```

- [ ] **Step 4: Write `ProduceResponse.java`**

```java
package dev.conduit.protocol;

/**
 * WHY offset >= -1 (NOT >= 0):
 * -1 is the reserved sentinel for "produce failed" — errorMessage will be
 * non-null whenever offset is -1. Rejecting anything below -1 in the
 * compact constructor still fails fast on genuinely impossible values
 * (a corrupt decode, a caller passing a bogus negative offset) while
 * leaving the one meaningful sentinel value constructible.
 *
 * WHY NOT A SEPARATE ProduceError TYPE:
 * Splitting into ProduceResponse/ProduceError would mean FrameEncoder and
 * every consumer would need to handle two response shapes for one
 * request type. A nullable errorMessage field keeps "success" and
 * "failure" as one type with a boolean-ish discriminant (hasError()).
 */
public record ProduceResponse(long offset, String errorMessage) implements BrokerResponse {

    public ProduceResponse {
        if (offset < -1) {
            throw new IllegalArgumentException("offset must be >= -1");
        }
    }

    public boolean hasError() {
        return errorMessage != null;
    }
}
```

- [ ] **Step 5: Write `FetchResponse.java`**

```java
package dev.conduit.protocol;

import java.util.Arrays;
import java.util.Objects;

/**
 * WHY DEFENSIVE COPY ON payload:
 * Task 2's review caught the same shape of bug on ProduceRequest.payload —
 * a byte[] record field is mutable through both the constructor argument
 * and the generated accessor unless explicitly cloned on both sides.
 * Cloning on write and on read here closes that hole before it ships,
 * rather than after a reviewer finds it a second time.
 *
 * WHY CUSTOM equals/hashCode:
 * Same reason as ProduceRequest — the record-generated equals() would
 * compare payload by reference, breaking the round-trip codec test's
 * equality assertion on decoded vs. original responses.
 */
public record FetchResponse(long offset, byte[] payload, String errorMessage)
    implements BrokerResponse {

    public FetchResponse {
        if (offset < -1) {
            throw new IllegalArgumentException("offset must be >= -1");
        }
        payload = payload.clone();
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }

    public boolean hasError() {
        return errorMessage != null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof FetchResponse other)) return false;
        return offset == other.offset
            && Arrays.equals(payload, other.payload)
            && Objects.equals(errorMessage, other.errorMessage);
    }

    @Override
    public int hashCode() {
        return Objects.hash(offset, Arrays.hashCode(payload), errorMessage);
    }
}
```

- [ ] **Step 6: Write `RateLimitedResponse.java`**

```java
package dev.conduit.protocol;

/**
 * WHY retryAfterMs > 0 (STRICTLY POSITIVE):
 * A RateLimitedResponse only ever exists to tell a client how long to
 * back off. A zero or negative backoff is meaningless — the caller
 * would busy-loop retrying immediately, defeating the rate limiter's
 * entire purpose.
 *
 * WHY NOT REUSE ProduceResponse's errorMessage FIELD FOR THIS:
 * Rate limiting isn't an error condition on the request itself — the
 * request was well-formed and would have succeeded. A distinct response
 * type keeps "retry me later" and "this request failed" as different,
 * non-conflatable signals for the client SDK's retry policy to branch on.
 */
public record RateLimitedResponse(long retryAfterMs) implements BrokerResponse {

    public RateLimitedResponse {
        if (retryAfterMs <= 0) {
            throw new IllegalArgumentException("retryAfterMs must be > 0");
        }
    }
}
```

- [ ] **Step 7: Run test to verify it passes**

Run: `mvn test -pl conduit-core -Dtest=ResponseTypesTest`
Expected: `Tests run: 4, Failures: 0, Errors: 0`

- [ ] **Step 8: Commit**

```bash
git add conduit-core/src/main/java/dev/conduit/protocol/BrokerResponse.java \
        conduit-core/src/main/java/dev/conduit/protocol/ProduceResponse.java \
        conduit-core/src/main/java/dev/conduit/protocol/FetchResponse.java \
        conduit-core/src/main/java/dev/conduit/protocol/RateLimitedResponse.java \
        conduit-core/src/test/java/dev/conduit/protocol/ResponseTypesTest.java
git commit -m "feat(protocol): add sealed BrokerResponse interface with 3 permitted record types"
```

---

### Task 4: Frame Codec (the Phase C1 gate)

**Files:**
- Create: `conduit-core/src/main/java/dev/conduit/protocol/MessageTypes.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/FrameEncoder.java`
- Create: `conduit-core/src/main/java/dev/conduit/protocol/FrameDecoder.java`
- Test: `conduit-core/src/test/java/dev/conduit/protocol/FrameCodecTest.java`

This is the gate for Phase C1 per `CLAUDE.build-manual.md`: all 8 request types must round-trip byte-for-byte, and a corrupt frame must raise `IOException`.

- [ ] **Step 1: Write the failing test**

`conduit-core/src/test/java/dev/conduit/protocol/FrameCodecTest.java`:

```java
package dev.conduit.protocol;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FrameCodecTest {

    private final FrameEncoder encoder = new FrameEncoder();
    private final FrameDecoder decoder = new FrameDecoder();

    @Test
    void roundTripsProduceRequest() throws IOException {
        assertRoundTrip(new ProduceRequest("orders", 2, true, new byte[]{1, 2, 3}));
    }

    @Test
    void roundTripsFetchRequest() throws IOException {
        assertRoundTrip(new FetchRequest("orders", 2, 100L, 4096));
    }

    @Test
    void roundTripsOffsetCommitRequest() throws IOException {
        assertRoundTrip(new OffsetCommitRequest("group-1", "orders", 2, 100L));
    }

    @Test
    void roundTripsOffsetFetchRequest() throws IOException {
        assertRoundTrip(new OffsetFetchRequest("group-1", "orders", 2));
    }

    @Test
    void roundTripsJoinGroupRequest() throws IOException {
        assertRoundTrip(new JoinGroupRequest("group-1", "member-1", "orders"));
    }

    @Test
    void roundTripsHeartbeatRequest() throws IOException {
        assertRoundTrip(new HeartbeatRequest("group-1", "member-1"));
    }

    @Test
    void roundTripsLeaveGroupRequest() throws IOException {
        assertRoundTrip(new LeaveGroupRequest("group-1", "member-1"));
    }

    @Test
    void roundTripsTopicCreateRequest() throws IOException {
        assertRoundTrip(new TopicCreateRequest("orders", 4));
    }

    @Test
    void roundTripsProduceResponse() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        ProduceResponse original = new ProduceResponse(42, null);
        encoder.encodeResponse(7, original, out);

        FrameDecoder.DecodedResponse decoded =
            decoder.decodeResponse(new ByteArrayInputStream(out.toByteArray()));

        assertThat(decoded.correlationId()).isEqualTo(7);
        assertThat(decoded.response()).isEqualTo(original);
    }

    @Test
    void corruptFrameWithTruncatedPayloadThrowsIOException() throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(1000); // claims a 1000-byte payload
        dos.writeShort(MessageTypes.PRODUCE_REQUEST);
        dos.writeInt(1);
        dos.write(new byte[]{1, 2, 3}); // but only 3 bytes actually follow
        dos.flush();

        ByteArrayInputStream in = new ByteArrayInputStream(out.toByteArray());

        assertThatThrownBy(() -> decoder.decodeRequest(in))
            .isInstanceOf(IOException.class);
    }

    private void assertRoundTrip(BrokerMessage original) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        encoder.encodeRequest(11, original, out);

        FrameDecoder.DecodedRequest decoded =
            decoder.decodeRequest(new ByteArrayInputStream(out.toByteArray()));

        assertThat(decoded.correlationId()).isEqualTo(11);
        assertThat(decoded.message()).isEqualTo(original);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn test -pl conduit-core -Dtest=FrameCodecTest`
Expected: COMPILATION FAILURE — `MessageTypes`, `FrameEncoder`, `FrameDecoder` do not exist yet

- [ ] **Step 3: Write `MessageTypes.java`**

```java
package dev.conduit.protocol;

public final class MessageTypes {

    private MessageTypes() {
    }

    public static final short PRODUCE_REQUEST = 1;
    public static final short FETCH_REQUEST = 2;
    public static final short OFFSET_COMMIT_REQUEST = 3;
    public static final short OFFSET_FETCH_REQUEST = 4;
    public static final short JOIN_GROUP_REQUEST = 5;
    public static final short HEARTBEAT_REQUEST = 6;
    public static final short LEAVE_GROUP_REQUEST = 7;
    public static final short TOPIC_CREATE_REQUEST = 8;
    public static final short PRODUCE_RESPONSE = 9;
    public static final short FETCH_RESPONSE = 10;
    public static final short RATE_LIMITED_RESPONSE = 11;
}
```

- [ ] **Step 4: Write `FrameEncoder.java`**

```java
package dev.conduit.protocol;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;

/**
 * WHY LOOPED FileChannel.write() PATTERN APPLIES ELSEWHERE, NOT HERE:
 * This class writes to an in-memory ByteArrayOutputStream buffer and then
 * a DataOutputStream wrapping the real OutputStream — DataOutputStream's
 * write(byte[]) already loops internally via the underlying stream's
 * write(byte[], int, int) contract, so no extra drain loop is needed at
 * this layer. The channel-level drain-loop constraint from CLAUDE.md
 * applies to SegmentFile's raw FileChannel writes (Phase C2), not here.
 */
public final class FrameEncoder {

    public void encodeRequest(int correlationId, BrokerMessage message, OutputStream out) throws IOException {
        byte[] payload = encodeRequestPayload(message);
        short messageType = requestMessageType(message);
        writeFrame(messageType, correlationId, payload, out);
    }

    public void encodeResponse(int correlationId, BrokerResponse response, OutputStream out) throws IOException {
        byte[] payload = encodeResponsePayload(response);
        short messageType = responseMessageType(response);
        writeFrame(messageType, correlationId, payload, out);
    }

    private void writeFrame(short messageType, int correlationId, byte[] payload, OutputStream out) throws IOException {
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeInt(payload.length);
        dos.writeShort(messageType);
        dos.writeInt(correlationId);
        dos.write(payload);
        dos.flush();
    }

    private short requestMessageType(BrokerMessage message) {
        return switch (message) {
            case ProduceRequest r -> MessageTypes.PRODUCE_REQUEST;
            case FetchRequest r -> MessageTypes.FETCH_REQUEST;
            case OffsetCommitRequest r -> MessageTypes.OFFSET_COMMIT_REQUEST;
            case OffsetFetchRequest r -> MessageTypes.OFFSET_FETCH_REQUEST;
            case JoinGroupRequest r -> MessageTypes.JOIN_GROUP_REQUEST;
            case HeartbeatRequest r -> MessageTypes.HEARTBEAT_REQUEST;
            case LeaveGroupRequest r -> MessageTypes.LEAVE_GROUP_REQUEST;
            case TopicCreateRequest r -> MessageTypes.TOPIC_CREATE_REQUEST;
        };
    }

    private short responseMessageType(BrokerResponse response) {
        return switch (response) {
            case ProduceResponse r -> MessageTypes.PRODUCE_RESPONSE;
            case FetchResponse r -> MessageTypes.FETCH_RESPONSE;
            case RateLimitedResponse r -> MessageTypes.RATE_LIMITED_RESPONSE;
        };
    }

    private byte[] encodeRequestPayload(BrokerMessage message) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(buf);
        switch (message) {
            case ProduceRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeByte(r.requiresAck() ? 0x01 : 0x00);
                dos.writeInt(r.payload().length);
                dos.write(r.payload());
            }
            case FetchRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeLong(r.offset());
                dos.writeInt(r.maxBytes());
            }
            case OffsetCommitRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
                dos.writeLong(r.offset());
            }
            case OffsetFetchRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.topic());
                dos.writeInt(r.partition());
            }
            case JoinGroupRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
                writeString(dos, r.topic());
            }
            case HeartbeatRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
            }
            case LeaveGroupRequest r -> {
                writeString(dos, r.groupId());
                writeString(dos, r.memberId());
            }
            case TopicCreateRequest r -> {
                writeString(dos, r.topic());
                dos.writeInt(r.partitions());
            }
        }
        dos.flush();
        return buf.toByteArray();
    }

    private byte[] encodeResponsePayload(BrokerResponse response) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        DataOutputStream dos = new DataOutputStream(buf);
        switch (response) {
            case ProduceResponse r -> {
                dos.writeLong(r.offset());
                writeNullableString(dos, r.errorMessage());
            }
            case FetchResponse r -> {
                dos.writeLong(r.offset());
                writeNullableString(dos, r.errorMessage());
                if (r.errorMessage() == null) {
                    dos.writeInt(r.payload().length);
                    dos.write(r.payload());
                }
            }
            case RateLimitedResponse r -> dos.writeLong(r.retryAfterMs());
        }
        dos.flush();
        return buf.toByteArray();
    }

    private void writeString(DataOutputStream dos, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        dos.writeShort(bytes.length);
        dos.write(bytes);
    }

    private void writeNullableString(DataOutputStream dos, String value) throws IOException {
        dos.writeByte(value == null ? 0x00 : 0x01);
        if (value != null) {
            writeString(dos, value);
        }
    }
}
```

- [ ] **Step 5: Write `FrameDecoder.java`**

```java
package dev.conduit.protocol;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

public final class FrameDecoder {

    public record DecodedRequest(int correlationId, BrokerMessage message) {
    }

    public record DecodedResponse(int correlationId, BrokerResponse response) {
    }

    public DecodedRequest decodeRequest(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        int payloadLength = dis.readInt();
        short messageType = dis.readShort();
        int correlationId = dis.readInt();
        byte[] payload = new byte[payloadLength];
        dis.readFully(payload);

        DataInputStream payloadIn = new DataInputStream(new ByteArrayInputStream(payload));
        BrokerMessage message = switch (messageType) {
            case MessageTypes.PRODUCE_REQUEST -> {
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                boolean requiresAck = payloadIn.readByte() == 0x01;
                int messageLen = payloadIn.readInt();
                byte[] messageBytes = new byte[messageLen];
                payloadIn.readFully(messageBytes);
                yield new ProduceRequest(topic, partition, requiresAck, messageBytes);
            }
            case MessageTypes.FETCH_REQUEST -> {
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                long offset = payloadIn.readLong();
                int maxBytes = payloadIn.readInt();
                yield new FetchRequest(topic, partition, offset, maxBytes);
            }
            case MessageTypes.OFFSET_COMMIT_REQUEST -> {
                String groupId = readString(payloadIn);
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                long offset = payloadIn.readLong();
                yield new OffsetCommitRequest(groupId, topic, partition, offset);
            }
            case MessageTypes.OFFSET_FETCH_REQUEST -> {
                String groupId = readString(payloadIn);
                String topic = readString(payloadIn);
                int partition = payloadIn.readInt();
                yield new OffsetFetchRequest(groupId, topic, partition);
            }
            case MessageTypes.JOIN_GROUP_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                String topic = readString(payloadIn);
                yield new JoinGroupRequest(groupId, memberId, topic);
            }
            case MessageTypes.HEARTBEAT_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                yield new HeartbeatRequest(groupId, memberId);
            }
            case MessageTypes.LEAVE_GROUP_REQUEST -> {
                String groupId = readString(payloadIn);
                String memberId = readString(payloadIn);
                yield new LeaveGroupRequest(groupId, memberId);
            }
            case MessageTypes.TOPIC_CREATE_REQUEST -> {
                String topic = readString(payloadIn);
                int partitions = payloadIn.readInt();
                yield new TopicCreateRequest(topic, partitions);
            }
            default -> throw new IOException("Unknown request message type: " + messageType);
        };
        return new DecodedRequest(correlationId, message);
    }

    public DecodedResponse decodeResponse(InputStream in) throws IOException {
        DataInputStream dis = new DataInputStream(in);
        int payloadLength = dis.readInt();
        short messageType = dis.readShort();
        int correlationId = dis.readInt();
        byte[] payload = new byte[payloadLength];
        dis.readFully(payload);

        DataInputStream payloadIn = new DataInputStream(new ByteArrayInputStream(payload));
        BrokerResponse response = switch (messageType) {
            case MessageTypes.PRODUCE_RESPONSE -> {
                long offset = payloadIn.readLong();
                String errorMessage = readNullableString(payloadIn);
                yield new ProduceResponse(offset, errorMessage);
            }
            case MessageTypes.FETCH_RESPONSE -> {
                long offset = payloadIn.readLong();
                String errorMessage = readNullableString(payloadIn);
                byte[] fetchPayload;
                if (errorMessage == null) {
                    int len = payloadIn.readInt();
                    fetchPayload = new byte[len];
                    payloadIn.readFully(fetchPayload);
                } else {
                    fetchPayload = new byte[0];
                }
                yield new FetchResponse(offset, fetchPayload, errorMessage);
            }
            case MessageTypes.RATE_LIMITED_RESPONSE -> {
                long retryAfterMs = payloadIn.readLong();
                yield new RateLimitedResponse(retryAfterMs);
            }
            default -> throw new IOException("Unknown response message type: " + messageType);
        };
        return new DecodedResponse(correlationId, response);
    }

    private String readString(DataInputStream in) throws IOException {
        short length = in.readShort();
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private String readNullableString(DataInputStream in) throws IOException {
        byte present = in.readByte();
        if (present == 0x00) {
            return null;
        }
        return readString(in);
    }
}
```

- [ ] **Step 6: Run test to verify it passes**

Run: `mvn test -pl conduit-core -Dtest=FrameCodecTest`
Expected: `Tests run: 10, Failures: 0, Errors: 0`

- [ ] **Step 7: Commit**

```bash
git add conduit-core/src/main/java/dev/conduit/protocol/MessageTypes.java \
        conduit-core/src/main/java/dev/conduit/protocol/FrameEncoder.java \
        conduit-core/src/main/java/dev/conduit/protocol/FrameDecoder.java \
        conduit-core/src/test/java/dev/conduit/protocol/FrameCodecTest.java
git commit -m "feat(protocol): add FrameEncoder/FrameDecoder with round-trip codec for all 8 message types"
```

---

### Task 5: Phase C1 Gate Verification

**Files:** none (verification only)

- [ ] **Step 1: Run the full conduit-core test suite**

Run: `mvn test -pl conduit-core`
Expected: `BUILD SUCCESS`, all of `ProtocolRequestsTest`, `ResponseTypesTest`, `FrameCodecTest` pass (26 tests total, 0 failures, 0 errors)

- [ ] **Step 2: Run `mvn clean compile` at the reactor root to confirm nothing else is broken**

Run: `mvn clean compile`
Expected: `BUILD SUCCESS` across all 5 modules

- [ ] **Step 3: Update `.planning/STATE.md` and `.planning/ROADMAP.md` phase status**

Mark Phase 1 (Protocol Layer) as `Executed` in `.planning/STATE.md` per the GSD roadmap created for this project (`.planning/ROADMAP.md`), so `/gsd:plan-phase 2` and future GSD commands see accurate state. Follow the existing STATE.md format already in the file — append/update the phase status entry, don't restructure the document.

- [ ] **Step 4: Commit**

```bash
git add .planning/STATE.md
git commit -m "docs: mark Phase 1 (Protocol Layer) executed — FrameCodecTest gate passing"
```

**Phase C1 gate passed.** Next: Phase C2 — `SegmentFile` (`conduit-core/src/main/java/dev/conduit/log/SegmentFile.java`), per `CLAUDE.build-manual.md`.
