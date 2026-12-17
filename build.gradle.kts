import org.springframework.boot.gradle.plugin.SpringBootPlugin
import org.springframework.boot.gradle.tasks.bundling.BootJar

plugins {
    java
    checkstyle
    id("org.springframework.boot") version "4.0.11" apply false
    id("io.spring.dependency-management") version "1.1.7"
    id("com.diffplug.spotless") version "8.8.0"
}

group = "cloud.ggang"
version = "0.0.1-SNAPSHOT"

java {
    toolchain {
        languageVersion = JavaLanguageVersion.of(21)
    }
}

repositories {
    mavenCentral()
}

// Boot 4 패키징은 Gradle 8.14 이상에서 지원한다. 기존 Jenkins의 Gradle 8.12
// 유닛 테스트도 같은 BOM, Java 매개변수 이름과 전체 테스트 소스를 사용한다.
if (GradleVersion.current() >= GradleVersion.version("8.14")) {
    apply(plugin = "org.springframework.boot")
} else {
    dependencyManagement {
        imports { mavenBom(SpringBootPlugin.BOM_COORDINATES) }
    }
    tasks.withType<JavaCompile>().configureEach {
        options.compilerArgs.add("-parameters")
    }
}

extra["jackson-bom.version"] = "3.1.10"
val shedlockVersion = "7.12.0"

dependencies {
    constraints {
        implementation("org.bouncycastle:bcprov-lts8on:2.73.14")
    }
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-actuator")
    implementation("org.springframework.boot:spring-boot-starter-batch-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-data-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-data-redis")
    implementation("io.nats:jnats:2.26.0")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.flywaydb:flyway-mysql")
    implementation("net.javacrumbs.shedlock:shedlock-spring:$shedlockVersion")
    implementation("net.javacrumbs.shedlock:shedlock-provider-redis-spring:$shedlockVersion")
    runtimeOnly("com.mysql:mysql-connector-j")
    runtimeOnly("io.micrometer:micrometer-registry-prometheus")
    implementation("io.opentelemetry:opentelemetry-api")
    implementation("io.opentelemetry:opentelemetry-sdk")
    implementation("io.opentelemetry:opentelemetry-exporter-otlp")

    testImplementation("org.springframework.boot:spring-boot-starter-webmvc-test")
    testImplementation("org.springframework.boot:spring-boot-starter-batch-test")
    testImplementation("org.testcontainers:testcontainers-junit-jupiter")
    testImplementation("org.testcontainers:testcontainers")
    testImplementation("org.testcontainers:testcontainers-mysql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

checkstyle {
    toolVersion = "10.26.1"
    isIgnoreFailures = true
}

spotless {
    java {
        target("src/**/*.java")
        removeUnusedImports()
        trimTrailingWhitespace()
        endWithNewline()
    }
    kotlinGradle {
        target("*.gradle.kts")
        trimTrailingWhitespace()
        endWithNewline()
    }
}

// 결정적 jar 이름: build/libs/svc-batch.jar (Dockerfile 이 이 경로를 집는다)
tasks.withType<BootJar>().configureEach {
    archiveFileName = "svc-batch.jar"
}

// Dockerfile이 받는 실행 JAR만 생성한다.
tasks.jar {
    enabled = false
}

// 유닛 게이트(Jenkins, Docker 없음) — testcontainers 통합 클래스(@Tag("integration"))는 제외.
// 유닛 회귀 테스트는 여기서 실행하고, test-contract.md §6 에 기록된 부족한 통합 시나리오는 별도 task로 다룬다.
tasks.test {
    useJUnitPlatform {
        excludeTags("integration")
    }
}

// 통합 테스트(레포 GHA, Docker 가용) — testcontainers 로 MySQL/Redis/NATS 기동.
val integrationTest by tasks.registering(Test::class) {
    group = "verification"
    description = "Runs tests tagged \"integration\" (testcontainers) — requires Docker."
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        includeTags("integration")
    }
}
