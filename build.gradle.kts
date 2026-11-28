plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.spring.boot)
    alias(libs.plugins.ktlint)
    alias(libs.plugins.kover)
}

group = "com.github.teamjegl"
version = "0.1.0-SNAPSHOT"

kotlin {
    jvmToolchain(25)
}

val detektCli =
    configurations.create("detektCli") {
        isCanBeConsumed = false
        isTransitive = false
    }

dependencies {
    implementation(platform(libs.spring.boot.bom))
    implementation("org.springframework.boot:spring-boot-starter-jackson")
    implementation("org.springframework.boot:spring-boot-starter-kafka")
    implementation("org.springframework.boot:spring-boot-starter-jdbc")
    implementation("org.springframework.boot:spring-boot-starter-flyway")
    implementation("org.springframework.boot:spring-boot-starter-mail")
    implementation("org.springframework.boot:spring-boot-starter-webmvc")
    implementation("org.springframework.boot:spring-boot-starter-oauth2-resource-server")
    implementation(kotlin("reflect"))
    runtimeOnly("org.flywaydb:flyway-database-postgresql")
    runtimeOnly("org.postgresql:postgresql")

    testImplementation("org.springframework.boot:spring-boot-starter-test")
    testImplementation("org.testcontainers:testcontainers-kafka")
    testImplementation("org.testcontainers:testcontainers-postgresql")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")

    detektCli(variantOf(libs.detekt.cli) { classifier("all") })
}

ktlint {
    version.set(libs.versions.ktlint.engine)
}

tasks.test {
    useJUnitPlatform()
    testLogging { exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL }
}

kover {
    useJacoco(libs.versions.jacoco.get())
    reports {
        verify {
            rule {
                minBound(80)
            }
        }
    }
}

val detekt =
    tasks.register<JavaExec>("detekt") {
        group = LifecycleBasePlugin.VERIFICATION_GROUP
        classpath = detektCli
        mainClass.set("io.gitlab.arturbosch.detekt.cli.Main")
        args("--input", "src", "--build-upon-default-config", "--config", "config/detekt.yml")
    }

tasks.check {
    dependsOn(detekt, tasks.koverVerify)
}
