plugins {
    kotlin("jvm") version "1.9.21"
    kotlin("plugin.serialization") version "1.9.21"
    application
}

group = "com.example"
version = "1.0-SNAPSHOT"

repositories {
    mavenCentral()
}

dependencies {
    // 코틀린 관련 의존성
    implementation(kotlin("stdlib"))
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.7.3")
    implementation("org.jetbrains.kotlinx:kotlinx-serialization-json:1.6.0")

    // 카프카 스트림즈 관련 의존성
    implementation("org.apache.kafka:kafka-streams:3.5.1")
    implementation("org.apache.kafka:kafka-clients:3.5.1")

    // 로깅 관련 의존성
    implementation("org.slf4j:slf4j-api:2.0.9")
    implementation("ch.qos.logback:logback-classic:1.4.11")

    // 설정 관리
    implementation("com.sksamuel.hoplite:hoplite-core:2.7.5")
    implementation("com.sksamuel.hoplite:hoplite-yaml:2.7.5")

    // 테스트 관련 의존성
    testImplementation("org.junit.jupiter:junit-jupiter-api:5.10.0")
    testImplementation("org.junit.jupiter:junit-jupiter-engine:5.10.0")
    testImplementation("org.apache.kafka:kafka-streams-test-utils:3.5.1")
    testImplementation("io.mockk:mockk:1.13.8")
}

application {
    mainClass.set("com.example.frauddetection.MainKt")
}

tasks.test {
    useJUnitPlatform()
}

tasks.withType<org.jetbrains.kotlin.gradle.tasks.KotlinCompile> {
    kotlinOptions.jvmTarget = "17"
}

// 데이터 생성기 실행 태스크
tasks.register<JavaExec>("runDataGenerator") {
    group = "application"
    description = "테스트 트랜잭션 데이터를 생성하여 카프카 토픽으로 전송합니다."
    
    mainClass.set("com.example.frauddetection.generator.DataGenerator")
    classpath = sourceSets["main"].runtimeClasspath
    
    // JVM 옵션 설정
    jvmArgs = listOf("-Xms256m", "-Xmx512m")
} 