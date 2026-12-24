plugins {
    alias(libs.plugins.kotlin.jvm)
    alias(libs.plugins.avro)
    application
}

group = "com.stitch80"
version = "1.0.1-SNAPSHOT"

repositories {
    mavenCentral()
    maven("https://packages.confluent.io/maven/")
}

dependencies {
    implementation(libs.okhttp)
    implementation(libs.kafka.clients)
    implementation(libs.avro)
    implementation(libs.confluent.avro.serializer)
    implementation(libs.jackson.kotlin)
    implementation(libs.jackson.databind)
    implementation(libs.logback)
    implementation(libs.kotlin.logging)
    implementation(libs.typesafe.config)
    implementation(libs.coroutines.core)
    implementation(libs.micrometer.core)
    implementation(libs.micrometer.prometheus)

    // Testing
    testImplementation(libs.junit.api)
    testImplementation(libs.okhttp.mockwebserver)
    testRuntimeOnly(libs.junit.engine)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("com.stitch80.MainKt")

    // 3 symbols x 3 intervals of closed candles — a few records per hour. 256 MB is
    // generous; the 150-day REST warmup is the only moment it does real work.
    // Override without rebuilding: JAVA_OPTS="-Xmx512m" bin/binance-kafka-producer
    applicationDefaultJvmArgs = listOf(
        "-Xmx256m",
        "-XX:MaxMetaspaceSize=192m"
    )
}

tasks.withType<Test> {
    useJUnitPlatform()
}

avro {
    setCreateSetters(false)
    setFieldVisibility("PRIVATE")
}