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
}

kotlin {
    jvmToolchain(17)
}

application {
    mainClass.set("com.stitch80.MainKt")
}

avro {
    setCreateSetters(false)
    setFieldVisibility("PRIVATE")
}