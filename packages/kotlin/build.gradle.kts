plugins {
    kotlin("jvm") version "2.0.21"
}

group = "dev.syncbase"
version = "0.1.0"

repositories {
    mavenCentral()
}

dependencies {
    implementation("net.java.dev.jna:jna:5.14.0")
    implementation("com.squareup.okhttp3:okhttp:4.12.0")
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("org.json:json:20240303")
    testImplementation(kotlin("test"))
}

kotlin {
    jvmToolchain(17)
}

tasks.test {
    useJUnitPlatform()
    val libDir = System.getenv("SYNCBASE_FFI_LIB_DIR")
        ?: rootProject.projectDir.resolve("../../target/debug").canonicalPath
    systemProperty("jna.library.path", libDir)
}
